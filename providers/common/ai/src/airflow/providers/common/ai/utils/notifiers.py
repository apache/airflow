# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Tell a person that a task is waiting for them, in two steps.

:func:`render_notifiers` runs before the request is written and fails the task on a template
that cannot render. :func:`send_notifications` runs once the request exists and only logs a
delivery that fails, so a Slack or SMTP outage does not fail a task that is only waiting.
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import logging
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, NamedTuple

from airflow.providers.common.compat.notifier import BaseNotifier
from airflow.providers.common.compat.sdk import context_merge

if TYPE_CHECKING:
    from airflow.sdk import Context

log = logging.getLogger(__name__)


class RenderedNotifier(NamedTuple):
    """A copy of a notifier with its template fields rendered, and the context it was rendered with."""

    notifier: BaseNotifier
    context: Context


def normalize_notifiers(value: Any, *, param: str) -> list[BaseNotifier]:
    """
    Return *value* as a list of notifiers.

    Accepts ``None``, a single ``BaseNotifier``, or an iterable of them, and raises ``TypeError``
    naming *param* for anything else, so a malformed value fails when the Dag is parsed
    rather than when the task first asks a person.
    """
    if value is None:
        return []
    if isinstance(value, BaseNotifier):
        return [value]
    not_notifiers = f"{param} must be a BaseNotifier or an iterable of BaseNotifier instances, got {value!r}"
    if isinstance(value, (str, bytes)) or not isinstance(value, Iterable):
        raise TypeError(not_notifiers)
    try:
        notifiers = list(value)
    except TypeError:
        # An ``XComArg`` defines ``__iter__`` only to refuse it.
        raise TypeError(not_notifiers) from None
    for notifier in notifiers:
        if not isinstance(notifier, BaseNotifier):
            raise TypeError(f"{param} must contain BaseNotifier instances, got {notifier!r}")
    return notifiers


def render_notifiers(
    notifiers: Iterable[BaseNotifier], context: Context, *, task: object
) -> list[RenderedNotifier]:
    """
    Render each notifier's template fields, on a copy, and let any error propagate.

    A template that cannot render is a mistake in the Dag. Calling this before the request is
    written fails the task while nothing is waiting for an answer.

    *task* is the operator asking, which the templates read as ``{{ task }}``. On Airflow 3.1.0
    to 3.1.2 the context still holds the operator as the Dag defined it, not the copy that runs
    and carries the request's ``subject`` and ``body``.

    The copy matters because a notifier renders in place: a second render of the Dag's own
    object in one process would treat the first message, with whatever the request held, as a
    template.
    """
    rendered = []
    for notifier in notifiers:
        prepared = copy.copy(notifier)
        prepared_context: Context = {**context}
        # The notifier's own fields go in as ``BaseNotifier.__call__`` puts them, before it renders.
        own_fields = {name: getattr(prepared, name) for name in prepared.template_fields}
        context_merge(prepared_context, {"task": task, **own_fields})
        prepared.render_template_fields(prepared_context)
        rendered.append(RenderedNotifier(prepared, prepared_context))
    return rendered


def send_notifications(rendered: Iterable[RenderedNotifier]) -> None:
    """Deliver each rendered notifier, logging a delivery that fails without raising it."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        # Under durable execution the request is written from inside the agent's event loop, where
        # a notifier that starts a loop of its own (``asyncio.run``) cannot run. A thread has none.
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(contextvars.copy_context().run, _deliver, rendered).result()
        return
    # Outside the except block, so a delivery error is not logged chained to the RuntimeError.
    _deliver(rendered)


def _deliver(rendered: Iterable[RenderedNotifier]) -> None:
    for notifier, context in rendered:
        try:
            notifier.notify(context)
        except Exception:
            log.exception("Notifier %s failed; the request stays open", notifier)
