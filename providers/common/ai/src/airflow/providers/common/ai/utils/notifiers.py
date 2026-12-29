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
delivery that fails or hangs, so a Slack or SMTP outage neither fails a task that is only
waiting nor keeps it from pausing.
"""

from __future__ import annotations

import contextvars
import copy
import logging
import threading
from collections.abc import Iterable, Iterator, Mapping
from typing import TYPE_CHECKING, Any, NamedTuple

from airflow.providers.common.compat.notifier import BaseNotifier
from airflow.providers.common.compat.sdk import context_merge
from airflow.providers.common.compat.version_compat import get_base_airflow_version_tuple

if TYPE_CHECKING:
    from airflow.sdk import DAG, Context

try:
    from airflow.sdk.bases.notifier import render_notifier
except ImportError:  # TODO: Remove when Airflow 3.5.0 is the minimum version
    render_notifier = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

# How long one notifier may take. The request is already open and can be answered, so a
# delivery that hangs must not hold the task back from pausing. No limit before Airflow 3.2.1:
# a notifier left running may still ask the supervisor for a connection or a variable, and
# only from 3.2.1 does that channel hold its lock for a whole request and response, so
# before that it would cut across the task's own requests.
_DELIVERY_TIMEOUT_SECONDS: float | None = 30.0 if get_base_airflow_version_tuple() >= (3, 2, 1) else None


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


def check_notifier_templates(notifiers: Iterable[BaseNotifier], *, dag: DAG | None) -> None:
    """
    Compile each notifier's templates without rendering them, and let any error propagate.

    A syntax error or an unknown filter is in the Dag as written, so it can fail the task before
    the agent runs. Rendering waits for the request: the message reads its subject and body, and
    may read what the run produced.
    """
    for notifier in notifiers:
        env = notifier.get_template_env(dag=dag)
        for field in notifier.template_fields:
            for template in _iter_strings(getattr(notifier, field)):
                env.from_string(template)


def _iter_strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for item in value.values():
            yield from _iter_strings(item)
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_strings(item)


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
    template. A templated object nested in a field renders in place too, so each template field's
    value is deep-copied as well.
    """
    return [_render_notifier(notifier, context, task=task) for notifier in notifiers]


def _render_notifier(notifier: BaseNotifier, context: Context, *, task: object) -> RenderedNotifier:
    context_merge(task_context := copy.copy(context), {"task": task})
    if render_notifier is not None:
        return RenderedNotifier(*render_notifier(notifier, task_context))
    # TODO: Remove the fallback below when Airflow 3.5.0 is the minimum version
    # Released versions only have the private methods, and no copy made for rendering. Deep-copy
    # the template fields, as ``render_notifier`` does, because rendering changes nested values.
    prepared = copy.copy(notifier)
    for name in prepared.template_fields:
        setattr(prepared, name, copy.deepcopy(getattr(prepared, name)))
    prepared._update_context(task_context)
    prepared.render_template_fields(task_context)
    return RenderedNotifier(prepared, task_context)


def send_notifications(rendered: Iterable[RenderedNotifier]) -> None:
    """Deliver each rendered notifier, logging one that fails or does not finish in time, without raising."""
    for notifier, context in rendered:
        # A thread, so that a delivery that hangs can be left behind, and because under durable
        # execution the request is written from inside the agent's event loop, where a notifier
        # that starts a loop of its own (``asyncio.run``) cannot run. Daemon, so a delivery that
        # never returns does not keep the task process alive once the task has paused.
        delivery = threading.Thread(
            target=contextvars.copy_context().run, args=(_deliver, notifier, context), daemon=True
        )
        delivery.start()
        delivery.join(_DELIVERY_TIMEOUT_SECONDS)
        if delivery.is_alive():
            log.error(
                "Notifier %s did not finish in %s seconds; the request stays open",
                notifier,
                _DELIVERY_TIMEOUT_SECONDS,
            )


def _deliver(notifier: BaseNotifier, context: Context) -> None:
    try:
        notifier.notify(context)
    except Exception:
        log.exception("Notifier %s failed; the request stays open", notifier)
