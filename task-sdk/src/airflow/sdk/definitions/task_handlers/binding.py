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
Runtime argument binder.

At execution time, a stub task's inputs arrive as ``TIRunContext.arg_bindings``.
This converts it into keyword arguments, and uses them to call the registered
task handler.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk.api.datamodels._generated import LiteralArgBinding, XComArgBinding
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.exceptions import AirflowFailException

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from airflow.sdk.api.datamodels._generated import TaskArgBinding

    XComResolver = Callable[[str, str], Any]

__all__ = ["call_handler"]


def _bind_arguments(
    arg_bindings: list[TaskArgBinding] | None,
    xcom_resolver: XComResolver,
    *,
    skip_defaults: bool = True,
) -> Iterator[tuple[str, Any]]:
    """
    Resolve an ordered arg-binding spec into handler keyword arguments.

    * a ``LiteralArgBinding`` -> its inline ``value``.
    * an ``XComArgBinding``    -> ``xcom_resolver(task_id, "return_value")``.

    ``skip_defaults``: when true (default), literal entries flagged ``from_default`` are omitted
    so the handler's own default applies -- matching ADR-0007's "defaults are explicit" so a
    keyword consumer can leave them unclaimed. Set false to bind them explicitly.

    ``None`` (an argless call) yields nothing.

    :raises AirflowFailException: if a binding is of a kind this binder cannot deliver, checked for
        every binding before any XCom is pulled. A retry would read the same Dag, so it does not retry.
    """
    bindings = [binding.root for binding in arg_bindings or ()]
    for binding in bindings:
        if not isinstance(binding, LiteralArgBinding | XComArgBinding):
            raise AirflowFailException(
                f"Task argument {getattr(binding, 'name', None)!r}: binding kind {binding.kind!r} "
                "is not supported by the stub TaskHandler"
            )
    for binding in bindings:
        match binding:
            case LiteralArgBinding(from_default=True) if skip_defaults:
                continue
            case LiteralArgBinding(name=name, value=value):
                yield name, value
            case XComArgBinding(name=name, task_id=task_id):
                yield name, xcom_resolver(task_id, BaseXCom.XCOM_RETURN_KEY)


def call_handler(
    fn: Callable[..., Any],
    arg_bindings: list[TaskArgBinding] | None,
    xcom_resolver: XComResolver,
    *,
    skip_defaults: bool = True,
) -> Any:
    """Bind ``arg_bindings`` and invoke ``fn``, returning its result (the task's return_value XCom)."""
    return fn(**dict(_bind_arguments(arg_bindings, xcom_resolver, skip_defaults=skip_defaults)))
