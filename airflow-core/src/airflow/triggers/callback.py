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

from __future__ import annotations

import asyncio
import inspect
import logging
import traceback
from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING, Any

from airflow._shared.module_loading import accepts_context, import_string, qualname
from airflow.models.callback import CallbackState
from airflow.sdk.execution_time.context import (  # noqa: SDK001
    convert_stored_callback_context,
    render_callback_kwargs,
)
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context  # noqa: SDK001

log = logging.getLogger(__name__)

PAYLOAD_STATUS_KEY = "state"
PAYLOAD_BODY_KEY = "body"


class InvalidCallbackPathError(TypeError):
    """Raised when a callback path does not resolve to a usable triggerer callback."""


def _validate_callback(callback: Any, callback_path: str) -> None:
    """
    Check that the object resolved from ``callback_path`` can be used as a triggerer callback.

    It accepts exactly what ``AsyncCallback.verify_callable`` in the Task SDK accepts when the
    callback is defined, and is run again because the path is read back from the database. Core
    cannot import that check from the SDK, so keep the two in step. The path is validated before
    the callable is invoked, the same way trigger classpaths are validated before a trigger is
    instantiated.
    """
    if not callable(callback):
        raise InvalidCallbackPathError(f"The callback path {callback_path!r} does not resolve to a callable.")
    if not (inspect.iscoroutinefunction(callback) or hasattr(callback, "__await__")):
        raise InvalidCallbackPathError(
            f"The callback path {callback_path!r} does not resolve to a coroutine function or "
            f"an awaitable callable; refusing to run it on the triggerer."
        )


class CallbackTrigger(BaseTrigger):
    """Trigger that executes a callback function asynchronously."""

    # CallbackTrigger sets its own `queue` directly (see `__init__` below), so
    # `_defer_task` must not overwrite it with the deferring task's queue.
    trigger_queue_inherited_from_task: bool = False

    def __init__(
        self,
        callback_path: str,
        callback_kwargs: dict[str, Any] | None = None,
        *,
        queue: str | None = None,
    ):
        super().__init__()
        self.callback_path = callback_path
        self.callback_kwargs = callback_kwargs or {}
        # Read by Trigger.from_object() when persisting the row; unused once running.
        self.queue = queue
        # Set by the TriggerRunner and called in run(), so a context that fails to build fails the callback.
        self.context_builder: Callable[[], Context] | None = None

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            qualname(self),
            {attr: getattr(self, attr) for attr in ("callback_path", "callback_kwargs")},
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        context_built = self.context_builder is None
        try:
            yield TriggerEvent({PAYLOAD_STATUS_KEY: CallbackState.RUNNING})
            runtime_context = self.context_builder() if self.context_builder is not None else None
            context_built = True
            callback = import_string(self.callback_path)
            _validate_callback(callback, self.callback_path)
            kwargs = dict(self.callback_kwargs)
            # Callbacks queued before the upgrade have a stored context in their kwargs.
            stored_context = convert_stored_callback_context(kwargs.pop("context", None))
            context = runtime_context or stored_context
            # Notifiers render their own template fields, so only function callbacks are rendered here.
            if runtime_context is not None and not inspect.isclass(callback):
                kwargs = render_callback_kwargs(kwargs, runtime_context)

            if accepts_context(callback) and context is not None:
                result = await callback(**kwargs, context=context)
            else:
                result = await callback(**kwargs)

            yield TriggerEvent({PAYLOAD_STATUS_KEY: CallbackState.SUCCESS, PAYLOAD_BODY_KEY: result})

        except (Exception, asyncio.CancelledError) as e:
            if (
                isinstance(e, asyncio.CancelledError)
                and (task := asyncio.current_task()) is not None
                and task.cancelling()
            ):
                # The triggerer cancelled the callback (user action, reassignment or shutdown).
                raise
            if not context_built:
                message = "Failed to build the callback context"
            elif isinstance(e, ImportError):
                message = "Failed to import the callable on the triggerer"
            elif isinstance(e, InvalidCallbackPathError):
                message = "The callback path does not resolve to a valid callback"
            elif isinstance(e, TypeError) and "await" in str(e):
                message = "Failed to run the callable because it's not awaitable"
            elif isinstance(e, asyncio.CancelledError):
                message = "The callable raised CancelledError without being cancelled"
            else:
                message = "An error occurred during execution of the callable"

            log.exception("%s: %s; kwargs: %s\n%s", message, self.callback_path, self.callback_kwargs, e)
            yield TriggerEvent(
                {
                    PAYLOAD_STATUS_KEY: CallbackState.FAILED,
                    PAYLOAD_BODY_KEY: f"{message}: {traceback.format_exception(e)}",
                }
            )
