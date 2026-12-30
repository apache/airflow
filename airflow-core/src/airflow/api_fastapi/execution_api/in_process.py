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
"""In-process Execution API hosting, authentication overrides, and transport lifecycle."""

from __future__ import annotations

import asyncio
import sys
import threading
import weakref
from contextlib import AsyncExitStack, nullcontext
from functools import cached_property
from importlib.metadata import version
from typing import TYPE_CHECKING, cast

import attrs
import structlog
from packaging.version import Version
from starlette.requests import Request

from airflow.process_context import force_server_context

if TYPE_CHECKING:
    import httpx2
    from a2wsgi.asgi_typing import ASGIApp
    from fastapi import FastAPI
    from starlette.types import Receive, Scope, Send

logger = structlog.get_logger(logger_name=__name__)

TRIGGER_TI_ID_HEADER = "Airflow-Trigger-Ti-Id"


# Finalizer arguments must not reference the transport, or it cannot be garbage collected.
def _shutdown_loop(
    loop: asyncio.AbstractEventLoop,
    thread: threading.Thread,
    cm: AsyncExitStack,
) -> None:
    """Close the FastAPI lifespan and stop the background event loop + thread."""
    try:
        asyncio.run_coroutine_threadsafe(cm.aclose(), loop).result(timeout=5)
    except Exception:
        logger.exception("Error while closing in-process execution API lifespan")
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=5)


def _configure_in_process_auth(app: FastAPI, *, triggerer_id: int | None = None) -> None:
    from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
    from airflow.api_fastapi.execution_api.routes.bundles import check_manifest_request
    from airflow.api_fastapi.execution_api.routes.connections import has_connection_access
    from airflow.api_fastapi.execution_api.routes.variables import has_variable_access
    from airflow.api_fastapi.execution_api.routes.xcoms import has_xcom_access
    from airflow.api_fastapi.execution_api.security import (
        _IN_PROCESS_NON_TI_CALLER,
        _IN_PROCESS_TRIGGERER_ID,
        ASSET_WATCHER_ID,
        _jwt_bearer,
    )

    async def always_allow(request: Request):
        from uuid import UUID

        ti_id = UUID(
            request.path_params.get("task_instance_id")
            or request.headers.get("X-Airflow-In-Process-Attempt-Id")
            or str(ASSET_WATCHER_ID)
        )
        # Watchers and other trusted in-process callers may have no task identity.
        request.scope[_IN_PROCESS_NON_TI_CALLER] = (
            "task_instance_id" not in request.path_params
            and "X-Airflow-In-Process-Attempt-Id" not in request.headers
        )
        if triggerer_id is not None:
            request.scope[_IN_PROCESS_TRIGGERER_ID] = triggerer_id
        claims = TIClaims(scope="execution")
        return TIToken(id=ti_id, claims=claims)

    def allow_requested_manifest() -> None:
        return None

    app.dependency_overrides[_jwt_bearer] = always_allow
    app.dependency_overrides[check_manifest_request] = allow_requested_manifest
    app.dependency_overrides[has_connection_access] = always_allow
    app.dependency_overrides[has_variable_access] = always_allow
    app.dependency_overrides[has_xcom_access] = always_allow


class _RequestScopedServerContextApp:
    """
    Wrap an ASGI app so in-process requests behave like server-side API handling.

    ``force_server_context`` covers airflow-core's readers and the Task SDK's ``hide_supervisor_comms``
    its own; the event loop task and the worker threads of sync routes inherit both.
    """

    def __init__(self, app: FastAPI) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        task_runner = sys.modules.get("airflow.sdk.execution_time.task_runner")
        # No task runs in this process, or a Task SDK from before the flag: nothing to hide.
        hide_supervisor_comms = getattr(task_runner, "hide_supervisor_comms", nullcontext)
        with force_server_context(), hide_supervisor_comms():
            await self.app(scope, receive, send)


@attrs.define()
class InProcessExecutionAPI:
    """
    A helper class to make it possible to run the ExecutionAPI "in-process".

    The sync version of this makes use of a2wsgi which runs the async loop in a separate thread. This is
    needed so that we can use the sync httpx2 client

    Requests are always dispatched in a server process context, with no way to opt out: this app *is*
    the server side of the Execution API, and in a single process its route handlers would otherwise
    read the caller's ``SUPERVISOR_COMMS`` and re-enter the API through the Task SDK.
    """

    _app: FastAPI | None = None
    triggerer_id: int | None = None
    serve_while_debugger_paused: bool = False
    # Set when every caller sends this API version; see create_task_execution_api_app.
    only_version: str | None = attrs.field(default=None, kw_only=True)

    @cached_property
    def app(self):
        import svcs

        from airflow.api_fastapi.auth.tokens import JWTValidator
        from airflow.api_fastapi.execution_api.app import create_task_execution_api_app, lifespan

        if not self._app:
            # Keep the stub private: a shared None validator would prevent lifespan() from
            # registering the real API server's validator.
            registry = svcs.Registry()
            self._app = create_task_execution_api_app(
                lifespan=attrs.evolve(lifespan, registry=registry), only_version=self.only_version
            )
            # Auth dependency overrides bypass validation, so the stub skips validator setup in lifespan().
            registry.register_value(JWTValidator, None)
            _configure_in_process_auth(self._app, triggerer_id=self.triggerer_id)

        return self._app

    @cached_property
    def transport(self) -> httpx2.WSGITransport:
        import httpx2
        from a2wsgi import ASGIMiddleware

        from airflow import settings

        # Own the event loop and thread so the transport controls their lifecycle.
        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=loop.run_forever, name="InProcessExecutionAPI-loop", daemon=True)
        if self.serve_while_debugger_paused:
            # pydevd (debugpy, PyCharm) suspends every other thread at a breakpoint, so code paused in
            # this process could not reach the API. The attribute also stops tracing in this thread:
            # breakpoints in route code don't stop for requests this instance serves.
            thread.pydev_do_not_trace = True  # type: ignore[attr-defined]
        thread.start()

        # httpx2 2.18.2 started to put PATH_INFO into the environ in PEP 3333 form; converting it again
        # garbles it. SCRIPT_NAME is still passed on exactly as the caller gave it.
        keys_to_convert = ["SCRIPT_NAME"]
        if Version(version("httpx2")) < Version("2.18.2"):
            keys_to_convert.append("PATH_INFO")

        class PEP3333PathMiddleware(ASGIMiddleware):
            """
            Pass ``PATH_INFO`` and ``SCRIPT_NAME`` on to a2wsgi in PEP 3333 form.

            ``httpx2.WSGITransport`` can put either into the environ as a regular ``str``, whereas PEP 3333
            (and ``a2wsgi``, which follows it) expects UTF-8 bytes decoded as latin-1.
            Without this, any non-ASCII character in the path, such as a non-ASCII ``task_id``, fails with a
            ``UnicodeDecodeError`` or ``UnicodeEncodeError``.
            """

            def __call__(self, environ, start_response):
                for key in keys_to_convert:
                    if key in environ:
                        environ[key] = environ[key].encode("utf-8").decode("latin-1")
                return super().__call__(environ, start_response)

        app = self.app
        # a2wsgi types ASGI scopes and messages as TypedDict unions and Starlette as mutable mappings,
        # so no app typed against Starlette matches a2wsgi's ``ASGIApp``.
        middleware = PEP3333PathMiddleware(cast("ASGIApp", _RequestScopedServerContextApp(app)), loop=loop)

        # https://github.com/abersheeran/a2wsgi/discussions/64
        async def start_lifespan(cm: AsyncExitStack, app: FastAPI):
            cm.push_async_callback(settings.dispose_async_engine)
            await cm.enter_async_context(app.router.lifespan_context(app))

        cm = AsyncExitStack()

        # Wait for startup so callers see a ready app and the finalizer can close an entered context.
        asyncio.run_coroutine_threadsafe(start_lifespan(cm, app), loop).result()

        transport = httpx2.WSGITransport(app=middleware)  # type: ignore[arg-type]

        # Callers can retain the transport after dropping this instance; finalizing on self would
        # stop the loop while requests still need it.
        weakref.finalize(transport, _shutdown_loop, loop, thread, cm)

        return transport

    @cached_property
    def atransport(self) -> httpx2.ASGITransport:
        import httpx2

        return httpx2.ASGITransport(app=_RequestScopedServerContextApp(self.app))
