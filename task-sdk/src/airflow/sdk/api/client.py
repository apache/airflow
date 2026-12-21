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

import logging
import os
import ssl
import sys
import time
import uuid
from contextvars import ContextVar
from datetime import datetime
from functools import cache
from http import HTTPStatus
from threading import Event, Lock
from typing import TYPE_CHECKING, Any, TypeVar
from urllib.parse import quote

import httpx2
import msgspec
import structlog
import truststore
from opentelemetry import trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import BaseModel, JsonValue
from tenacity import (
    Retrying,
    before_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    stop_after_delay,
    wait_random_exponential,
)
from uuid6 import uuid7

from airflow.sdk import __version__
from airflow.sdk.api.datamodels._generated import (
    API_VERSION,
    AssetEventsResponse,
    AssetResponse,
    AssetStateStorePutBody,
    AssetStateStoreResponse,
    CallbackContextResponse,
    CallbackRunPayload,
    CallbackTerminalState,
    CallbackTerminalStatePayload,
    ConnectionResponse,
    ConnectionTestConnectionResponse,
    ConnectionTestResultBody,
    ConnectionTestState,
    DagResponse,
    DagRun,
    DagRunNoteUpdatePayload,
    DagRunStateResponse,
    DagRunType,
    ExternalClearTargetPayload,
    HITLDetailRequest,
    HITLDetailResponse,
    HITLUser,
    InactiveAssetsResponse,
    LoopDecisionPayload,
    Note,
    PrevSuccessfulDagRunResponse,
    ResultMessage,
    TaskBreadcrumbsResponse,
    TaskInstanceState,
    TaskStatesResponse,
    TaskStateStorePutBody,
    TaskStateStoreResponse,
    TerminalStateNonSuccess,
    TIAwaitingInputStatePayload,
    TIDeferredStatePayload,
    TIEnterRunningPayload,
    TIHeartbeatInfo,
    TIRescheduleStatePayload,
    TIRetryStatePayload,
    TIRunContext,
    TISkippedDownstreamTasksStatePayload,
    TISuccessStatePayload,
    TITerminalStatePayload,
    TriggerDAGRunPayload,
    ValidationError as RemoteValidationError,
    VariableKeysResponse,
    VariablePostBody,
    VariableResponse,
    XComResponse,
    XComSequenceIndexResponse,
    XComSequenceSliceResponse,
)
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import CallbackAlreadyStartedError, ErrorType, TaskAlreadyRunningError
from airflow.sdk.execution_time.comms import (
    AssetsByAliasResult,
    CreateHITLDetailPayload,
    DRCount,
    ErrorResponse,
    OKResponse,
    PreviousDagRunResult,
    PreviousTIResult,
    RescheduleTask,
    SkipDownstreamTasks,
    TaskRescheduleStartDate,
    TICount,
    UpdateHITLDetail,
    XComCountResponse,
)

if TYPE_CHECKING:
    from datetime import datetime
    from typing import ParamSpec

    from tenacity.stop import stop_base

    P = ParamSpec("P")
    T = TypeVar("T")

    # # methodtools doesn't have typestubs, so give a stub
    def lru_cache(maxsize: int | None = 128):
        def wrapper(f):
            return f

        return wrapper
else:
    from methodtools import lru_cache


@cache
def _get_fqdn(name=""):
    """
    Get fully qualified domain name from name.

    An empty argument is interpreted as meaning the local host.
    This is a patched version of socket.getfqdn() - see https://github.com/python/cpython/issues/49254
    """
    import socket

    name = name.strip()
    if not name or name == "0.0.0.0":
        name = socket.gethostname()
    try:
        addrs = socket.getaddrinfo(name, None, 0, socket.SOCK_DGRAM, 0, socket.AI_CANONNAME)
    except OSError:
        pass
    else:
        for addr in addrs:
            if addr[3]:
                name = addr[3]
                break
    return name


def get_hostname():
    """Fetch the hostname using the callable from config or use built-in FQDN as a fallback."""
    return conf.getimport("core", "hostname_callable", fallback=_get_fqdn)()


@cache
def getuser() -> str:
    """
    Get the username of the current user, or error with a nice error message if there's no current user.

    We don't want to fall back to os.getuid() because not having a username
    probably means the rest of the user environment is wrong (e.g. no $HOME).
    Explicit failure is better than silently trying to work badly.
    """
    import getpass

    try:
        return getpass.getuser()
    except KeyError:
        raise ValueError(
            "The user that Airflow is running as has no username; you must run "
            "Airflow as a full user, with a username and home directory, "
            "in order for it to function properly."
        )


log = structlog.get_logger(logger_name=__name__)

_trace_propagator = TraceContextTextMapPropagator()
_log_retry_warning = before_log(log, logging.WARNING)

__all__ = [
    "Client",
    "ConnectionOperations",
    "ServerResponseError",
    "TaskInstanceOperations",
    "get_hostname",
    "getuser",
]


def get_json_error(response: httpx2.Response):
    """Raise a ServerResponseError if we can extract error info from the error."""
    err = ServerResponseError.from_response(response)
    if err:
        raise err


def require_2xx(response: httpx2.Response):
    try:
        return get_json_error(response) or response.raise_for_status()
    except httpx2.HTTPStatusError as e:
        e.add_note(
            f"Correlation-id={response.headers.get('correlation-id', None) or response.request.headers.get('correlation-id', 'no-correlation-id')}"
        )
        # .detail sits behind the generic message and only reaches logs where a handler
        # logs it by hand. Add it as a note too, so uncaught paths (e.g. the executor) keep it.

        detail = getattr(e, "detail", None)
        if detail is not None:
            e.add_note(f"Server error detail: {detail!r}")
        raise


def add_correlation_id(request: httpx2.Request):
    request.headers["correlation-id"] = str(uuid7())


def inject_trace_context(request: httpx2.Request) -> None:
    _trace_propagator.inject(request.headers)


def _log_and_trace_retry(retry_state) -> None:
    _log_retry_warning(retry_state)
    span = trace.get_current_span()
    if span.is_recording():
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        span.add_event(
            "http.retry",
            attributes={
                "attempt_number": retry_state.attempt_number,
                "error": str(exc) if exc else "",
            },
        )


def _path(prefix: str, *identifiers: str | uuid.UUID, tail: str | None = None) -> str:
    """
    Build a request path, quoting each identifier so it stays a single segment.

    ``prefix`` is the fixed, trusted portion of the path. The server decodes ``%2F`` before
    routing, so a ``/`` in a positional identifier would shift it onto another route and is
    rejected. ``tail`` is the last segment (a ``:path`` key or a final id) and may contain ``/``.
    """
    if any("/" in str(identifier) for identifier in identifiers):
        raise ValueError(f"Path identifier must not contain '/': {identifiers!r}")
    segments = [*identifiers] if tail is None else [*identifiers, tail]
    quoted = (quote(str(segment), safe="") for segment in segments)
    # quote() leaves a bare "." or ".." as is, and httpx would still collapse it as a dot segment.
    return "/".join([prefix, *("%2E" * len(q) if q in (".", "..") else q for q in quoted)])


class TaskInstanceOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def start(self, id: uuid.UUID, pid: int, when: datetime) -> TIRunContext:
        """Tell the API server that this TI has started running."""
        body = TIEnterRunningPayload(pid=pid, hostname=get_hostname(), unixname=getuser(), start_date=when)

        try:
            resp = self.client.patch(f"task-instances/{id}/run", content=body.model_dump_json())
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.CONFLICT:
                detail = e.detail
                if isinstance(detail, dict) and (
                    detail.get("reason") == "running_elsewhere"
                    or (detail.get("reason") == "invalid_state" and detail.get("previous_state") == "running")
                ):
                    raise TaskAlreadyRunningError(f"Task instance {id} is already running") from e
            raise
        return TIRunContext.model_validate_json(resp.read())

    def finish(
        self,
        id: uuid.UUID,
        state: TerminalStateNonSuccess,
        when: datetime,
        rendered_map_index,
        retry_reason: str | None = None,
        *,
        pid: int | None = None,
        loop_decision: LoopDecisionPayload | None = None,
    ):
        """Report a terminal outcome or acknowledge server-requested termination."""
        if state == TaskInstanceState.SUCCESS:
            raise ValueError("Logic error. SUCCESS state should call the `succeed` function instead")
        body = TITerminalStatePayload(
            end_date=when,
            state=TerminalStateNonSuccess(state),
            rendered_map_index=rendered_map_index,
            retry_reason=retry_reason,
        )
        if loop_decision is not None:
            body.loop_decision = loop_decision
        if state == TerminalStateNonSuccess.SERVER_TERMINATED:
            body.hostname = get_hostname()
            body.pid = pid
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json(exclude_unset=True))

    def retry(
        self,
        id: uuid.UUID,
        end_date: datetime,
        rendered_map_index,
        retry_delay_seconds: float | None = None,
        retry_reason: str | None = None,
    ):
        """Tell the API server that this TI has failed and reached a up_for_retry state."""
        body = TIRetryStatePayload(
            end_date=end_date,
            rendered_map_index=rendered_map_index,
            retry_delay_seconds=retry_delay_seconds,
            retry_reason=retry_reason,
        )
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json())

    def succeed(
        self,
        id: uuid.UUID,
        when: datetime,
        task_outlets,
        outlet_events,
        rendered_map_index,
        *,
        loop_decision: LoopDecisionPayload | None = None,
        external_clear_target: ExternalClearTargetPayload | None = None,
    ):
        """Tell the API server that this TI has succeeded."""
        body = TISuccessStatePayload(
            end_date=when,
            task_outlets=task_outlets,
            outlet_events=outlet_events,
            rendered_map_index=rendered_map_index,
            loop_decision=loop_decision,
            external_clear_target=external_clear_target,
        )
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json())

    def defer(self, id: uuid.UUID, msg):
        """Tell the API server that this TI has been deferred."""
        body = TIDeferredStatePayload(**msg.model_dump(exclude_unset=True, exclude={"type"}))

        # Create a deferred state payload from msg
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json())

    def await_input(self, id: uuid.UUID, msg):
        """Tell the API server that this TI is parked awaiting human input (Human-in-the-loop)."""
        body = TIAwaitingInputStatePayload(**msg.model_dump(exclude_unset=True, exclude={"type"}))
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json())

    def reschedule(self, id: uuid.UUID, msg: RescheduleTask):
        """Tell the API server that this TI has been reschduled."""
        body = TIRescheduleStatePayload(**msg.model_dump(exclude_unset=True, exclude={"type"}))

        # Create a reschedule state payload from msg
        self.client.patch(f"task-instances/{id}/state", content=body.model_dump_json())

    def heartbeat(self, id: uuid.UUID, pid: int):
        body = TIHeartbeatInfo(pid=pid, hostname=get_hostname())
        self.client.request(
            "PUT",
            f"task-instances/{id}/heartbeat",
            content=body.model_dump_json(),
            retry=False,  # heartbeats do not retry: they are implicitly retried by the supervisor loop.
        )

    def skip_downstream_tasks(self, id: uuid.UUID, msg: SkipDownstreamTasks):
        """Tell the API server to skip the downstream tasks of this TI."""
        body = TISkippedDownstreamTasksStatePayload(tasks=msg.tasks)
        self.client.patch(f"task-instances/{id}/skip-downstream", content=body.model_dump_json())

    def update_dagrun_note(self, id: uuid.UUID, note: str | None) -> OKResponse:
        """
        Update the note for the DagRun associated with this task instance.

        An empty note removes it, and ``None`` leaves any existing note untouched.
        """
        body = DagRunNoteUpdatePayload(note=Note(note) if note is not None else None)
        self.client.patch(f"task-instances/{id}/dag-run-note", content=body.model_dump_json())
        return OKResponse(ok=True)

    def set_rtif(self, id: uuid.UUID, body: dict[str, str]) -> OKResponse:
        """Set Rendered Task Instance Fields via the API server."""
        self.client.put(f"task-instances/{id}/rtif", json=body)
        # Any error from the server will anyway be propagated down to the supervisor,
        # so we choose to send a generic response to the supervisor over the server response to
        # decouple from the server response string
        return OKResponse(ok=True)

    def set_rendered_map_index(self, id: uuid.UUID, rendered_map_index: str) -> OKResponse:
        """Set rendered_map_index for a task instance via the API server."""
        self.client.patch(f"task-instances/{id}/rendered-map-index", json=rendered_map_index)
        return OKResponse(ok=True)

    def get_previous_successful_dagrun(self, id: uuid.UUID) -> PrevSuccessfulDagRunResponse:
        """
        Get the previous successful dag run for a given task instance.

        The data from it is used to get values for Task Context.
        """
        resp = self.client.get(f"task-instances/{id}/previous-successful-dagrun")
        return PrevSuccessfulDagRunResponse.model_validate_json(resp.read())

    def get_reschedule_start_date(self, id: uuid.UUID, try_number: int = 1) -> TaskRescheduleStartDate:
        """Get the start date of a task reschedule via the API server."""
        resp = self.client.get(f"task-reschedules/{id}/start_date", params={"try_number": try_number})
        return TaskRescheduleStartDate(start_date=resp.json())

    def get_count(
        self,
        dag_id: str,
        map_index: int | None = None,
        task_ids: list[str] | None = None,
        task_group_id: str | None = None,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
        states: list[str] | None = None,
    ) -> TICount:
        """Get count of task instances matching the given criteria."""
        params: dict[str, Any]
        params = {
            "dag_id": dag_id,
            "task_ids": task_ids,
            "task_group_id": task_group_id,
            "logical_dates": [d.isoformat() for d in logical_dates] if logical_dates is not None else None,
            "run_ids": run_ids,
            "states": states,
        }

        # Remove None values from params
        params = {k: v for k, v in params.items() if v is not None}

        if map_index is not None and map_index >= 0:
            params.update({"map_index": map_index})

        resp = self.client.get("task-instances/count", params=params)
        return TICount(count=resp.json())

    def get_previous(
        self,
        dag_id: str,
        task_id: str,
        logical_date: datetime | None = None,
        map_index: int = -1,
        state: TaskInstanceState | str | None = None,
    ) -> PreviousTIResult:
        """
        Get the previous task instance matching the given criteria.

        :param dag_id: DAG ID
        :param task_id: Task ID
        :param logical_date: If provided, finds TI with logical_date < this value (before filter)
        :param map_index: Map index to filter by (defaults to -1 for non-mapped tasks)
        :param state: If provided, filters by TaskInstance state
        """
        params: dict[str, Any] = {"map_index": map_index}
        if logical_date:
            params["logical_date"] = logical_date.isoformat()
        if state:
            params["state"] = state.value if isinstance(state, TaskInstanceState) else state

        resp = self.client.get(_path("task-instances/previous", dag_id, task_id), params=params)
        return PreviousTIResult(task_instance=resp.json())

    def get_task_states(
        self,
        dag_id: str,
        map_index: int | None = None,
        task_ids: list[str] | None = None,
        task_group_id: str | None = None,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
    ) -> TaskStatesResponse:
        """Get task states given criteria."""
        params: dict[str, Any]
        params = {
            "dag_id": dag_id,
            "task_ids": task_ids,
            "task_group_id": task_group_id,
            "logical_dates": [d.isoformat() for d in logical_dates] if logical_dates is not None else None,
            "run_ids": run_ids,
        }

        # Remove None values from params
        params = {k: v for k, v in params.items() if v is not None}

        if map_index is not None and map_index >= 0:
            params.update({"map_index": map_index})

        resp = self.client.get("task-instances/states", params=params)
        return TaskStatesResponse.model_validate_json(resp.read())

    def get_task_breakcrumbs(
        self,
        dag_id: str,
        run_id: str,
    ) -> TaskBreadcrumbsResponse:
        params = {"dag_id": dag_id, "run_id": run_id}
        resp = self.client.get("task-instances/breadcrumbs", params=params)
        return TaskBreadcrumbsResponse.model_validate_json(resp.read())

    def validate_inlets_and_outlets(self, id: uuid.UUID) -> InactiveAssetsResponse:
        """Validate whether there're inactive assets in inlets and outlets of a given task instance."""
        resp = self.client.get(f"task-instances/{id}/validate-inlets-and-outlets")
        return InactiveAssetsResponse.model_validate_json(resp.read())


class ConnectionOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(self, conn_id: str) -> ConnectionResponse | ErrorResponse:
        """Get a connection from the API server."""
        try:
            resp = self.client.get(_path("connections", tail=conn_id))
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.debug(
                    "Connection not found",
                    conn_id=conn_id,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND, detail={"conn_id": conn_id})
            if e.response.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                # Surface authz failures as a distinct ErrorType so the
                # ExecutionAPISecretsBackend can refuse to fall back to a
                # less-restrictive backend (e.g. env vars). 401/403 must
                # not be conflated with "not found".
                log.debug(
                    "Connection access denied",
                    conn_id=conn_id,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(
                    error=ErrorType.PERMISSION_DENIED,
                    detail={"conn_id": conn_id, "status_code": e.response.status_code},
                )
            raise
        return ConnectionResponse.model_validate_json(resp.read())


class VariableOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(self, key: str) -> VariableResponse | ErrorResponse:
        """Get a variable from the API server."""
        try:
            resp = self.client.get(_path("variables", tail=key))
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.debug(
                    "Variable not found",
                    key=key,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND, detail={"key": key})
            if e.response.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
                # See ConnectionOperations.get() above for rationale —
                # authz failures must not be conflated with "not found".
                log.debug(
                    "Variable access denied",
                    key=key,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(
                    error=ErrorType.PERMISSION_DENIED,
                    detail={"key": key, "status_code": e.response.status_code},
                )
            raise
        return VariableResponse.model_validate_json(resp.read())

    def set(self, key: str, value: str, description: str | None = None) -> OKResponse:
        """Set an Airflow Variable via the API server."""
        body = VariablePostBody(val=value, description=description)
        self.client.put(_path("variables", tail=key), content=body.model_dump_json())
        # Any error from the server will anyway be propagated down to the supervisor,
        # so we choose to send a generic response to the supervisor over the server response to
        # decouple from the server response string
        return OKResponse(ok=True)

    def delete(
        self,
        key: str,
    ) -> OKResponse:
        """Delete a variable with given key via the API server."""
        self.client.delete(_path("variables", tail=key))
        # Any error from the server will anyway be propagated down to the supervisor,
        # so we choose to send a generic response to the supervisor over the server response to
        # decouple from the server response string
        return OKResponse(ok=True)

    def keys(self, prefix: str | None = None, limit: int = 1000, offset: int = 0) -> VariableKeysResponse:
        """List variable keys from the API server, optionally filtered by key prefix."""
        params: dict[str, str | int] = {"limit": limit, "offset": offset}
        if prefix is not None:
            params["prefix"] = prefix
        resp = self.client.get("variables/keys", params=params)
        return VariableKeysResponse.model_validate_json(resp.read())


_OMITTED_MAP_INDEX_RESOLVED_VERSION = "2027-02-28"
_XCOM_REGION_PARAMS_VERSION = "2027-02-28"


def _require_xcom_region_params(response: httpx2.Response) -> None:
    """
    Refuse the answer to an XCom read that named a loop region when the server is older than that.

    Such a server ignores the two query parameters and answers from the reader's own pass of the
    loop, with a 200 or a 404 like any other read: the value of another pass, or none, would be taken
    for the one asked for. The server says in its response which version it matched.
    """
    server_version = response.headers.get("Airflow-API-Version", API_VERSION)
    if server_version < _XCOM_REGION_PARAMS_VERSION:
        raise RuntimeError(
            f"The API server answered with Execution API version {server_version}, which ignores the "
            f"loop region of an XCom read. Reading the result of an iterated task from inside a loop "
            f"needs an API server with version {_XCOM_REGION_PARAMS_VERSION} or newer: upgrade the "
            f"API server to the release of this worker."
        )


def _build_xcom_slice_path(xcom_path: str) -> str:
    return f"{xcom_path}/slice"


def _find_slice_redirect(response: httpx2.Response) -> httpx2.URL | None:
    """
    Return where a Get XCom response redirects to, if that is its slice endpoint.

    The server does so for an omitted map index on a mapped task, since the
    slice lists one stored value per instance.
    """
    if response.status_code != HTTPStatus.TEMPORARY_REDIRECT or "location" not in response.headers:
        return None
    target = response.request.url.join(response.headers["location"])
    return target if target.path == _build_xcom_slice_path(response.request.url.path) else None


class XComOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def head(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        *,
        previous_iteration: bool = False,
    ) -> XComCountResponse:
        """Get the number of mapped XCom values."""
        params: dict[str, str | int] = {}
        if previous_iteration:
            params["previous_iteration"] = True
        resp = self.client.head(_path("xcoms", dag_id, run_id, task_id, tail=key), params=params)

        # content_range: str | None
        if not (content_range := resp.headers["Content-Range"]) or not content_range.startswith(
            "map_indexes "
        ):
            raise RuntimeError(f"Unable to parse Content-Range header from HEAD {resp.request.url}")
        return XComCountResponse(len=int(content_range[len("map_indexes ") :]))

    def get(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        map_index: int | None = None,
        include_prior_dates: bool = False,
        *,
        previous_iteration: bool = False,
        region_id: uuid.UUID | None = None,
        region_index: int | None = None,
    ) -> XComResponse | XComSequenceSliceResponse:
        """
        Get a XCom value from the API server.

        Any *map_index* is sent as given. An omitted one reads the task's
        result: its value, or for a mapped task the values of all its
        instances, as a slice response. A mapped task with no values, or one
        read with *include_prior_dates*, reads as not found.
        """
        params: dict[str, str | int] = {}
        if previous_iteration:
            params["previous_iteration"] = True
        # Sent only when set, so a read without them works with servers older than the parameters.
        # A read with them does not: see _require_xcom_region_params.
        in_region = region_id is not None or region_index is not None
        if region_id is not None:
            params["region_id"] = str(region_id)
        if region_index is not None:
            params["region_index"] = region_index
        if map_index is not None:
            params["map_index"] = map_index
        if include_prior_dates:
            params.update({"include_prior_dates": include_prior_dates})
        try:
            resp = self.client.get(_path("xcoms", dag_id, run_id, task_id, tail=key), params=params)
        except ServerResponseError as e:
            if in_region and e.response.status_code in (HTTPStatus.BAD_REQUEST, HTTPStatus.NOT_FOUND):
                # The two refusals of a server that ignored the region: it refuses a reader outside
                # the loop (400) and answers one inside it from its own pass (404 when it has none).
                # Any other error (not allowed, a conflict, a server error) says nothing about
                # the region and is raised as it is.
                _require_xcom_region_params(e.response)
            if e.response.status_code != HTTPStatus.NOT_FOUND:
                raise
            # No slice read for a region: that endpoint takes none, so inside a loop region it
            # would mix iterations.
            if not in_region:
                mapped = self._get_mapped_slice_or_none(
                    dag_id,
                    run_id,
                    task_id,
                    key,
                    map_index,
                    include_prior_dates=include_prior_dates,
                    previous_iteration=previous_iteration,
                    server_version=e.response.headers.get("Airflow-API-Version", API_VERSION),
                )
                if mapped is not None:
                    return mapped
            log.debug(
                "XCom not found",
                dag_id=dag_id,
                run_id=run_id,
                task_id=task_id,
                key=key,
                map_index=map_index,
                detail=e.detail,
                status_code=e.response.status_code,
            )
            # A missing XCom is not an error, as in Airflow 2; xcom_pull then returns its default.
            return XComResponse(key=key, value=None)
        except httpx2.HTTPStatusError as e:  # require_2xx raises for the redirect too.
            if (slice_url := _find_slice_redirect(e.response)) is None:
                raise
            mapped = XComSequenceSliceResponse.model_validate_json(self.client.get(slice_url).read())
            # A mapped task with no values is not found not an empty slice.
            return mapped if mapped.root else XComResponse(key=key, value=None)
        if in_region:
            _require_xcom_region_params(resp)
        return XComResponse.model_validate_json(resp.read())

    def _get_mapped_slice_or_none(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        map_index: int | None,
        *,
        include_prior_dates: bool,
        previous_iteration: bool,
        server_version: str,
    ) -> XComSequenceSliceResponse | None:
        """
        Read a mapped task's values from the slice endpoint.

        This is for a server that reads map index -1 for an omitted map index,
        and so finds nothing for a mapped task. A server that resolves it by
        how the task is defined redirects a mapped task's read instead.
        A read with *include_prior_dates* is left not found, since the slice
        mixes earlier runs' values.
        """
        if map_index is not None or include_prior_dates:
            return None
        if server_version >= _OMITTED_MAP_INDEX_RESOLVED_VERSION:
            return None
        response = self.get_sequence_slice(
            dag_id,
            run_id,
            task_id,
            key,
            None,
            None,
            None,
            previous_iteration=previous_iteration,
        )
        return response if response.root else None  # Empty may also be an unmapped task.

    def set(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        value,
        map_index: int | None = None,
        *,
        dag_result: bool = False,
        mapped_length: int | None = None,
    ) -> OKResponse:
        """Set a XCom value via the API server."""
        params: dict[str, str | int] = {}
        if dag_result:
            params["dag_result"] = dag_result
        if map_index is not None and map_index >= 0:
            params["map_index"] = map_index
        if mapped_length is not None and mapped_length >= 0:
            params["mapped_length"] = mapped_length
        self.client.post(_path("xcoms", dag_id, run_id, task_id, tail=key), params=params, json=value)
        # Any error from the server will anyway be propagated down to the supervisor,
        # so we choose to send a generic response to the supervisor over the server response to
        # decouple from the server response string
        return OKResponse(ok=True)

    def delete(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        map_index: int | None = None,
    ) -> OKResponse:
        """Delete a XCom with given key via the API server."""
        params: dict[str, str | int] = {}
        if map_index is not None and map_index >= 0:
            params["map_index"] = map_index
        self.client.delete(_path("xcoms", dag_id, run_id, task_id, tail=key), params=params)
        # Any error from the server will anyway be propagated down to the supervisor,
        # so we choose to send a generic response to the supervisor over the server response to
        # decouple from the server response string
        return OKResponse(ok=True)

    def get_sequence_item(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        offset: int,
        *,
        previous_iteration: bool = False,
    ) -> XComSequenceIndexResponse | ErrorResponse:
        params: dict[str, str | int] = {}
        if previous_iteration:
            params["previous_iteration"] = True
        try:
            resp = self.client.get(
                f"{_path('xcoms', dag_id, run_id, task_id, tail=key)}/item/{offset}",
                params=params,
            )
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.debug(
                    "XCom not found",
                    dag_id=dag_id,
                    run_id=run_id,
                    task_id=task_id,
                    key=key,
                    offset=offset,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(
                    error=ErrorType.XCOM_NOT_FOUND,
                    detail={
                        "dag_id": dag_id,
                        "run_id": run_id,
                        "task_id": task_id,
                        "key": key,
                        "offset": offset,
                    },
                )
            raise
        return XComSequenceIndexResponse.model_validate_json(resp.read())

    def get_sequence_slice(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        start: int | None,
        stop: int | None,
        step: int | None,
        include_prior_dates: bool = False,
        *,
        previous_iteration: bool = False,
    ) -> XComSequenceSliceResponse:
        params: dict[str, str | int] = {}
        if previous_iteration:
            params["previous_iteration"] = True
        if start is not None:
            params["start"] = start
        if stop is not None:
            params["stop"] = stop
        if step is not None:
            params["step"] = step
        if include_prior_dates:
            params["include_prior_dates"] = include_prior_dates
        resp = self.client.get(
            _build_xcom_slice_path(_path("xcoms", dag_id, run_id, task_id, tail=key)),
            params=params,
        )
        return XComSequenceSliceResponse.model_validate_json(resp.read())


class TaskStateStoreOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(self, ti_id: uuid.UUID, key: str) -> TaskStateStoreResponse | ErrorResponse:
        """Get a task store value from the API server."""
        try:
            resp = self.client.get(_path("store/ti", ti_id, tail=key))
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.debug("Task store key not found", ti_id=ti_id, key=key)
                return ErrorResponse(error=ErrorType.TASK_STORE_NOT_FOUND, detail={"key": key})
            raise
        return TaskStateStoreResponse.model_validate_json(resp.read())

    def set(self, ti_id: uuid.UUID, key: str, value: JsonValue, expires_at: datetime | None) -> OKResponse:
        """Set a task store value via the API server."""
        body = TaskStateStorePutBody(value=value, expires_at=expires_at)
        self.client.put(_path("store/ti", ti_id, tail=key), content=body.model_dump_json())
        return OKResponse(ok=True)

    def delete(self, ti_id: uuid.UUID, key: str) -> OKResponse:
        """Delete a single task store key via the API server."""
        self.client.delete(_path("store/ti", ti_id, tail=key))
        return OKResponse(ok=True)

    def clear(self, ti_id: uuid.UUID) -> OKResponse:
        """Clear all task store keys for a task instance via the API server."""
        self.client.delete(_path("store/ti", ti_id))
        return OKResponse(ok=True)


class AssetStateStoreOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def _resolve_endpoint(
        self, op: str, *, key: str | None = None, name: str | None = None, uri: str | None = None
    ) -> tuple[str, dict[str, str]]:
        if name:
            params: dict[str, str] = {"name": name}
            endpoint = f"store/asset/by-name/{op}"
        elif uri:
            params = {"uri": uri}
            endpoint = f"store/asset/by-uri/{op}"
        else:
            raise ValueError("Either `name` or `uri` must be provided")
        if key is not None:
            params["key"] = key
        return endpoint, params

    def get(
        self, key: str, *, name: str | None = None, uri: str | None = None
    ) -> AssetStateStoreResponse | ErrorResponse:
        """Get an asset store value from the API server."""
        endpoint, params = self._resolve_endpoint("value", key=key, name=name, uri=uri)
        try:
            resp = self.client.get(endpoint, params=params)
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.debug("Asset store key not found", name=name, uri=uri, key=key)
                return ErrorResponse(error=ErrorType.ASSET_STORE_NOT_FOUND, detail={"key": key})
            raise
        return AssetStateStoreResponse.model_validate_json(resp.read())

    def set(
        self, key: str, value: JsonValue, *, name: str | None = None, uri: str | None = None
    ) -> OKResponse:
        """Set an asset store value via the API server."""
        endpoint, params = self._resolve_endpoint("value", key=key, name=name, uri=uri)
        self.client.put(
            endpoint, params=params, content=AssetStateStorePutBody(value=value).model_dump_json()
        )
        return OKResponse(ok=True)

    def delete(self, key: str, *, name: str | None = None, uri: str | None = None) -> OKResponse:
        """Delete a single asset store key via the API server."""
        endpoint, params = self._resolve_endpoint("value", key=key, name=name, uri=uri)
        self.client.delete(endpoint, params=params)
        return OKResponse(ok=True)

    def clear(self, *, name: str | None = None, uri: str | None = None) -> OKResponse:
        """Clear all store keys for an asset via the API server."""
        endpoint, params = self._resolve_endpoint("clear", name=name, uri=uri)
        self.client.delete(endpoint, params=params)
        return OKResponse(ok=True)


class AssetOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(self, name: str | None = None, uri: str | None = None) -> AssetResponse | ErrorResponse:
        """Get Asset value from the API server."""
        if name:
            endpoint = "assets/by-name"
            params = {"name": name}
        elif uri:
            endpoint = "assets/by-uri"
            params = {"uri": uri}
        else:
            raise ValueError("Either `name` or `uri` must be provided")

        try:
            resp = self.client.get(endpoint, params=params)
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.NOT_FOUND:
                log.error(
                    "Asset not found",
                    params=params,
                    detail=e.detail,
                    status_code=e.response.status_code,
                )
                return ErrorResponse(error=ErrorType.ASSET_NOT_FOUND, detail=params)
            raise

        return AssetResponse.model_validate_json(resp.read())

    def get_by_alias(self, alias_name: str) -> AssetsByAliasResult:
        """Get all Assets resolved from an AssetAlias."""
        resp = self.client.get("assets/by-alias", params={"alias_name": alias_name})
        return AssetsByAliasResult.from_asset_responses(
            [AssetResponse.model_validate(a) for a in resp.json()]
        )


class AssetEventOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(
        self,
        name: str | None = None,
        uri: str | None = None,
        alias_name: str | None = None,
        after: datetime | None = None,
        before: datetime | None = None,
        ascending: bool = True,
        limit: int | None = None,
        partition_key: str | None = None,
        partition_key_regexp_pattern: str | None = None,
        extra: dict[str, str] | None = None,
    ) -> AssetEventsResponse:
        """Get Asset event from the API server."""
        common_params: dict[str, Any] = {}
        if after:
            common_params["after"] = after.isoformat()
        if before:
            common_params["before"] = before.isoformat()
        common_params["ascending"] = ascending
        if limit is not None:
            common_params["limit"] = limit
        if partition_key is not None:
            common_params["partition_key"] = partition_key
        if partition_key_regexp_pattern is not None:
            common_params["partition_key_regexp_pattern"] = partition_key_regexp_pattern
        extra_params: list[tuple[str, str]] = []
        if extra:
            extra_params = [("extra", f"{k}={v}") for k, v in extra.items()]
        if name or uri:
            resp = self.client.get(
                "asset-events/by-asset",
                params=[*{"name": name, "uri": uri, **common_params}.items(), *extra_params],
            )
        elif alias_name:
            resp = self.client.get(
                "asset-events/by-asset-alias",
                params=[*{"name": alias_name, **common_params}.items(), *extra_params],
            )
        else:
            raise ValueError("Either `name`, `uri` or `alias_name` must be provided")

        return AssetEventsResponse.model_validate_json(resp.read())


class DagRunOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def trigger(
        self,
        dag_id: str,
        run_id: str,
        conf: dict | None = None,
        logical_date: datetime | None = None,
        run_after: datetime | None = None,
        reset_dag_run: bool = False,
        note: str | None = None,
    ) -> OKResponse | ErrorResponse:
        """Trigger a Dag run via the API server."""
        body = TriggerDAGRunPayload(
            logical_date=logical_date,
            conf=conf or {},
            reset_dag_run=reset_dag_run,
            note=note,
            run_after=run_after,
        )

        try:
            self.client.post(
                _path("dag-runs", dag_id, run_id),
                content=body.model_dump_json(exclude_defaults=True),
            )
        except ServerResponseError as e:
            if e.response.status_code == HTTPStatus.CONFLICT:
                if reset_dag_run:
                    log.info("Dag Run already exists; Resetting Dag Run.", dag_id=dag_id, run_id=run_id)
                    return self.clear(run_id=run_id, dag_id=dag_id)

                log.info("Dag Run already exists!", detail=e.detail, dag_id=dag_id, run_id=run_id)
                return ErrorResponse(error=ErrorType.DAGRUN_ALREADY_EXISTS)
            raise

        return OKResponse(ok=True)

    def clear(self, dag_id: str, run_id: str) -> OKResponse:
        """Clear a Dag run via the API server."""
        self.client.post(f"{_path('dag-runs', dag_id, run_id)}/clear")
        # TODO: Error handling
        return OKResponse(ok=True)

    def get_detail(self, dag_id: str, run_id: str) -> DagRun:
        """Get detail of a dag run."""
        resp = self.client.get(_path("dag-runs", dag_id, run_id))
        return DagRun.model_validate_json(resp.read())

    def get_state(self, dag_id: str, run_id: str) -> DagRunStateResponse:
        """Get the state of a Dag run via the API server."""
        resp = self.client.get(f"{_path('dag-runs', dag_id, run_id)}/state")
        return DagRunStateResponse.model_validate_json(resp.read())

    def get_count(
        self,
        dag_id: str,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
        states: list[str] | None = None,
    ) -> DRCount:
        """Get count of Dag runs matching the given criteria."""
        params = {
            "dag_id": dag_id,
            "logical_dates": [d.isoformat() for d in logical_dates] if logical_dates is not None else None,
            "run_ids": run_ids,
            "states": states,
        }

        # Remove None values from params
        params = {k: v for k, v in params.items() if v is not None}

        resp = self.client.get("dag-runs/count", params=params)
        return DRCount(count=resp.json())

    def get_previous(
        self,
        dag_id: str,
        logical_date: datetime,
        state: str | None = None,
    ) -> PreviousDagRunResult:
        """Get the previous DAG run before the given logical date, optionally filtered by state."""
        params = {
            "dag_id": dag_id,
            "logical_date": logical_date.isoformat(),
        }
        if state:
            params["state"] = state
        resp = self.client.get("dag-runs/previous", params=params)
        return PreviousDagRunResult(dag_run=resp.json())


class DagsOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get(self, dag_id: str) -> DagResponse:
        """Get a DAG via the API server."""
        resp = self.client.get(_path("dags", tail=dag_id))
        return DagResponse.model_validate_json(resp.read())


class HITLOperations:
    """
    Operations related to Human in the loop. Require Airflow 3.1+.

    :meta: private
    """

    __slots__ = ("client",)

    def __init__(self, client: Client) -> None:
        self.client = client

    def add_response(
        self,
        *,
        ti_id: uuid.UUID,
        options: list[str],
        subject: str,
        body: str | None = None,
        defaults: list[str] | None = None,
        multiple: bool = False,
        params: dict[str, dict[str, Any]] | None = None,
        assigned_users: list[HITLUser] | None = None,
    ) -> HITLDetailRequest:
        """Add a Human-in-the-loop response that waits for human response for a specific Task Instance."""
        payload = CreateHITLDetailPayload(
            ti_id=ti_id,
            options=options,
            subject=subject,
            body=body,
            defaults=defaults,
            multiple=multiple,
            params=params,
            assigned_users=assigned_users,
        )
        resp = self.client.post(
            _path("/hitlDetails", ti_id),
            content=payload.model_dump_json(),
            # One key per request, reused by the client's retries, so a retried POST cannot replace
            # the request (and discard an answer) after the first attempt was stored.
            headers={"content-type": "application/json", "Idempotency-Key": str(uuid.uuid4())},
        )
        return HITLDetailRequest.model_validate_json(resp.read())

    def update_response(
        self,
        *,
        ti_id: uuid.UUID,
        chosen_options: list[str],
        params_input: dict[str, Any],
    ) -> HITLDetailResponse:
        """Update an existing Human-in-the-loop response."""
        payload = UpdateHITLDetail(
            ti_id=ti_id,
            chosen_options=chosen_options,
            params_input=params_input,
        )
        resp = self.client.patch(
            _path("/hitlDetails", ti_id),
            content=payload.model_dump_json(),
        )
        return HITLDetailResponse.model_validate_json(resp.read())

    def get_detail_response(self, ti_id: uuid.UUID) -> HITLDetailResponse:
        """Get content part of a Human-in-the-loop response for a specific Task Instance."""
        resp = self.client.get(_path("/hitlDetails", ti_id))
        return HITLDetailResponse.model_validate_json(resp.read())


class ConnectionTestOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def get_connection(self, connection_test_id: uuid.UUID) -> ConnectionTestConnectionResponse:
        """Fetch connection data for a test request from the API server."""
        resp = self.client.get(f"{_path('connection-tests', connection_test_id)}/connection")
        return ConnectionTestConnectionResponse.model_validate_json(resp.read())

    def update_state(
        self, id: uuid.UUID, state: ConnectionTestState, result_message: str | None = None
    ) -> None:
        """Report the state of a connection test to the API server."""
        if result_message is not None:
            result_message = result_message[:2000]
        body = ConnectionTestResultBody(
            state=state,
            result_message=ResultMessage(result_message) if result_message is not None else None,
        )
        self.client.patch(_path("connection-tests", id), content=body.model_dump_json())


class CallbackOperations:
    __slots__ = ("client",)

    def __init__(self, client: Client):
        self.client = client

    def run(self, callback_id: uuid.UUID) -> int | None:
        """
        Exchange the single-use callback token for an execution token.

        Retries resend the same attempt ID, so the server accepts a retry whose first response was lost,
        but not a second delivery of the callback. An older server uses up the token on the first request
        it handles, and a retry after that gets a 409. So give a slow server longer to answer, and keep
        retrying for longer while it is down.

        :return: The worker heartbeat timeout in seconds if the server enabled heartbeats, else ``None``.
        :raises CallbackAlreadyStartedError: If another delivery started the callback and the scheduler
            settles it if that worker is lost, or the callback can no longer start.
        """
        body = CallbackRunPayload(hostname=get_hostname(), pid=os.getpid(), attempt_id=uuid.uuid4())
        reached_server = False

        def before_sleep(retry_state) -> None:
            # Only an attempt that may have reached the server can have used the token.
            nonlocal reached_server
            if not isinstance(retry_state.outcome.exception(), (httpx2.ConnectError, httpx2.ConnectTimeout)):
                reached_server = True
            _log_and_trace_retry(retry_state)

        retrying = Retrying(
            retry=retry_if_exception(_should_retry_api_request),
            stop=_callback_run_stop(),
            wait=wait_random_exponential(min=API_RETRY_WAIT_MIN, max=API_RETRY_WAIT_MAX),
            before_sleep=before_sleep,
            reraise=True,
        )
        try:
            response = retrying(
                self.client.request,
                "PATCH",
                f"callbacks/{callback_id}/run",
                retry=False,
                content=body.model_dump_json(),
                headers={"content-type": "application/json", "Prefer": "callback-heartbeat"},
                timeout=httpx2.Timeout(API_TIMEOUT, read=API_CALLBACK_RUN_READ_TIMEOUT),
            )
        except httpx2.HTTPStatusError as e:
            if e.response.status_code != HTTPStatus.CONFLICT:
                raise
            detail = getattr(e, "detail", None)
            # Nothing else settles a callback whose running worker is unmonitored, or one an older
            # server refused, so the executor's failure event must still reach the scheduler.
            if not isinstance(detail, dict) or (
                detail.get("reason") == "invalid_state"
                and (
                    detail.get("previous_state") is None
                    or (detail["previous_state"] == "running" and not detail.get("worker_is_monitored"))
                )
            ):
                if reached_server:
                    log.error(
                        "Callback token already used, possibly by an earlier attempt of this exchange",
                        callback_id=callback_id,
                        attempts=retrying.statistics["attempt_number"],
                    )
                raise
            raise CallbackAlreadyStartedError(
                f"Callback {callback_id} already started, or can no longer start"
            ) from e
        timeout = response.headers.get("Airflow-Callback-Heartbeat-Timeout")
        return int(timeout) if timeout is not None else None

    def heartbeat(self, callback_id: uuid.UUID, *, timeout: float) -> None:
        """Renew the worker lease. The supervision loop retries transient errors."""
        self.client.request(
            "PUT", f"callbacks/{callback_id}/heartbeat", retry=False, timeout=min(timeout, API_TIMEOUT)
        )

    def get_context(self, callback_id: uuid.UUID) -> CallbackContextResponse:
        """Fetch the context of a running Dag-attribute callback from the API server."""
        resp = self.client.get(f"callbacks/{callback_id}/context")
        return CallbackContextResponse.model_validate_json(resp.read())

    def get_previous_successful_dagrun(self, callback_id: uuid.UUID) -> PrevSuccessfulDagRunResponse:
        """Fetch the last successful run of the callback's Dag before its own Dag run."""
        resp = self.client.get(f"callbacks/{callback_id}/previous-successful-dagrun")
        return PrevSuccessfulDagRunResponse.model_validate_json(resp.read())

    def finish(self, callback_id: uuid.UUID, state: CallbackTerminalState, output: str | None = None) -> None:
        """Report the terminal state of a callback to the API server."""
        body = CallbackTerminalStatePayload(state=state, output=output)
        self.client.patch(f"callbacks/{callback_id}/state", content=body.model_dump_json())


class BearerAuth(httpx2.Auth):
    def __init__(self, token: str):
        self.token: str = token

    def auth_flow(self, request: httpx2.Request):
        if self.token:
            request.headers["Authorization"] = "Bearer " + self.token
        yield request


# This exists as an aid for debugging or local running via the `dry_run` argument to Client. It doesn't make
# sense for returning connections etc.
def noop_handler(request: httpx2.Request) -> httpx2.Response:
    path = request.url.path
    log.debug("Dry-run request", method=request.method, path=path)

    if path.startswith("/task-instances/") and path.endswith("/run"):
        # Return a fake context
        return httpx2.Response(
            200,
            json={
                "dag_run": {
                    "dag_id": "test_dag",
                    "run_id": "test_run",
                    "logical_date": "2021-01-01T00:00:00Z",
                    "start_date": "2021-01-01T00:00:00Z",
                    "run_type": DagRunType.MANUAL,
                    "run_after": "2021-01-01T00:00:00Z",
                    "consumed_asset_events": [],
                },
                "max_tries": 0,
                "should_retry": False,
            },
        )
    return httpx2.Response(200, json={"text": "Hello, world!"})


# Note: Given defaults make attempts after 1, 3, 7, 15 and fails after 31seconds
API_RETRIES = conf.getint("workers", "execution_api_retries")
API_RETRY_WAIT_MIN = conf.getfloat("workers", "execution_api_retry_wait_min")
API_RETRY_WAIT_MAX = conf.getfloat("workers", "execution_api_retry_wait_max")
API_SSL_CERT_PATH = conf.get("api", "ssl_cert")
API_SSL_CA_FILE_PATH = conf.get("api", "ssl_ca_file", fallback=None)
API_TIMEOUT = conf.getfloat("workers", "execution_api_timeout")
# The callback token exchange waits for one answer as long as the usual retries would wait on timeouts.
API_CALLBACK_RUN_READ_TIMEOUT = API_TIMEOUT * max(API_RETRIES, 1)
API_CLIENT_SSL_CERT = conf.get("api", "client_ssl_cert", fallback=None)
API_CLIENT_SSL_KEY = conf.get("api", "client_ssl_key", fallback=None)
API_CLIENT_USE_PUBLIC_CERTS = conf.getboolean("api", "client_use_public_certs", fallback=True)


def _callback_run_stop() -> stop_base:
    """Make at least the usual number of attempts, and keep going while the server is down."""
    return stop_after_attempt(API_RETRIES) & stop_after_delay(API_RETRY_WAIT_MAX)


def _should_retry_api_request(exception: BaseException) -> bool:
    """Determine if an API request should be retried based on the exception type."""
    if isinstance(exception, httpx2.HTTPStatusError):
        return exception.response.status_code >= 500

    return isinstance(exception, httpx2.RequestError)


# The monotonic deadline and cancellation of the callback operation making requests on this thread.
callback_request_budget: ContextVar[tuple[float | None, Event] | None] = ContextVar(
    "callback_request_budget", default=None
)


class Client(httpx2.Client):
    @lru_cache()
    @staticmethod
    def _get_ssl_context_cached(ca_file: str | None = None, ca_path: str | None = None) -> ssl.SSLContext:
        """
        Cache SSL context to prevent memory growth from repeated context creation.

        If `client_use_public_certs` is enabled, the system trust store is trusted alongside any
        explicitly loaded CAs.

        :param ca_file: Certificate Authority, optional.
        :param ca_path: Certificate File, optional.
        """
        ctx: ssl.SSLContext
        if API_CLIENT_USE_PUBLIC_CERTS:
            log.info("Using public CAs from the system trust store")
            ctx = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            if ca_file:
                ctx.load_verify_locations(ca_file)
        else:
            ctx = ssl.create_default_context(cafile=ca_file)
        if ca_path:
            ctx.load_verify_locations(ca_path)
        return ctx

    def __init__(self, *, base_url: str | None, dry_run: bool = False, token: str, **kwargs: Any):
        if (not base_url) ^ dry_run:
            raise ValueError(f"Can only specify one of {base_url=} or {dry_run=}")
        self._auth_refresh_lock = Lock()
        auth = BearerAuth(token)

        if dry_run:
            # If dry run is requested, install a no op handler so that simple tasks can "heartbeat" using a
            # real client, but just don't make any HTTP requests
            kwargs.setdefault("transport", httpx2.MockTransport(noop_handler))
            kwargs.setdefault("base_url", "dry-run://server")
        else:
            kwargs["base_url"] = base_url
            # Call via the class to avoid binding lru_cache wires to this instance.
            kwargs["verify"] = type(self)._get_ssl_context_cached(API_SSL_CA_FILE_PATH, API_SSL_CERT_PATH)

            if API_CLIENT_SSL_CERT or API_CLIENT_SSL_KEY:
                if not (API_CLIENT_SSL_CERT and API_CLIENT_SSL_KEY):
                    raise ValueError("Both client_ssl_cert and client_ssl_key must be set.")

                kwargs["cert"] = (API_CLIENT_SSL_CERT, API_CLIENT_SSL_KEY)

        # Set timeout if not explicitly provided
        kwargs.setdefault("timeout", API_TIMEOUT)

        pyver = f"{'.'.join(map(str, sys.version_info[:3]))}"
        super().__init__(
            auth=auth,
            headers={
                "user-agent": f"apache-airflow-task-sdk/{__version__} (Python/{pyver})",
                "airflow-api-version": API_VERSION,
            },
            event_hooks={
                "response": [self._update_auth, require_2xx],
                "request": [add_correlation_id, inject_trace_context],
            },
            **kwargs,
        )

    def _update_auth(self, response: httpx2.Response):
        if new_token := response.headers.get("Refreshed-API-Token"):
            with self._auth_refresh_lock:
                # A slow request may finish after a concurrent heartbeat already refreshed its token.
                current = self.auth
                if isinstance(current, BearerAuth) and response.request.headers.get("Authorization") == (
                    "Bearer " + current.token if current.token else None
                ):
                    log.debug("Execution API issued us a refreshed Task token")
                    self.auth = BearerAuth(new_token)

    def request(self, *args, retry: bool = True, **kwargs):
        """
        Make a request using our httpx2.Client.request with a default retry policy.

        Pass ``retry=False`` to bypass the default retry policy.
        """
        if not retry:
            return self._request_without_retry(*args, **kwargs)
        return self._request_with_retry(*args, **kwargs)

    def _request_without_retry(self, *args, **kwargs):
        if budget := callback_request_budget.get():
            deadline, cancelled = budget
            remaining = None if deadline is None else deadline - time.monotonic()
            if cancelled.is_set() or (remaining is not None and remaining <= 0):
                raise TimeoutError("Callback stopped waiting for the Execution API")
            if remaining is not None:
                timeout = kwargs.get("timeout", httpx2.USE_CLIENT_DEFAULT)
                configured = self.timeout if timeout is httpx2.USE_CLIENT_DEFAULT else httpx2.Timeout(timeout)
                kwargs["timeout"] = httpx2.Timeout(
                    **{
                        phase: remaining if limit is None else min(limit, remaining)
                        for phase, limit in configured.as_dict().items()
                    }
                )

        # Set content type as convenience if not already set
        if kwargs.get("content", None) is not None and "content-type" not in (
            kwargs.get("headers", {}) or {}
        ):
            kwargs["headers"] = {"content-type": "application/json"}

        return super().request(*args, **kwargs)

    @retry(
        retry=retry_if_exception(_should_retry_api_request),
        stop=stop_after_attempt(API_RETRIES),
        wait=wait_random_exponential(min=API_RETRY_WAIT_MIN, max=API_RETRY_WAIT_MAX),
        before_sleep=_log_and_trace_retry,
        reraise=True,
    )
    def _request_with_retry(self, *args, **kwargs):
        return self._request_without_retry(*args, **kwargs)

    # We "group" or "namespace" operations by what they operate on, rather than a flat namespace with all
    # methods on one object prefixed with the object type (`.task_instances.update` rather than
    # `task_instance_update` etc.)

    @lru_cache()  # type: ignore[misc]
    @property
    def task_instances(self) -> TaskInstanceOperations:
        """Operations related to TaskInstances."""
        return TaskInstanceOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def dag_runs(self) -> DagRunOperations:
        """Operations related to DagRuns."""
        return DagRunOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def connections(self) -> ConnectionOperations:
        """Operations related to Connections."""
        return ConnectionOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def variables(self) -> VariableOperations:
        """Operations related to Variables."""
        return VariableOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def xcoms(self) -> XComOperations:
        """Operations related to XComs."""
        return XComOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def assets(self) -> AssetOperations:
        """Operations related to Assets."""
        return AssetOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def asset_events(self) -> AssetEventOperations:
        """Operations related to Asset Events."""
        return AssetEventOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def task_state_store(self) -> TaskStateStoreOperations:
        """Operations related to task store."""
        return TaskStateStoreOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def asset_state_store(self) -> AssetStateStoreOperations:
        """Operations related to asset store."""
        return AssetStateStoreOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def hitl(self):
        """Operations related to HITL Responses."""
        return HITLOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def connection_tests(self) -> ConnectionTestOperations:
        """Operations related to Connection Tests."""
        return ConnectionTestOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def callbacks(self) -> CallbackOperations:
        """Operations related to Callbacks."""
        return CallbackOperations(self)

    @lru_cache()  # type: ignore[misc]
    @property
    def dags(self) -> DagsOperations:
        """Operations related to DAGs."""
        return DagsOperations(self)


def _has_json_body(response: httpx2.Response) -> bool:
    """Check whether a response declares a JSON body."""
    # Kept in sync with airflowctl.api.operations._has_json_body.
    # Media types are case-insensitive and may carry parameters (RFC 9110).
    media_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    return media_type == "application/json" or media_type.endswith("+json")


# This is only used for parsing. ServerResponseError is raised instead
class _ErrorBody(BaseModel):
    detail: list[RemoteValidationError] | dict[str, Any] | str

    def __repr__(self):
        return repr(self.detail)


class ServerResponseError(httpx2.HTTPStatusError):
    def __init__(self, message: str, *, request: httpx2.Request, response: httpx2.Response):
        super().__init__(message, request=request, response=response)

    detail: list[RemoteValidationError] | str | dict[str, Any] | None

    def __reduce__(self) -> tuple[Any, ...]:
        # Needed because https://github.com/encode/httpx/pull/3108 never landed, and httpx2
        # forked from httpx 0.28.1 without it.
        return Exception.__new__, (type(self),) + self.args, self.__dict__

    @classmethod
    def from_response(cls, response: httpx2.Response) -> ServerResponseError | None:
        if response.is_success:
            return None
        # 4xx or 5xx error?
        if not (400 <= response.status_code < 600):
            return None

        if not _has_json_body(response):
            return None

        detail: list[RemoteValidationError] | dict[str, Any] | None = None
        try:
            body = _ErrorBody.model_validate_json(response.read())

            if isinstance(body.detail, list):
                detail = body.detail
                msg = "Remote server returned validation error"
            elif isinstance(body.detail, dict):
                detail = body.detail
                msg = "Server returned error"
            else:
                msg = body.detail or "Un-parseable error"
        except Exception:
            try:
                detail = msgspec.json.decode(response.content)
            except Exception:
                # Fallback to a normal httpx2 error
                return None
            msg = "Server returned error"

        self = cls(msg, request=response.request, response=response)
        self.detail = detail
        return self
