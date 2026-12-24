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
An Execution API that serves one task instance from dictionaries, without a server or a database.

A request gets one of these answers:

* A read returns what the caller supplied or what the task stored. If there is no such value, the answer
  is "not found", and a read of an XCom, a Variable or a Connection is recorded as a miss.
* A write is stored. The task can read it back, and so can the caller after the run. A heartbeat is
  accepted and not kept.
* A request whose answer only the server knows, such as one about another Dag run, is refused and recorded.

Some answers are assumed, because only the server knows better. Every asset counts as active. When the
caller lets the task trigger Dag runs, every Dag exists and accepts the run, the form of the run id is not
checked, and a run that is neither the task's own nor one that it triggered counts as absent. That count is
recorded unless the task then triggers the run.

``InMemoryExecutionAPI`` lists the decisions of the server that this API repeats. The contract test in
airflow-core compares them with the server.
"""

from __future__ import annotations

import json
import re
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC
from functools import cached_property
from typing import Any
from urllib.parse import quote

import attrs
import httpx2
from pydantic import BaseModel, Field, JsonValue, TypeAdapter, ValidationError

from airflow.sdk._shared.serialization import FORBIDDEN_XCOM_KEYS
from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import (
    ConnectionResponse,
    PrevSuccessfulDagRunResponse,
    TaskStateStorePutBody,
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
    VariablePostBody,
    XComSequenceIndexResponse,
)
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.configuration import conf

# dag_id, run_id, task_id, key, map_index
_XComKey = tuple[str, str, str, str, int]

_TIStateUpdate = (
    TITerminalStatePayload
    | TISuccessStatePayload
    | TIDeferredStatePayload
    | TIRescheduleStatePayload
    | TIAwaitingInputStatePayload
    | TIRetryStatePayload
)

_NOT_FOUND = {"detail": {"reason": "not_found"}}

_EXTERNAL_CLEAR_TARGET_XCOM_KEY = "_airflow_external_clear_target"
_LOOP_XCOM_PREFIX = "_airflow_loop_"

_READS_PREVIOUS_ITERATION = "reads the result of the previous iteration of a task loop"
_READS_LOOP_REGION = "reads an XCom of a given iteration of a task loop"
_READS_ANOTHER_RUN = "reads an XCom of another Dag run"
_READS_PRIOR_DATES = "includes earlier Dag runs in an XCom lookup"
_COUNTS_OTHER_TASK_INSTANCES = "counts task instances other than those of its own mapped task in this Dag run"
_COUNTS_DAG_RUNS = "counts runs of a Dag"
_COUNTS_UNKNOWN_EXPANSION = "counts the instances of its own mapped task, whose number is not known"


@attrs.frozen
class _RouteSpec:
    """
    How a route is answered.

    :param handler: The method of ``InMemoryExecutionAPI`` that answers it.
    :param query: The query parameters it answers.
    :param refused_query: The query parameters it refuses, with what a task that sends one does.
    :param body: The type of the request body.
    """

    handler: str
    query: tuple[str, ...] = ()
    refused_query: dict[str, str] = attrs.field(factory=dict)
    body: Any = None

    @cached_property
    def body_adapter(self) -> TypeAdapter[Any]:
        return TypeAdapter(self.body)


# The first entry that matches a request answers it, so routes that match the same path are in the order of
# the server.
ROUTES: dict[str, _RouteSpec] = {
    "PATCH /task-instances/{task_instance_id}/run": _RouteSpec(
        "_start_task_instance", body=TIEnterRunningPayload
    ),
    "PATCH /task-instances/{task_instance_id}/state": _RouteSpec("_update_state", body=_TIStateUpdate),
    "PUT /task-instances/{task_instance_id}/heartbeat": _RouteSpec("_accept_heartbeat", body=TIHeartbeatInfo),
    "PUT /task-instances/{task_instance_id}/rtif": _RouteSpec(
        "_set_rendered_fields", body=dict[str, JsonValue]
    ),
    "PATCH /task-instances/{task_instance_id}/rendered-map-index": _RouteSpec(
        "_set_rendered_map_index", body=str
    ),
    "PATCH /task-instances/{task_instance_id}/skip-downstream": _RouteSpec(
        "_skip_downstream", body=TISkippedDownstreamTasksStatePayload
    ),
    "GET /task-instances/{task_instance_id}/validate-inlets-and-outlets": _RouteSpec("_validate_assets"),
    "GET /task-instances/{task_instance_id}/previous-successful-dagrun": _RouteSpec("_get_previous_success"),
    "GET /task-instances/count": _RouteSpec(
        "_count_own_task_instances",
        query=("dag_id", "run_ids", "task_ids"),
        refused_query=dict.fromkeys(
            ("map_index", "task_group_id", "logical_dates", "states"), _COUNTS_OTHER_TASK_INSTANCES
        ),
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/item/{offset}": _RouteSpec(
        "_get_xcom_item", refused_query={"previous_iteration": _READS_PREVIOUS_ITERATION}
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/slice": _RouteSpec(
        "_get_xcom_slice",
        query=("start", "stop", "step"),
        refused_query={
            "include_prior_dates": _READS_PRIOR_DATES,
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec(
        "_get_xcom",
        query=("map_index",),
        refused_query={
            "include_prior_dates": _READS_PRIOR_DATES,
            "offset": "reads a value of a mapped task by its position",
            "previous_iteration": _READS_PREVIOUS_ITERATION,
            "region_id": _READS_LOOP_REGION,
            "region_index": _READS_LOOP_REGION,
        },
    ),
    "HEAD /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec(
        "_count_xcoms",
        refused_query={
            "map_index": "counts the XComs of one map index",
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "POST /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec(
        "_set_xcom", query=("map_index", "dag_result", "mapped_length"), body=JsonValue
    ),
    "DELETE /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec("_delete_xcom", query=("map_index",)),
    "GET /connections/{connection_id:path}": _RouteSpec("_get_connection"),
    "GET /variables/keys": _RouteSpec("_list_variable_keys", query=("prefix", "limit", "offset")),
    "GET /variables/{variable_key:path}": _RouteSpec("_get_variable"),
    "PUT /variables/{variable_key:path}": _RouteSpec("_set_variable", body=VariablePostBody),
    "DELETE /variables/{variable_key:path}": _RouteSpec("_delete_variable"),
    "GET /store/ti/{task_instance_id}/{key:path}": _RouteSpec("_get_task_state"),
    "PUT /store/ti/{task_instance_id}/{key:path}": _RouteSpec("_set_task_state", body=TaskStateStorePutBody),
    "DELETE /store/ti/{task_instance_id}/{key:path}": _RouteSpec("_delete_task_state"),
    "DELETE /store/ti/{task_instance_id}": _RouteSpec("_clear_task_state"),
    "GET /dag-runs/count": _RouteSpec(
        "_count_dag_runs",
        query=("dag_id", "run_ids"),
        refused_query=dict.fromkeys(("logical_dates", "states"), _COUNTS_DAG_RUNS),
    ),
    "POST /dag-runs/{dag_id}/{run_id}": _RouteSpec("_trigger_dag_run", body=TriggerDAGRunPayload),
}

# Routes a task may call that this API refuses, with what a task that sends the request does.
REFUSED_ROUTES: dict[str, str] = {
    "PATCH /task-instances/{task_instance_id}/dag-run-note": "sets the note of its Dag run",
    "GET /task-instances/breadcrumbs": "reads the finished task instances of a Dag run",
    "GET /task-instances/states": "reads the states of task instances of a Dag",
    "GET /task-instances/previous/{dag_id}/{task_id}": "reads an earlier task instance of a task",
    "GET /task-reschedules/{task_instance_id}/start_date": "reads the start date of its first reschedule",
    "GET /store/asset/by-name/value": "reads a value from the state store of an asset",
    "PUT /store/asset/by-name/value": "writes a value to the state store of an asset",
    "DELETE /store/asset/by-name/value": "deletes a value from the state store of an asset",
    "DELETE /store/asset/by-name/clear": "clears the state store of an asset",
    "GET /store/asset/by-uri/value": "reads a value from the state store of an asset",
    "PUT /store/asset/by-uri/value": "writes a value to the state store of an asset",
    "DELETE /store/asset/by-uri/value": "deletes a value from the state store of an asset",
    "DELETE /store/asset/by-uri/clear": "clears the state store of an asset",
    "GET /asset-events/by-asset": "reads the events of an asset",
    "GET /asset-events/by-asset-alias": "reads the events of an asset alias",
    "GET /assets/by-alias": "reads the assets of an asset alias",
    "GET /assets/by-name": "reads an asset by its name",
    "GET /assets/by-uri": "reads an asset by its URI",
    "GET /dag-runs/previous": "reads an earlier run of a Dag",
    "GET /dag-runs/{dag_id}/{run_id}": "reads a Dag run",
    "GET /dag-runs/{dag_id}/{run_id}/state": "reads the state of a Dag run",
    "POST /dag-runs/{dag_id}/{run_id}/clear": "clears a Dag run",
    "GET /dags/{dag_id}": "reads the details of a Dag",
    "GET /hitlDetails/{task_instance_id}": "reads the response to a request for human input",
    "PATCH /hitlDetails/{task_instance_id}": "records the response to a request for human input",
    "POST /hitlDetails/{task_instance_id}": "asks a human for input",
}

# Routes of ROUTES that an API that does not record Dag run triggers refuses too.
_TRIGGER_ROUTES: dict[str, str] = {
    "GET /dag-runs/count": _COUNTS_DAG_RUNS,
    "POST /dag-runs/{dag_id}/{run_id}": "triggers a Dag run",
}


def get_reserved_xcom_key_error(key: str) -> str | None:
    """Return why the server rejects a write to a reserved XCom key, or None if the caller may write it."""
    if key.startswith(_LOOP_XCOM_PREFIX):
        return "Reserved loop XCom key"
    if key == _EXTERNAL_CLEAR_TARGET_XCOM_KEY:
        return "Reserved XCom key"
    return None


def _get_dag_run_conf_error(value: JsonValue, path: str = "conf") -> str | None:
    """Match the server's check for reserved serialization keys in Dag run configuration."""
    if isinstance(value, dict):
        if reserved := FORBIDDEN_XCOM_KEYS.intersection(value):
            return (
                f"Value error, {path} contains reserved serialization keys: {', '.join(sorted(reserved))}. "
                "These keys are reserved for internal use."
            )
        for key, item in value.items():
            if error := _get_dag_run_conf_error(item, f"{path}.{key}"):
                return error
    elif isinstance(value, list):
        for index, item in enumerate(value):
            if error := _get_dag_run_conf_error(item, f"{path}[{index}]"):
                return error
    return None


def _compile_path(template: str) -> re.Pattern[str]:
    """Match a path as Starlette, which the Task SDK does not depend on, matches the template."""
    return re.compile(
        "".join(
            f"(?P<{param[1]}>{'.*' if param[2] else '[^/]+'})"
            if (param := re.fullmatch(r"\{(\w+)(:path)?\}", part))
            else re.escape(part)
            for part in re.split(r"(\{\w+(?::path)?\})", template)
        )
    )


@attrs.frozen
class _Request:
    """A request for a route this API answers, with its path parameters and its body in the declared type."""

    route: str
    path: Mapping[str, str]
    query: httpx2.QueryParams
    body: Any

    def get_int(self, name: str) -> int | None:
        value = self.query.get(name)
        return None if value is None else int(value)


class _VariableKeyPage(BaseModel):
    limit: int = Field(1000, ge=1, le=10_000)
    offset: int = Field(0, ge=0)


class _NoRetryClient(Client):
    """Send each request once. The client retries a 501, which is how this API refuses a request."""

    def request(self, *args: Any, **kwargs: Any) -> httpx2.Response:
        kwargs["retry"] = False
        return super().request(*args, **kwargs)


class InMemoryExecutionAPI:
    """
    Answer the Execution API requests of one task instance from dictionaries.

    ``InProcessExecutionAPI`` in airflow-core runs the server routes against a metadata database.
    This class handles requests in the SDK without starting the server or connecting to the database.
    It checks no token, and it takes every request to come from the one task instance: the task instance
    id in a path is not checked.

    The caller fills ``variables``, ``connections``, ``task_state``, ``previous_success`` and the ``xcoms`` of
    the Dag run, runs the task with the client of ``build_client``, and then reads what the task stored from
    the same attributes. The values of ``xcoms`` are JSON, in the form that the server stores them.
    The ``dag_result`` flag of an XCom and the description of a Variable are not kept.
    An entry of ``task_state`` past its ``expires_at`` is still answered, as the server does until a cleanup
    deletes it. Variable prefixes match case-sensitively, regardless of database collation.
    Success reports keep the task's outlet events as sent. This API does not validate them or create
    asset events.

    ``missing_xcoms``, ``missing_variables`` and ``missing_connections`` name what a read did not find. A read
    with a default counts, and so does a read by an operator link or a listener. The read past the end that
    stops an iteration over a nonempty sequence does not. A slice or count records a miss only when the
    key has no values at any map index. Reads without a map index use -1 in ``missing_xcoms``.

    ``state_updates`` can be empty after the run: when the task process dies without a report, the supervisor
    only reports a failure that has no retry left.

    This API cannot resolve loop iterations or complete a loop gate. It refuses XCom lookups that include
    earlier runs even on a local hit. Only the server knows the producer's loop and the order of those runs.

    A request it does not support gets a 501, which can make the task fail in any way or be caught by it.
    Call ``raise_if_unhandled`` after the run to learn about it, and about each Dag run that the task counted
    and did not trigger: a count of 0 is only right for a run that does not exist yet.

    This API repeats the following decisions of the server. For each of them, the contract test runs a task
    against both:

    * At the start of a task that does not resume a deferral, it tells the task to clear its own XComs.
    * A report of success, failure or retry stores the label of the map index that it carries. A deferral
      carries a label too, and it is not stored.
    * A success stores its ``external_clear_target`` as an XCom of the task, and it clears ``task_state``
      when ``[state_store] clear_on_success`` is set.
    * A read of an XCom without a map index is redirected to the slice of the mapped instances when only
      they hold the key.
    * It rejects an XCom write or delete with a reserved key, a return value that a downstream task maps
      over and that has more items than ``[core] max_map_length``, and a write for a task instance that
      the Dag run does not have.
    * It rejects a Dag run trigger with reserved serialization keys in ``conf``, and one whose run id or
      logical date is taken.
    * It rejects an empty path parameter such as an empty XCom key, an XCom position that is not an
      integer, and the null that the client sends for a task state value of NaN.

    No contract scenario sends the rest of what this API repeats, so only the tests of the Task SDK cover
    it. It rejects a ``mapped_length`` for a key other than the return value, an empty label and a page of
    Variable keys outside its bounds. The Python task runner sends none of them, and the messages of the
    supervisor allow a task in another language to send them. It rejects a Dag run count without a Dag
    and a trigger whose ``conf`` is null, which the client does not send. A ``server_terminated`` report
    and a report without a label keep the stored label, and a slice with a step of 0 uses a step of 1.

    Any other request that the server rejects is accepted.

    :param run_context: What the server tells the task instance at its start. The task receives the
        fields that are set here, and ``task_reschedule_count`` and ``should_retry``, which the server
        always sends. This API sets ``xcom_keys_to_clear`` and ``multi_team`` itself. It infers
        ``expanded_ti_count`` from ``map_indexes`` unless supplied. Set it to the live count when the
        expansion has shrunk.
        Variables and Connections supplied here seed the lookup dictionaries. The task receives
        empty lists at startup, as it does on the server.
    :param task_id: The task to run.
    :param map_index: The instance of that task to run, or -1 for an unmapped task.
    :param map_indexes: The map indexes of the instances of each task in the Dag run: ``[-1]`` for a
        task that is not mapped, or None for a mapped task whose instances are not known.
    :param record_dag_run_triggers: Answer a Dag run trigger as if the run was created, and keep it in
        ``triggered_dag_runs``. If not set, a trigger is a request this API does not support.
    """

    def __init__(
        self,
        run_context: TIRunContext,
        *,
        task_id: str,
        map_index: int,
        map_indexes: Mapping[str, Sequence[int] | None],
        record_dag_run_triggers: bool = False,
    ) -> None:
        self.map_indexes = map_indexes
        if not self._has_task_instance(task_id, map_index):
            raise ValueError(f"map_indexes must include the map index {map_index} of the task {task_id!r}")
        own = map_indexes[task_id]
        expanded_ti_count = run_context.expanded_ti_count
        if expanded_ti_count is None and own is not None and -1 not in own:
            expanded_ti_count = len(own)
        self.variables: dict[str, str] = {v.key: v.value for v in run_context.variables or ()}
        self.connections: dict[str, ConnectionResponse] = {
            c.conn_id: c for c in run_context.connections or ()
        }
        run_context = run_context.model_copy(
            update={
                "task_reschedule_count": run_context.task_reschedule_count,
                "variables": [],
                "connections": [],
                "should_retry": run_context.should_retry,
                "expanded_ti_count": expanded_ti_count,
                "multi_team": conf.getboolean("core", "multi_team"),
            }
        )
        # The server sends only the fields that it sets, and it sets none to null.
        self.run_context = TIRunContext.model_construct(
            **{
                name: value
                for name, value in run_context
                if name in run_context.model_fields_set and value is not None
            }
        )
        self.task_id = task_id
        self.map_index = map_index
        self.xcoms: dict[_XComKey, Any] = {}
        self.task_state: dict[str, TaskStateStorePutBody] = {}
        self.previous_success = PrevSuccessfulDagRunResponse()
        # What the task asked to skip. A task id alone means every instance of that task.
        self.skipped_downstream: list[str | tuple[str, int]] = []
        self.rendered_fields: dict[str, Any] | None = None
        self.rendered_map_index: str | None = None
        # dag_id, run_id and request body of each Dag run the task triggered.
        self.triggered_dag_runs: list[tuple[str, str, TriggerDAGRunPayload]] = []
        self.state_updates: list[_TIStateUpdate] = []
        self.missing_xcoms: set[_XComKey] = set()
        self.missing_variables: set[str] = set()
        self.missing_connections: set[str] = set()
        self.unhandled: list[str] = []
        self._unconfirmed_dag_runs: set[tuple[str, str]] = set()
        self._lock = threading.Lock()
        self._refused_routes = REFUSED_ROUTES if record_dag_run_triggers else REFUSED_ROUTES | _TRIGGER_ROUTES
        self._routes = [
            (route, _compile_path(route.split(" ", 1)[1])) for route in [*self._refused_routes, *ROUTES]
        ]

    def build_client(self) -> Client:
        client = _NoRetryClient(base_url=None, dry_run=True, token="", transport=httpx2.MockTransport(self))
        # The dry-run URL scheme cannot resolve the relative redirect to an XCom slice.
        client.base_url = "http://in-memory.invalid./"
        return client

    def raise_if_unhandled(self) -> None:
        never_triggered = {
            f"The in-memory Execution API does not support a task that counts the run {run_id!r} of the Dag"
            f" {dag_id!r} without triggering it (request: GET /dag-runs/count)"
            for dag_id, run_id in self._unconfirmed_dag_runs
        }
        if messages := never_triggered.union(self.unhandled):
            raise NotImplementedError("\n".join(sorted(messages)))

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        """Answer one request at a time, because a task can send requests from several threads."""
        with self._lock:
            return self._answer(request)

    def _answer(self, request: httpx2.Request) -> httpx2.Response:
        route, path = self.match_route(request)
        if path is None:
            return self._answer_unsupported(route, None, ", a route it does not declare")
        if route in self._refused_routes:
            return self._answer_unsupported(route, self._refused_routes[route])
        for name, value in path.items():
            if not value:
                return self._answer_invalid(
                    "string_too_short",
                    ("path", name),
                    "String should have at least 1 character",
                    value,
                    ctx={"min_length": 1},
                )
        spec = ROUTES[route]
        for name in request.url.params:
            if name not in spec.query:
                return self._answer_unsupported(
                    route, spec.refused_query.get(name), f" with the query parameter {name}"
                )
        try:
            body = spec.body_adapter.validate_json(request.content or b"null")
        except ValidationError as e:
            return self._answer_unsupported(route, None, f" with a body that its type rejects: {e}")
        return getattr(self, spec.handler)(_Request(route, path, request.url.params, body))

    def match_route(self, request: httpx2.Request) -> tuple[str, dict[str, str] | None]:
        """Return the first route that matches the request, or its method and path if none does."""
        for route, pattern in self._routes:
            if route.startswith(f"{request.method} ") and (match := pattern.fullmatch(request.url.path)):
                return route, match.groupdict()
        return f"{request.method} {request.url.path}", None

    def _answer_unsupported(self, route: str, task_action: str | None, suffix: str = "") -> httpx2.Response:
        what = f"the request {route}{suffix}"
        if task_action is not None:
            what = f"a task that {task_action} (request: {route})"
        message = f"The in-memory Execution API does not support {what}"
        self.unhandled.append(message)
        return httpx2.Response(501, json={"detail": {"reason": "not_implemented", "message": message}})

    @staticmethod
    def _answer_invalid(
        error_type: str, loc: tuple[str, str], message: str, value: Any, **context: Any
    ) -> httpx2.Response:
        """Reject a request that the server's declared types reject, with the status code of the server."""
        error = {"type": error_type, "loc": loc, "msg": message, "input": value, **context}
        return httpx2.Response(422, json={"detail": [error]})

    def _start_task_instance(self, request: _Request) -> httpx2.Response:
        keys = []
        if not self.run_context.next_method:
            keys = [key[3] for key in self.xcoms if key == self._build_own_xcom_key(key[3])]
        context = self.run_context.model_copy(update={"xcom_keys_to_clear": keys})
        return httpx2.Response(200, content=context.model_dump_json(exclude_unset=True, by_alias=True))

    def _update_state(self, request: _Request) -> httpx2.Response:
        update: _TIStateUpdate = request.body
        if (
            isinstance(update, TISuccessStatePayload | TITerminalStatePayload)
            and update.loop_decision is not None
        ):
            return self._answer_unsupported(request.route, "reports the decision of a task loop")
        self.state_updates.append(update)
        if (
            isinstance(update, TITerminalStatePayload | TISuccessStatePayload | TIRetryStatePayload)
            and "rendered_map_index" in update.model_fields_set
            and update.state != TerminalStateNonSuccess.SERVER_TERMINATED
        ):
            self.rendered_map_index = update.rendered_map_index
        if isinstance(update, TISuccessStatePayload):
            if (target := update.external_clear_target) is not None:
                key = self._build_own_xcom_key(_EXTERNAL_CLEAR_TARGET_XCOM_KEY)
                # The server stores this value as JSON text, unlike a value that a task pushes.
                target = target.model_copy(update={"logical_date": target.logical_date.astimezone(UTC)})
                self.xcoms[key] = json.dumps(target.model_dump(mode="json"))
            if conf.getboolean("state_store", "clear_on_success"):
                self.task_state.clear()
        return httpx2.Response(204)

    def _accept_heartbeat(self, request: _Request) -> httpx2.Response:
        return httpx2.Response(204)

    def _set_rendered_fields(self, request: _Request) -> httpx2.Response:
        self.rendered_fields = request.body
        return httpx2.Response(201, json={"message": "ok"})

    def _set_rendered_map_index(self, request: _Request) -> httpx2.Response:
        if not request.body:
            return httpx2.Response(422, json={"detail": "rendered_map_index cannot be empty"})
        self.rendered_map_index = request.body
        return httpx2.Response(204)

    def _skip_downstream(self, request: _Request) -> httpx2.Response:
        self.skipped_downstream.extend(request.body.tasks)
        return httpx2.Response(204)

    def _validate_assets(self, request: _Request) -> httpx2.Response:
        return httpx2.Response(200, json={"inactive_assets": []})

    def _get_previous_success(self, request: _Request) -> httpx2.Response:
        return httpx2.Response(200, content=self.previous_success.model_dump_json())

    def _count_own_task_instances(self, request: _Request) -> httpx2.Response:
        """Answer the count that the task runner needs to read from a task in the same mapped task group."""
        dag_run = self.run_context.dag_run
        own = {"dag_id": dag_run.dag_id, "run_ids": dag_run.run_id, "task_ids": self.task_id}
        map_indexes = self.map_indexes[self.task_id]
        if sorted(request.query.multi_items()) != sorted(own.items()) or (
            map_indexes is not None and -1 in map_indexes
        ):
            return self._answer_unsupported(request.route, _COUNTS_OTHER_TASK_INSTANCES)
        if map_indexes is None:
            return self._answer_unsupported(request.route, _COUNTS_UNKNOWN_EXPANSION)
        return httpx2.Response(200, json=len(map_indexes))

    def _get_xcom_values(self, request: _Request) -> list[Any]:
        """
        Return the XComs of every map index of the task the request names, in map index order.

        Record a miss when no map index has the key.
        """
        wanted = self._get_xcom_key(request)
        values = [value for key, value in sorted(self.xcoms.items()) if key[:4] == wanted[:4]]
        if not values:
            self.missing_xcoms.add(wanted)
        return values

    def _has_task_instance(self, task_id: str, map_index: int) -> bool:
        map_indexes = self.map_indexes.get(task_id, ())
        return map_index >= 0 if map_indexes is None else map_index in map_indexes

    def _build_own_xcom_key(self, key: str) -> _XComKey:
        dag_run = self.run_context.dag_run
        return dag_run.dag_id, dag_run.run_id, self.task_id, key, self.map_index

    def _get_xcom_key(self, request: _Request) -> _XComKey:
        map_index = request.get_int("map_index")
        return (
            request.path["dag_id"],
            request.path["run_id"],
            request.path["task_id"],
            request.path["key"],
            -1 if map_index is None else map_index,
        )

    def _refuse_another_run(
        self, request: _Request, task_action: str = _READS_ANOTHER_RUN
    ) -> httpx2.Response | None:
        """Refuse a request for the XComs of another run, which this API does not hold."""
        dag_run = self.run_context.dag_run
        if (request.path["dag_id"], request.path["run_id"]) != (dag_run.dag_id, dag_run.run_id):
            return self._answer_unsupported(request.route, task_action)
        return None

    def _refuse_xcom_write(self, request: _Request) -> httpx2.Response | None:
        """Refuse a write or a delete that the server rejects, or that names another run."""
        key, mapped_length = request.path["key"], request.get_int("mapped_length")
        detail: str | dict[str, str]
        if (reserved := get_reserved_xcom_key_error(key)) is not None:
            detail = reserved
        elif mapped_length is not None and key != BaseXCom.XCOM_RETURN_KEY:
            detail = {
                "reason": "invalid_mapped_length_key",
                "message": f"mapped_length is only valid for the {BaseXCom.XCOM_RETURN_KEY!r} key.",
            }
        elif mapped_length is not None and mapped_length > conf.getint(
            "core", "max_map_length", fallback=1024
        ):
            detail = {
                "reason": "unmappable_return_value_length",
                "message": "pushed value is too large to map as a downstream's dependency",
            }
        else:
            return self._refuse_another_run(request, "writes or deletes an XCom of another Dag run")
        return httpx2.Response(400, json={"detail": detail})

    def _get_xcom_slice(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        selected = slice(request.get_int("start"), request.get_int("stop"), request.get_int("step") or 1)
        return httpx2.Response(200, json=self._get_xcom_values(request)[selected])

    def _get_xcom_item(self, request: _Request) -> httpx2.Response:
        # A key that ends in "/item/<text>" reaches this route on the server too, which rejects the offset.
        if not re.fullmatch(r"-?\d+", request.path["offset"]):
            return self._answer_invalid(
                "int_parsing",
                ("path", "offset"),
                "Input should be a valid integer, unable to parse string as an integer",
                request.path["offset"],
            )
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        values = self._get_xcom_values(request)
        offset = int(request.path["offset"])
        if -len(values) <= offset < len(values):
            # httpx2 treats json=None as an empty body, but a stored None must read back as JSON null.
            return httpx2.Response(200, content=XComSequenceIndexResponse(values[offset]).model_dump_json())
        return httpx2.Response(404, json=_NOT_FOUND)

    def _get_xcom(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        key = self._get_xcom_key(request)
        if key in self.xcoms:
            return httpx2.Response(200, json={"key": request.path["key"], "value": self.xcoms[key]})
        if "map_index" in request.query:
            self.missing_xcoms.add(key)
        elif self._get_xcom_values(request):
            segment = quote(request.path["key"], safe="")
            segment = {".": "%2E", "..": "%2E%2E"}.get(segment, segment)
            return httpx2.Response(307, headers={"location": f"{segment}/slice"})
        return httpx2.Response(404, json=_NOT_FOUND)

    def _count_xcoms(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        count = len(self._get_xcom_values(request))
        return httpx2.Response(200, headers={"Content-Range": f"map_indexes {count}"})

    def _set_xcom(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_xcom_write(request)) is not None:
            return refused
        _, run_id, task_id, _, map_index = key = self._get_xcom_key(request)
        if not self._has_task_instance(task_id, map_index):
            message = f"Task Instance {task_id!r} not found in {run_id!r}"
            return httpx2.Response(404, json={"detail": {"reason": "not_found", "message": message}})
        self.xcoms[key] = request.body
        return httpx2.Response(201, json={"message": "ok"})

    def _delete_xcom(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_xcom_write(request)) is not None:
            return refused
        self.xcoms.pop(self._get_xcom_key(request), None)
        return httpx2.Response(200, json={"message": "ok"})

    def _get_connection(self, request: _Request) -> httpx2.Response:
        if conn := self.connections.get(request.path["connection_id"]):
            return httpx2.Response(200, content=conn.model_dump_json(by_alias=True))
        self.missing_connections.add(request.path["connection_id"])
        return httpx2.Response(404, json=_NOT_FOUND)

    def _list_variable_keys(self, request: _Request) -> httpx2.Response:
        try:
            page = _VariableKeyPage.model_validate(dict(request.query))
        except ValidationError as e:
            errors = [{**err, "loc": ["query", *err["loc"]]} for err in e.errors(include_url=False)]
            return httpx2.Response(422, json={"detail": errors})
        keys = sorted(key for key in self.variables if key.startswith(request.query.get("prefix", "")))
        return httpx2.Response(
            200, json={"keys": keys[page.offset : page.offset + page.limit], "total_entries": len(keys)}
        )

    def _get_variable(self, request: _Request) -> httpx2.Response:
        key = request.path["variable_key"]
        if key in self.variables:
            return httpx2.Response(200, json={"key": key, "value": self.variables[key]})
        self.missing_variables.add(key)
        return httpx2.Response(404, json=_NOT_FOUND)

    def _set_variable(self, request: _Request) -> httpx2.Response:
        self.variables[request.path["variable_key"]] = request.body.val
        return httpx2.Response(201, json={"message": "ok"})

    def _delete_variable(self, request: _Request) -> httpx2.Response:
        self.variables.pop(request.path["variable_key"], None)
        return httpx2.Response(204)

    def _get_task_state(self, request: _Request) -> httpx2.Response:
        if entry := self.task_state.get(request.path["key"]):
            return httpx2.Response(200, json={"value": entry.value})
        return httpx2.Response(404, json=_NOT_FOUND)

    def _set_task_state(self, request: _Request) -> httpx2.Response:
        # The client sends NaN and the infinities as null.
        if request.body.value is None:
            return self._answer_invalid(
                "value_error", ("body", "value"), "Value error, value cannot be null", None, ctx={"error": {}}
            )
        self.task_state[request.path["key"]] = request.body
        return httpx2.Response(204)

    def _delete_task_state(self, request: _Request) -> httpx2.Response:
        self.task_state.pop(request.path["key"], None)
        return httpx2.Response(204)

    def _clear_task_state(self, request: _Request) -> httpx2.Response:
        self.task_state.clear()
        return httpx2.Response(204)

    def _get_dag_runs(self) -> set[tuple[str, str]]:
        dag_run = self.run_context.dag_run
        return {(dag_run.dag_id, dag_run.run_id), *(run[:2] for run in self.triggered_dag_runs)}

    def _count_dag_runs(self, request: _Request) -> httpx2.Response:
        if "dag_id" not in request.query:
            return self._answer_invalid("missing", ("query", "dag_id"), "Field required", None)
        wanted = {(request.query["dag_id"], run_id) for run_id in request.query.get_list("run_ids")}
        if not wanted:
            return self._answer_unsupported(request.route, _COUNTS_DAG_RUNS)
        known = self._get_dag_runs()
        self._unconfirmed_dag_runs.update(wanted - known)
        return httpx2.Response(200, json=len(wanted & known))

    def _trigger_dag_run(self, request: _Request) -> httpx2.Response:
        dag_id, run_id = request.path["dag_id"], request.path["run_id"]
        # A trigger confirms the purpose of a preceding count even when the server rejects it.
        self._unconfirmed_dag_runs.discard((dag_id, run_id))
        if "conf" in request.body.model_fields_set and request.body.conf is None:
            return self._answer_invalid(
                "dict_type", ("body", "conf"), "Input should be a valid dictionary", None
            )
        if error := _get_dag_run_conf_error(request.body.conf):
            return self._answer_invalid(
                "value_error", ("body", "conf"), error, request.body.conf, ctx={"error": {}}
            )
        current = self.run_context.dag_run
        logical_date = request.body.logical_date
        # In the hour that a clock change repeats, a date in a named time zone equals no date of another zone.
        taken_dates = {
            date.astimezone(UTC)
            for taken_dag_id, date in [
                (current.dag_id, current.logical_date),
                *(
                    (triggered_dag_id, body.logical_date)
                    for triggered_dag_id, _, body in self.triggered_dag_runs
                ),
            ]
            if taken_dag_id == dag_id and date is not None
        }
        date_taken = logical_date is not None and logical_date.astimezone(UTC) in taken_dates
        if (dag_id, run_id) in self._get_dag_runs() or date_taken:
            conflict = f"logical_date '{logical_date}'" if date_taken else f"run_id '{run_id}'"
            message = f"A run already exists for Dag '{dag_id}' with {conflict}"
            return httpx2.Response(409, json={"detail": {"reason": "already_exists", "message": message}})
        self.triggered_dag_runs.append((dag_id, run_id, request.body))
        return httpx2.Response(204)
