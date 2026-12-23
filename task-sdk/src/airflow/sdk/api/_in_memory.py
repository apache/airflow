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

Its rules repeat those of the airflow-core server. The contract test in airflow-core runs the same tasks
against both and compares the results.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from functools import cached_property
from typing import Any
from urllib.parse import quote

import attrs
import httpx2
from pydantic import JsonValue, TypeAdapter, ValidationError

from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import (
    ConnectionResponse,
    PrevSuccessfulDagRunResponse,
    TaskStateStorePutBody,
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

_READS_PREVIOUS_ITERATION = "reads the result of the previous iteration of a task loop"
_READS_LOOP_REGION = "reads an XCom of a given iteration of a task loop"
_READS_ANOTHER_RUN = "reads an XCom of another Dag run"
_COUNTS_OTHER_TASK_INSTANCES = "counts task instances other than those of its own mapped task in this Dag run"
_COUNTS_DAG_RUNS = "counts runs of a Dag, as TriggerDagRunOperator does before it triggers one"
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
    # Every asset counts as active: only the database knows which ones are not.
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
            "include_prior_dates": _READS_ANOTHER_RUN,
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec(
        "_get_xcom",
        query=("map_index", "include_prior_dates"),
        refused_query={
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
    # Every Dag counts as one that accepts the run, the run id is not checked, and no Dag run exists except
    # the one of the task and those it triggered: only the server knows better.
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


class _NoRetryClient(Client):
    def request(self, *args: Any, **kwargs: Any) -> httpx2.Response:
        kwargs["retry"] = False
        return super().request(*args, **kwargs)


class InMemoryExecutionAPI:
    """
    Answer the Execution API requests of one task instance from dictionaries.

    ``InProcessExecutionAPI`` of airflow-core runs the real routes, so it needs airflow-core and a metadata
    database. This class needs neither and repeats the rules of the server, which is why the contract test
    exists.

    The caller fills ``variables``, ``connections``, ``task_state``, ``previous_success`` and the ``xcoms`` of
    the Dag run, runs the task with the client of ``build_client``, and then reads what the task stored from
    the same attributes. The ``dag_result`` flag of an XCom and the description of a Variable are not kept.
    An entry of ``task_state`` past its ``expires_at`` is still answered, as the server does until a cleanup
    deletes it.

    ``missing_xcoms``, ``missing_variables`` and ``missing_connections`` name what a read did not find. A read
    with a default counts, and so does a read by an operator link or a listener. The read past the end that
    stops an iteration over the XComs of a mapped task does not. An XCom that was read without a map index is
    named with the map index -1.

    ``state_updates`` can be empty after the run: when the task process dies without a report, the supervisor
    only reports a failure that has no retry left.

    A request it does not support gets a 501, which can make the task fail in any way or be caught by it.
    Call ``raise_if_unhandled`` after the run to learn about it, and about each Dag run that the task counted
    and did not trigger: a count of 0 is only right for a run that does not exist yet.

    :param run_context: What the server tells the task instance at its start. This API sets
        ``xcom_keys_to_clear``, ``expanded_ti_count`` and ``multi_team`` itself.
    :param task_coordinates: The task id and map index of the task instance.
    :param task_instances: The map indexes of the instances of each task in the Dag run: ``[-1]`` for a
        task that is not mapped, or None for a mapped task whose instances are not known.
    :param record_dag_run_triggers: Answer a Dag run trigger as if the run was created, and keep it in
        ``triggered_dag_runs``. If not set, a trigger is a request this API does not support.
    """

    def __init__(
        self,
        run_context: TIRunContext,
        *,
        task_coordinates: tuple[str, int],
        task_instances: Mapping[str, Sequence[int] | None],
        record_dag_run_triggers: bool = False,
    ) -> None:
        own = task_instances[task_coordinates[0]]
        run_context = run_context.model_copy(
            update={
                "expanded_ti_count": None if own is None or -1 in own else len(own),
                "multi_team": conf.getboolean("core", "multi_team"),
            }
        )
        # The server always sends these two lists, and leaves out every field that has no value.
        fields: dict[str, Any] = {"variables": [], "connections": []}
        fields.update((name, value) for name, value in run_context if value is not None)
        self.run_context = TIRunContext.model_construct(**fields)
        self.task_instances = task_instances
        self.task_coordinates = task_coordinates
        self.xcoms: dict[_XComKey, Any] = {}
        self.variables: dict[str, str] = {}
        self.connections: dict[str, ConnectionResponse] = {}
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
        self._counted_dag_runs: set[tuple[str, str]] = set()
        self._refused_routes = REFUSED_ROUTES if record_dag_run_triggers else REFUSED_ROUTES | _TRIGGER_ROUTES
        self._routes = [
            (route, _compile_path(route.split(" ", 1)[1])) for route in [*self._refused_routes, *ROUTES]
        ]

    def build_client(self) -> Client:
        client = _NoRetryClient(base_url=None, dry_run=True, token="", transport=httpx2.MockTransport(self))
        client.base_url = "http://in-memory.invalid./"
        return client

    def raise_if_unhandled(self) -> None:
        never_triggered = {
            f"The in-memory Execution API does not support a task that counts the run {run_id!r} of the Dag"
            f" {dag_id!r} without triggering it (request: GET /dag-runs/count)"
            for dag_id, run_id in self._counted_dag_runs - self._get_dag_runs()
        }
        if messages := never_triggered.union(self.unhandled):
            raise NotImplementedError("\n".join(sorted(messages)))

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        route, path = self._match_route(request)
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

    def _match_route(self, request: httpx2.Request) -> tuple[str, dict[str, str] | None]:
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
        """Answer as the server does for a request that its declared types reject."""
        error = {"type": error_type, "loc": loc, "msg": message, "input": value, **context}
        return httpx2.Response(422, json={"detail": [error]})

    def _start_task_instance(self, request: _Request) -> httpx2.Response:
        keys = []
        if not self.run_context.next_method:
            keys = [key[3] for key in self.xcoms if key == self._build_own_xcom_key(key[3])]
        context = self.run_context.model_copy(update={"xcom_keys_to_clear": keys})
        return httpx2.Response(200, content=context.model_dump_json(exclude_unset=True))

    def _update_state(self, request: _Request) -> httpx2.Response:
        update: _TIStateUpdate = request.body
        self.state_updates.append(update)
        # A deferral carries a label too, which the server does not store.
        if isinstance(update, TITerminalStatePayload | TISuccessStatePayload | TIRetryStatePayload):
            self.rendered_map_index = update.rendered_map_index
        if isinstance(update, TISuccessStatePayload):
            if update.external_clear_target is not None:
                key = self._build_own_xcom_key(_EXTERNAL_CLEAR_TARGET_XCOM_KEY)
                # The server stores this value as JSON text, unlike a value that a task pushes.
                self.xcoms[key] = json.dumps(update.external_clear_target.model_dump(mode="json"))
            if conf.getboolean("state_store", "clear_on_success"):
                self.task_state.clear()
        return httpx2.Response(204)

    def _accept_heartbeat(self, request: _Request) -> httpx2.Response:
        return httpx2.Response(204)

    def _set_rendered_fields(self, request: _Request) -> httpx2.Response:
        self.rendered_fields = request.body
        return httpx2.Response(201, json={"message": "ok"})

    def _set_rendered_map_index(self, request: _Request) -> httpx2.Response:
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
        task_id, _ = self.task_coordinates
        dag_run = self.run_context.dag_run
        own = {"dag_id": dag_run.dag_id, "run_ids": dag_run.run_id, "task_ids": task_id}
        map_indexes = self.task_instances[task_id]
        if sorted(request.query.multi_items()) != sorted(own.items()) or (
            map_indexes is not None and -1 in map_indexes
        ):
            return self._answer_unsupported(request.route, _COUNTS_OTHER_TASK_INSTANCES)
        if map_indexes is None:
            return self._answer_unsupported(request.route, _COUNTS_UNKNOWN_EXPANSION)
        return httpx2.Response(200, json=len(map_indexes))

    def _get_xcom_values(self, request: _Request) -> list[Any]:
        """Return the XComs of every map index of the task the request names, in map index order."""
        wanted = self._get_xcom_key(request)[:4]
        return [value for key, value in sorted(self.xcoms.items()) if key[:4] == wanted]

    def _build_own_xcom_key(self, key: str) -> _XComKey:
        dag_run, (task_id, map_index) = self.run_context.dag_run, self.task_coordinates
        return dag_run.dag_id, dag_run.run_id, task_id, key, map_index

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
        if key.startswith("_airflow_loop_"):
            detail = "Reserved loop XCom key"
        elif key == _EXTERNAL_CLEAR_TARGET_XCOM_KEY:
            detail = "Reserved XCom key"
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
        selected = slice(request.get_int("start"), request.get_int("stop"), request.get_int("step"))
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
            return httpx2.Response(200, json=values[offset])
        if not values:
            self.missing_xcoms.add(self._get_xcom_key(request))
        return httpx2.Response(404, json=_NOT_FOUND)

    def _get_xcom(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        key = self._get_xcom_key(request)
        if key in self.xcoms:
            return httpx2.Response(200, json={"key": request.path["key"], "value": self.xcoms[key]})
        # The server then answers with the value of the latest earlier run that has one.
        if request.query.get("include_prior_dates") == "true":
            return self._answer_unsupported(request.route, _READS_ANOTHER_RUN)
        if "map_index" not in request.query and self._get_xcom_values(request):
            # The server redirects a read of every instance of a mapped task to its slice.
            segment = quote(request.path["key"], safe="")
            segment = {".": "%2E", "..": "%2E%2E"}.get(segment, segment)
            return httpx2.Response(307, headers={"location": f"{segment}/slice"})
        self.missing_xcoms.add(key)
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
        map_indexes = self.task_instances.get(task_id, ())
        if not (map_index >= 0 if map_indexes is None else map_index in map_indexes):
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
        keys = sorted(key for key in self.variables if key.startswith(request.query.get("prefix", "")))
        offset, limit = int(request.query.get("offset", 0)), int(request.query.get("limit", 1000))
        return httpx2.Response(200, json={"keys": keys[offset : offset + limit], "total_entries": len(keys)})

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
        wanted = {(request.query["dag_id"], run_id) for run_id in request.query.get_list("run_ids")}
        if not wanted:
            return self._answer_unsupported(request.route, _COUNTS_DAG_RUNS)
        self._counted_dag_runs |= wanted
        return httpx2.Response(200, json=len(wanted & self._get_dag_runs()))

    def _trigger_dag_run(self, request: _Request) -> httpx2.Response:
        dag_id, run_id = request.path["dag_id"], request.path["run_id"]
        if (dag_id, run_id) in self._get_dag_runs():
            message = f"A run already exists for Dag '{dag_id}' with run_id '{run_id}'"
            return httpx2.Response(409, json={"detail": {"reason": "already_exists", "message": message}})
        self.triggered_dag_runs.append((dag_id, run_id, request.body))
        return httpx2.Response(204)
