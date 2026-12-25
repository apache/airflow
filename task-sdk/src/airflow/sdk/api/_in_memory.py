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
An Execution API for running one task instance from supplied inputs, without a server or a database.

A request gets one of these answers:

* A read returns what the caller supplied or what the task stored. If there is no such value, the answer
  is "not found", and a read of an XCom, a Variable or a Connection is recorded as a miss.
* A write is stored. The task can read it back, and so can the caller after the run. A heartbeat is
  accepted and not kept.
* A request whose answer only the server knows, such as one about another Dag run, is refused and recorded.

One answer is assumed, because only the server knows better: every asset counts as active.

``InMemoryExecutionAPI`` lists the decisions of the server that this API repeats. The contract test in
airflow-core compares them with the server.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping, MutableMapping, Sequence
from functools import cached_property
from typing import Any, Literal
from urllib.parse import quote

import attrs
import httpx2
from pydantic import JsonValue, TypeAdapter, ValidationError

from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import (
    ConnectionResponse,
    DagRunStateResponse,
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
    VariablePostBody,
    XComSequenceIndexResponse,
)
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

_INTEGER_QUERY_PARAMETERS = frozenset(
    {"map_index", "mapped_length", "start", "stop", "step", "limit", "offset"}
)

RefusalReason = Literal[
    "route",
    "query_parameter",
    "body",
    "other_dag_run",
    "other_task_instances",
    "unknown_expansion",
    "loop_decision",
    "awaiting_input",
]


@attrs.frozen
class Refusal:
    """
    A request that this API refused, for the caller to report in its own words.

    :param method: The method of the request.
    :param path: The path of the request.
    :param route: The declared route that the request matches, or None if it matches none.
    :param reason: What this API does not answer: the ``route``, a ``query_parameter`` of it, a ``body``
        that is not of its type, a request about an ``other_dag_run``, a count of
        ``other_task_instances`` than those of the task's own mapped task, a request that needs the
        instances of a mapped task of ``unknown_expansion``, the ``loop_decision`` of a task loop, or the
        report of a task that is ``awaiting_input``.
    :param query_param: The query parameter that is not answered.
    """

    method: str
    path: str
    route: str | None
    reason: RefusalReason
    query_param: str | None = None


@attrs.frozen
class _RouteSpec:
    """
    How a route is answered.

    :param handler: The method of ``InMemoryExecutionAPI`` that answers it.
    :param query: The query parameters it answers. A request with another one is refused.
    :param body: The type of the request body.
    """

    handler: str
    query: tuple[str, ...] = ()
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
        "_count_own_task_instances", query=("dag_id", "run_ids", "task_ids")
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/item/{offset}": _RouteSpec("_get_xcom_item"),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/slice": _RouteSpec(
        "_get_xcom_slice", query=("start", "stop", "step")
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec("_get_xcom", query=("map_index",)),
    "HEAD /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": _RouteSpec("_count_xcoms"),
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
    "GET /dag-runs/{dag_id}/{run_id}": _RouteSpec("_get_dag_run"),
    "GET /dag-runs/{dag_id}/{run_id}/state": _RouteSpec("_get_dag_run_state"),
}

# Routes a task may call that this API refuses.
REFUSED_ROUTES: tuple[str, ...] = (
    "PATCH /task-instances/{task_instance_id}/dag-run-note",
    "GET /task-instances/breadcrumbs",
    "GET /task-instances/states",
    "GET /task-instances/previous/{dag_id}/{task_id}",
    "GET /task-reschedules/{task_instance_id}/start_date",
    "GET /store/asset/by-name/value",
    "PUT /store/asset/by-name/value",
    "DELETE /store/asset/by-name/value",
    "DELETE /store/asset/by-name/clear",
    "GET /store/asset/by-uri/value",
    "PUT /store/asset/by-uri/value",
    "DELETE /store/asset/by-uri/value",
    "DELETE /store/asset/by-uri/clear",
    "GET /asset-events/by-asset",
    "GET /asset-events/by-asset-alias",
    "GET /assets/by-alias",
    "GET /assets/by-name",
    "GET /assets/by-uri",
    "GET /dag-runs/count",
    "GET /dag-runs/previous",
    "POST /dag-runs/{dag_id}/{run_id}",
    "POST /dag-runs/{dag_id}/{run_id}/clear",
    "GET /dags/{dag_id}",
    "GET /hitlDetails/{task_instance_id}",
    "PATCH /hitlDetails/{task_instance_id}",
    "POST /hitlDetails/{task_instance_id}",
)


def get_reserved_xcom_key_error(key: str) -> str | None:
    """
    Return why the server rejects a write to a reserved XCom key, or None if the caller may write it.

    ``InMemoryExecutionAPI.xcoms`` takes any key. A caller that wants the server's rule for the XComs it
    supplies checks their keys with this function.
    """
    if key.startswith(_LOOP_XCOM_PREFIX):
        return "Reserved loop XCom key"
    if key == _EXTERNAL_CLEAR_TARGET_XCOM_KEY:
        return "Reserved XCom key"
    return None


def _parse_integer(text: str) -> int | None:
    """
    Return the integer that the text spells, or None if ``int`` does not convert it.

    ``int`` also refuses more digits than the limit of the interpreter.
    """
    try:
        return int(text)
    except ValueError:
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


# A refused route is matched first, so that declaring one keeps an answered route from taking its requests.
_ROUTE_PATTERNS = [(route, _compile_path(route.split(" ", 1)[1])) for route in (*REFUSED_ROUTES, *ROUTES)]


@attrs.frozen
class _Request:
    """A request for a route this API answers, with its path parameters and its body in the declared type."""

    http: httpx2.Request
    route: str
    path: Mapping[str, str]
    body: Any

    @property
    def query(self) -> httpx2.QueryParams:
        return self.http.url.params

    def get_int(self, name: str) -> int | None:
        value = self.query.get(name)
        return None if value is None else int(value)


class _NoRetryClient(Client):
    """Send each request once. The client retries a 501, which is how this API refuses a request."""

    def request(self, *args: Any, **kwargs: Any) -> httpx2.Response:
        kwargs["retry"] = False
        return super().request(*args, **kwargs)


class InMemoryExecutionAPI:
    """
    Answer the Execution API requests of one task instance from what the caller supplies.

    ``InProcessExecutionAPI`` in airflow-core runs the server routes against a metadata database.
    This class handles requests in the SDK without starting the server or connecting to the database.
    It checks no token, and it takes every request to come from the one task instance: the task instance
    id in a path is not checked.

    The caller fills ``variables``, ``connections``, ``task_state``, ``previous_success`` and the ``xcoms`` of
    the Dag run, runs the task with the client of ``build_client``, and then reads what the task stored from
    the same attributes. The values of ``xcoms`` are JSON, in the form that the server stores them, and
    ``dag_result_xcoms`` names those that the task stored as the result of the Dag. An entry of ``xcoms``
    for another Dag run is never read. The description of a Variable and the ``mapped_length`` of an XCom
    write are not kept. Until the caller sets ``previous_success``, a read of the previous successful Dag
    run is refused.
    An entry of ``task_state`` past its ``expires_at`` is still answered, as the server does until a cleanup
    deletes it. Variable prefixes match case-sensitively, regardless of database collation.
    A success report is kept as sent in ``state_updates``. This API does not validate its outlet events or
    create asset events, and it does not store its ``external_clear_target`` as an XCom, which the server
    does.

    ``missing_xcoms``, ``missing_variables`` and ``missing_connections`` name what a read did not find. A read
    with a default counts, and so does a read by an operator link or a listener. The read past the end that
    stops an iteration over a nonempty sequence does not. A slice or count records a miss only when the
    key has no values at any map index. Reads without a map index use -1 in ``missing_xcoms``.

    ``state_updates`` can be empty after the run: when the task process dies without a report, the supervisor
    only reports a failure that has no retry left. A report that this API refuses is not kept either. The
    task process can still exit with 0, and ``refusals`` holds the report once for each time the supervisor
    sent it.

    This API cannot resolve loop iterations or complete a loop gate. It refuses XCom lookups that include
    earlier runs even on a local hit. Only the server knows the producer's loop and the order of those runs.
    It also refuses the report of a task that parks itself to wait for human input, which only the server
    receives.

    A request it does not answer gets a 501, which can make the task fail in any way or be caught by it.
    ``refusals`` holds each such request after the run, for the caller to report.

    This API repeats the following decisions of the server. For each of them, the contract test runs a task
    against both:

    * At the start of a task that does not resume a deferral, it tells the task to clear its own XComs.
    * A report of success, failure or retry stores the label of the map index that it carries. A deferral
      carries a label too, and it is not stored.
    * A success clears ``task_state`` when ``[state_store] clear_on_success`` is set.
    * A read of an XCom without a map index is redirected to the slice of the mapped instances when only
      they hold the key.
    * It rejects an XCom write or delete with a reserved key, a return value that a downstream task maps
      over and that has more items than ``[core] max_map_length``, and a write for a task instance that
      the Dag run does not have.
    * It rejects an empty path parameter such as an empty XCom key, an XCom position that is not an
      integer, and the null that the client sends for a task state value of NaN.

    The contract scenarios do not cover the rest of what this API repeats. Only the tests of the Task SDK
    do: a report without a label keeps the stored label, a slice with a step of 0 uses a step of 1, a
    query parameter such as ``map_index`` that is not an integer is rejected, an XCom is in
    ``dag_result_xcoms`` only if the last write of it said so, and the keys of Variables are paged by
    ``limit`` and ``offset``.

    Any other request that the server rejects is accepted.

    :param run_context: What the server tells the task instance at its start. The start response holds
        the fields that are set here, and ``task_reschedule_count`` and ``should_retry``, which the
        server always sends. A field that is None counts as not supplied.
        This API sets ``xcom_keys_to_clear`` itself. It takes ``multi_team`` from
        ``[core] multi_team`` and infers ``expanded_ti_count`` from ``map_indexes`` unless they are
        supplied. Set ``expanded_ti_count`` to the live count when the expansion has shrunk.
        For a stub task, which a language SDK runs, the start response holds ``arg_bindings``,
        ``params``, ``execution_timeout``, ``needs_mapped_length`` and ``returns_dag_result`` only if
        they are set here. The server reads them from the serialized Dag.
        Variables and Connections supplied here seed the lookup dictionaries. The start response holds
        empty lists for them, as it does on the server.
    :param task_id: The task to run.
    :param map_index: The instance of that task to run, or -1 for an unmapped task.
    :param map_indexes: The map indexes of the instances of each task in the Dag run: ``[-1]`` for a
        task that is not mapped, or None for a mapped task whose instances are not known. Of such a task,
        this API stores an XCom only for the instance that runs, and it refuses a write for another one.
    """

    def __init__(
        self,
        run_context: TIRunContext,
        *,
        task_id: str,
        map_index: int,
        map_indexes: Mapping[str, Sequence[int] | None],
    ) -> None:
        own = map_indexes.get(task_id, ())
        if not (map_index >= 0 if own is None else map_index in own):
            raise ValueError(f"map_indexes must include the map index {map_index} of the task {task_id!r}")
        expanded_ti_count = run_context.expanded_ti_count
        if expanded_ti_count is None and own is not None and -1 not in own:
            expanded_ti_count = len(own)
        # The field defaults to False, which is not a value that the caller supplied.
        multi_team = run_context.multi_team if "multi_team" in run_context.model_fields_set else None
        if multi_team is None:
            multi_team = conf.getboolean("core", "multi_team")
        self.variables: MutableMapping[str, str] = {v.key: v.value for v in run_context.variables or ()}
        self.connections: MutableMapping[str, ConnectionResponse] = {
            c.conn_id: c for c in run_context.connections or ()
        }
        # A field named here counts as set, so the start response holds it also when the caller left it out.
        run_context = run_context.model_copy(
            update={
                "task_reschedule_count": run_context.task_reschedule_count or 0,
                "variables": [],
                "connections": [],
                "should_retry": bool(run_context.should_retry),
                "expanded_ti_count": expanded_ti_count,
                "multi_team": multi_team,
            }
        )
        # The server sends only the fields that it sets. A null reads the same as a field that is left out.
        self.run_context = TIRunContext.model_construct(
            **{
                name: value
                for name, value in run_context
                if name in run_context.model_fields_set and value is not None
            }
        )
        self.task_id = task_id
        self.map_index = map_index
        self.map_indexes = map_indexes
        self.xcoms: dict[_XComKey, Any] = {}
        self.dag_result_xcoms: set[_XComKey] = set()
        self.task_state: MutableMapping[str, TaskStateStorePutBody] = {}
        self.previous_success: PrevSuccessfulDagRunResponse | None = None
        # What the task asked to skip. A task id alone means every instance of that task.
        self.skipped_downstream: list[str | tuple[str, int]] = []
        self.rendered_fields: dict[str, Any] | None = None
        self.rendered_map_index: str | None = None
        self.state_updates: list[_TIStateUpdate] = []
        self.missing_xcoms: set[_XComKey] = set()
        self.missing_variables: set[str] = set()
        self.missing_connections: set[str] = set()
        self.refusals: list[Refusal] = []
        self._lock = threading.Lock()

    def build_client(self) -> Client:
        client = _NoRetryClient(base_url=None, dry_run=True, token="", transport=httpx2.MockTransport(self))
        # The dry-run URL scheme cannot resolve the relative redirect to an XCom slice.
        client.base_url = "http://in-memory.invalid./"
        return client

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        """Answer one request at a time, because a task can send requests from several threads."""
        with self._lock:
            return self._answer(request)

    def _answer(self, request: httpx2.Request) -> httpx2.Response:
        route, path = self.match_route(request)
        if route is None or route in REFUSED_ROUTES:
            return self._refuse(request, route, "route")
        if not all(path.values()):
            return self._reject("A path parameter is empty")
        spec = ROUTES[route]
        for name, value in request.url.params.multi_items():
            if name not in spec.query:
                return self._refuse(request, route, "query_parameter", name)
            if name in _INTEGER_QUERY_PARAMETERS and _parse_integer(value) is None:
                return self._reject(f"The query parameter {name} is not an integer")
        try:
            body = spec.body_adapter.validate_json(request.content or b"null")
        except ValidationError:
            return self._refuse(request, route, "body")
        return getattr(self, spec.handler)(_Request(request, route, path, body))

    @staticmethod
    def match_route(request: httpx2.Request) -> tuple[str | None, dict[str, str]]:
        """Return the first declared route that matches the request, with its path parameters."""
        for route, pattern in _ROUTE_PATTERNS:
            if route.startswith(f"{request.method} ") and (match := pattern.fullmatch(request.url.path)):
                return route, match.groupdict()
        return None, {}

    def _refuse(
        self,
        request: httpx2.Request,
        route: str | None,
        reason: RefusalReason,
        query_param: str | None = None,
    ) -> httpx2.Response:
        self.refusals.append(Refusal(request.method, request.url.path, route, reason, query_param))
        what = route or f"{request.method} {request.url.path}"
        why = reason if query_param is None else f"{reason} {query_param}"
        message = f"The in-memory Execution API refused {what} (reason: {why})"
        return httpx2.Response(501, json={"detail": {"reason": "not_implemented", "message": message}})

    @staticmethod
    def _reject(message: str) -> httpx2.Response:
        """Reject a request that the server rejects as invalid, with the status code of the server."""
        return httpx2.Response(422, json={"detail": message})

    def _start_task_instance(self, request: _Request) -> httpx2.Response:
        keys = []
        if not self.run_context.next_method:
            keys = [key[3] for key in self.xcoms if key == self._build_own_xcom_key(key[3])]
        context = self.run_context.model_copy(update={"xcom_keys_to_clear": keys})
        return httpx2.Response(200, content=context.model_dump_json(exclude_unset=True, by_alias=True))

    def _update_state(self, request: _Request) -> httpx2.Response:
        update: _TIStateUpdate = request.body
        if isinstance(update, TIAwaitingInputStatePayload):
            return self._refuse(request.http, request.route, "awaiting_input")
        if (
            isinstance(update, TISuccessStatePayload | TITerminalStatePayload)
            and update.loop_decision is not None
        ):
            return self._refuse(request.http, request.route, "loop_decision")
        self.state_updates.append(update)
        if (
            isinstance(update, TITerminalStatePayload | TISuccessStatePayload | TIRetryStatePayload)
            and "rendered_map_index" in update.model_fields_set
        ):
            self.rendered_map_index = update.rendered_map_index
        if isinstance(update, TISuccessStatePayload) and conf.getboolean("state_store", "clear_on_success"):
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
        if self.previous_success is None:
            return self._refuse(request.http, request.route, "other_dag_run")
        return httpx2.Response(200, content=self.previous_success.model_dump_json())

    def _count_own_task_instances(self, request: _Request) -> httpx2.Response:
        """Answer the count that the task runner needs to read from a task in the same mapped task group."""
        dag_run = self.run_context.dag_run
        own = {"dag_id": dag_run.dag_id, "run_ids": dag_run.run_id, "task_ids": self.task_id}
        map_indexes = self.map_indexes[self.task_id]
        if sorted(request.query.multi_items()) != sorted(own.items()) or (
            map_indexes is not None and -1 in map_indexes
        ):
            return self._refuse(request.http, request.route, "other_task_instances")
        if map_indexes is None:
            return self._refuse(request.http, request.route, "unknown_expansion")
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

    def _refuse_another_run(self, request: _Request) -> httpx2.Response | None:
        """Refuse a request about another Dag run, of which this API holds nothing."""
        dag_run = self.run_context.dag_run
        if (request.path["dag_id"], request.path["run_id"]) != (dag_run.dag_id, dag_run.run_id):
            return self._refuse(request.http, request.route, "other_dag_run")
        return None

    def _refuse_xcom_write(self, request: _Request) -> httpx2.Response | None:
        """Refuse a write or a delete that the server rejects, or that names another run."""
        if (reserved := get_reserved_xcom_key_error(request.path["key"])) is not None:
            return httpx2.Response(400, json={"detail": reserved})
        mapped_length = request.get_int("mapped_length")
        if mapped_length is not None and mapped_length > conf.getint("core", "max_map_length", fallback=1024):
            return httpx2.Response(400, json={"detail": "The value has more items than a task can map over"})
        return self._refuse_another_run(request)

    def _get_xcom_slice(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        selected = slice(request.get_int("start"), request.get_int("stop"), request.get_int("step") or 1)
        return httpx2.Response(200, json=self._get_xcom_values(request)[selected])

    def _get_xcom_item(self, request: _Request) -> httpx2.Response:
        # A key that ends in "/item/<text>" reaches this route on the server too, which rejects the offset.
        if (offset := _parse_integer(request.path["offset"])) is None:
            return self._reject("The position is not an integer")
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        values = self._get_xcom_values(request)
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
        key = self._get_xcom_key(request)
        task_id, map_index = key[2], key[4]
        if (task_id, map_index) != (self.task_id, self.map_index):
            map_indexes = self.map_indexes.get(task_id, ())
            if map_indexes is None:
                return self._refuse(request.http, request.route, "unknown_expansion")
            if map_index not in map_indexes:
                return httpx2.Response(404, json=_NOT_FOUND)
        self.xcoms[key] = request.body
        if request.query.get("dag_result") == "true":
            self.dag_result_xcoms.add(key)
        else:
            self.dag_result_xcoms.discard(key)
        return httpx2.Response(201, json={"message": "ok"})

    def _delete_xcom(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_xcom_write(request)) is not None:
            return refused
        key = self._get_xcom_key(request)
        self.xcoms.pop(key, None)
        self.dag_result_xcoms.discard(key)
        return httpx2.Response(200, json={"message": "ok"})

    def _get_connection(self, request: _Request) -> httpx2.Response:
        if conn := self.connections.get(request.path["connection_id"]):
            return httpx2.Response(200, content=conn.model_dump_json(by_alias=True))
        self.missing_connections.add(request.path["connection_id"])
        return httpx2.Response(404, json=_NOT_FOUND)

    def _list_variable_keys(self, request: _Request) -> httpx2.Response:
        keys = sorted(key for key in self.variables if key.startswith(request.query.get("prefix", "")))
        page = keys[request.get_int("offset") or 0 :][: request.get_int("limit")]
        return httpx2.Response(200, json={"keys": page, "total_entries": len(keys)})

    def _get_variable(self, request: _Request) -> httpx2.Response:
        key = request.path["variable_key"]
        if (value := self.variables.get(key)) is not None:
            return httpx2.Response(200, json={"key": key, "value": value})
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
            return self._reject("The value is null")
        self.task_state[request.path["key"]] = request.body
        return httpx2.Response(204)

    def _delete_task_state(self, request: _Request) -> httpx2.Response:
        self.task_state.pop(request.path["key"], None)
        return httpx2.Response(204)

    def _clear_task_state(self, request: _Request) -> httpx2.Response:
        self.task_state.clear()
        return httpx2.Response(204)

    def _get_dag_run(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        return httpx2.Response(200, content=self.run_context.dag_run.model_dump_json())

    def _get_dag_run_state(self, request: _Request) -> httpx2.Response:
        if (refused := self._refuse_another_run(request)) is not None:
            return refused
        state = DagRunStateResponse(state=self.run_context.dag_run.state)
        return httpx2.Response(200, content=state.model_dump_json())
