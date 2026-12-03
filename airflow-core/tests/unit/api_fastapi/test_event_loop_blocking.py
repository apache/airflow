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

import ast
import contextlib
import datetime
import json
import re
from pathlib import Path

import pytest
from fastapi import params
from fastapi.dependencies.utils import get_flat_params
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import TypeAdapter
from sqlalchemy import select

from airflow.api_fastapi.core_api.datamodels.dags import _get_file_token_serializer
from airflow.models import Connection, DagModel, Log, Pool, Variable
from airflow.models.asset import AssetAliasModel, AssetDagRunQueue, AssetEvent, AssetModel
from airflow.models.asset_state_store import AssetStateStoreModel
from airflow.models.backfill import Backfill
from airflow.models.connection_test import ConnectionTestRequest
from airflow.models.dag import clear_team_name_cache
from airflow.models.dagbundle import DagBundleModel
from airflow.models.deadline import Deadline
from airflow.models.errors import ParseImportError
from airflow.models.hitl import HITLDetail
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.team import Team
from airflow.models.trigger import Trigger
from airflow.models.xcom import XComModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, TaskGroup
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.api_fastapi import iter_api_routes
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_backfills,
    clear_db_callbacks,
    clear_db_connection_tests,
    clear_db_connections,
    clear_db_dags,
    clear_db_deadline,
    clear_db_import_errors,
    clear_db_logs,
    clear_db_pools,
    clear_db_runs,
    clear_db_serialized_dags,
    clear_db_triggers,
    clear_db_variables,
    clear_db_xcom,
)
from tests_common.test_utils.mock_operators import MockOperator
from tests_common.test_utils.paths import AIRFLOW_CORE_ROOT_PATH, AIRFLOW_ROOT_PATH

KNOWN_SYNC_DB_FILE = Path(__file__).parent / "known_sync_db_on_event_loop.txt"
KNOWN_OFFLOADS_FILE = Path(__file__).parent / "known_api_server_threadpool_offloads.txt"
API_FASTAPI_PATH = AIRFLOW_CORE_ROOT_PATH / "src" / "airflow" / "api_fastapi"

MODES = ("default", "multi_team")

DAG_ID = "seeded_dag"
RUN_ID = "seeded_run"
TASK_ID = "task"
MAPPED_TASK_ID = "mapped_task"
GROUP_ID = "group"
KEY = "seeded_key"
SEEDED_DATE = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)

PATH_VALUE_OVERRIDES = {
    "POST /api/v2/dags/{dag_id}/dagRuns/list": {"dag_id": "~"},
    "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list": {"dag_id": "~", "dag_run_id": "~"},
    "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped": {
        "task_id": MAPPED_TASK_ID
    },
}

# Bodies whose model validators or handlers need more than the required fields.
BODY_OVERRIDES = {
    "PATCH /api/v2/dags": {"is_paused": False},
    "PATCH /api/v2/dags/{dag_id}": {"is_paused": False},
    "PATCH /api/v2/dags/bulk": {
        "actions": [{"action": "update", "entities": [{"dag_id": DAG_ID, "is_paused": False}]}]
    },
    "POST /api/v2/dags/{dag_id}/clearDagRuns": {"dag_runs": [{"dag_run_id": RUN_ID}]},
    "POST /api/v2/dags/{dag_id}/clearPartitions": {"run_id": RUN_ID},
    "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails": {
        "chosen_options": ["Approve"]
    },
    "PATCH /api/v2/pools/{pool_name:path}": {"pool": "seeded_pool", "slots": 2, "include_deferred": False},
    "PATCH /api/v2/variables/{variable_key:path}": {"key": "seeded_variable", "value": "v"},
}

# Routes whose handler only runs when a seeded row exists. If one stops returning 2xx, the sweep has
# silently stopped covering handlers, because of a seeding or request building regression.
COVERAGE_FLOOR_ROUTES = (
    "GET /api/v2/dags",
    "GET /api/v2/dags/{dag_id}",
    "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
    "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key:path}",
)

# The auth manager interface is sync, so these calls cannot be awaited directly.
ALLOWED_OFFLOADS = frozenset(
    {
        "airflow-core/src/airflow/api_fastapi/auth/middlewares/refresh_token.py::JWTRefreshMiddleware.refresh_user",
        "airflow-core/src/airflow/api_fastapi/auth/middlewares/team_authorization.py::TeamAuthorizationMiddleware.dispatch",
        "airflow-core/src/airflow/api_fastapi/core_api/security.py::_run_auth_check",
    }
)
OFFLOAD_NAMES = frozenset({"run_in_threadpool", "run_in_executor", "to_thread"})
OFFLOAD_IMPORTS = frozenset(
    {
        ("starlette.concurrency", "run_in_threadpool"),
        ("fastapi.concurrency", "run_in_threadpool"),
        ("anyio.to_thread", "run_sync"),
        ("asyncio", "to_thread"),
    }
)


def _read_known(path: Path) -> list[str]:
    lines = (line.strip() for line in path.read_text().splitlines())
    return [line for line in lines if line and not line.startswith("#")]


KNOWN_SYNC_DB = _read_known(KNOWN_SYNC_DB_FILE)
KNOWN_OFFLOADS = _read_known(KNOWN_OFFLOADS_FILE)


def _build_xfail_params(entries: list[str], reason: str) -> list:
    """Make each known entry a strict xfail, so fixing it fails the test until the line is removed."""
    return [
        pytest.param(
            entry, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=reason), id=entry
        )
        for entry in entries
    ]


def _list_routes(app) -> list[tuple[str, str, APIRoute]]:
    routes = [
        (method, route.path, getattr(route, "original_route", route))
        for route in iter_api_routes(app.routes)
        for method in (route.methods or set()) - {"HEAD", "OPTIONS"}
    ]
    # Reads run first and deletes last, because writes change the seeded rows and deletes remove them.
    # Deletes run in reverse path order, so a child row is deleted before the Dag or run that owns it.
    reads_and_writes = sorted(
        (route for route in routes if route[0] != "DELETE"), key=lambda route: (route[0] != "GET", route[1])
    )
    deletes = sorted(
        (route for route in routes if route[0] == "DELETE"), key=lambda route: route[1], reverse=True
    )
    return reads_and_writes + deletes


def _build_value(schema: dict, defs: dict, name: str, values: dict[str, str]):
    """Build a minimal value for a JSON schema: required properties only, seeded values for known names."""
    if ref := schema.get("$ref"):
        schema = defs[ref.rsplit("/", 1)[-1]]
    if options := schema.get("anyOf") or schema.get("oneOf"):
        schema = next(option for option in options if option.get("type") != "null")
        return _build_value(schema, defs, name, values)
    if "const" in schema:
        return schema["const"]
    if "enum" in schema:
        return schema["enum"][0]
    match schema.get("type"):
        case "object":
            required = schema.get("required", ())
            return {
                key: _build_value(value, defs, key, values)
                for key, value in schema.get("properties", {}).items()
                if key in required
            }
        case "array":
            return [_build_value(schema.get("items", {}), defs, name, values)]
        case "integer" | "number":
            return int(values.get(name, 1))
        case "boolean":
            return False
    if schema.get("format") == "date-time":
        return SEEDED_DATE.isoformat()
    return values.get(name, "seeded")


def _build_from_annotation(annotation, name: str, values: dict[str, str]):
    schema = TypeAdapter(annotation).json_schema()
    return _build_value(schema, schema.get("$defs", {}), name, values)


def _send_request(
    client: TestClient,
    records: list,
    method: str,
    path: str,
    route: APIRoute,
    mode: str,
    values: dict[str, str],
) -> tuple[int | None, list[str]]:
    """Send one request and return its status (None if it raised) and the sites ``records`` collected on the loop."""
    # DagModel.get_team_name is cached, which would hide its query from every route after the first.
    clear_team_name_cache()
    records.clear()
    route_key = f"{method} {path}"
    path_values = values | PATH_VALUE_OVERRIDES.get(route_key, {})
    url = re.sub(r"\{(\w+)(?::\w+)?\}", lambda match: path_values.get(match[1], "1"), path)
    fields = [field for field in get_flat_params(route.dependant) if field.field_info.is_required()]
    query = {
        field.alias: _build_from_annotation(field.field_info.annotation, field.alias, values)
        for field in fields
        if isinstance(field.field_info, params.Query)
    }
    headers = {
        field.alias.replace("_", "-"): str(
            _build_from_annotation(field.field_info.annotation, field.alias, values)
        )
        for field in fields
        if isinstance(field.field_info, params.Header)
    }
    body = BODY_OVERRIDES.get(route_key)
    if body is None and route.body_field:
        body = _build_from_annotation(route.body_field.field_info.annotation, route.body_field.alias, values)
    status = None
    with conf_vars({("core", "multi_team"): "True" if mode == "multi_team" else "False"}):
        # The client re-raises server errors (anyio may group them). The queries recorded before the
        # error are all we need. Timeouts and interrupts must propagate so a hanging route is reported.
        with contextlib.suppress(Exception, BaseExceptionGroup):
            status = client.request(method, url, params=query, headers=headers, json=body).status_code
    return status, sorted({record.site for record in records})


def _clear_db_rows_the_sweep_creates() -> None:
    clear_db_runs()
    clear_db_backfills()
    clear_db_deadline()
    clear_db_callbacks()
    clear_db_xcom()
    clear_db_assets()
    clear_db_triggers()
    clear_db_import_errors()
    clear_db_dags()
    clear_db_serialized_dags()
    clear_db_logs()
    clear_db_connection_tests()
    clear_db_connections()
    clear_db_variables()
    clear_db_pools()


def _seed_rows(dag_maker, session, team_name: str | None) -> dict[str, str]:
    """Create a row for each kind of path parameter and return the value of each parameter, by name."""
    with dag_maker(DAG_ID, schedule="@daily", start_date=SEEDED_DATE, serialized=True, session=session):
        EmptyOperator(task_id=TASK_ID, outlets=[Asset("seeded_asset")])
        MockOperator.partial(task_id=MAPPED_TASK_ID).expand(arg2=["a", "b"])
        with TaskGroup(GROUP_ID):
            EmptyOperator(task_id="grouped_task")
    # A finished run, so the streaming ``/wait`` route returns after its first check.
    dag_run = dag_maker.create_dagrun(
        run_id=RUN_ID, logical_date=SEEDED_DATE, state=DagRunState.SUCCESS, session=session
    )
    # Deferred, as a task waiting on its trigger and its Human-in-the-loop response would be.
    ti = dag_run.get_task_instance(TASK_ID, session=session)
    ti.try_number = 1
    ti.state = TaskInstanceState.DEFERRED
    if team_name:
        bundle = session.scalar(select(DagBundleModel).where(DagBundleModel.name == dag_maker.bundle_name))
        bundle.teams = [session.scalar(select(Team).where(Team.name == team_name))]

    asset = session.scalar(select(AssetModel).where(AssetModel.name == "seeded_asset"))
    asset_event = AssetEvent(asset_id=asset.id, timestamp=SEEDED_DATE)
    alias = AssetAliasModel(name="seeded_alias")
    backfill = Backfill(dag_id=DAG_ID, from_date=SEEDED_DATE, to_date=SEEDED_DATE)
    log = Log(event="seeded", dag_id=DAG_ID)
    import_error = ParseImportError(
        bundle_name=dag_maker.bundle_name, filename="seeded.py", stacktrace="", timestamp=SEEDED_DATE
    )
    trigger = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger",
        kwargs={},
        team_name=team_name,
        dag_id=DAG_ID,
        used_by_ref={"ti_id": str(ti.id)},
    )
    connection_test = ConnectionTestRequest(
        connection_id="seeded_connection", conn_type="http", team_name=team_name
    )
    deadline = Deadline(
        deadline_time=SEEDED_DATE,
        callback=AsyncCallback("tests.unit.api_fastapi.seeded_callback"),
        dagrun_id=dag_run.id,
        deadline_alert_id=None,
    )
    session.add_all(
        [
            asset_event,
            alias,
            backfill,
            log,
            import_error,
            trigger,
            connection_test,
            deadline,
            Pool(pool="seeded_pool", slots=1, include_deferred=False, team_name=team_name),
            Variable(key="seeded_variable", val="v", team_name=team_name),
            Connection(conn_id="seeded_connection", conn_type="http", team_name=team_name),
            HITLDetail(ti_id=ti.id, options=["Approve", "Reject"], subject="seeded"),
            AssetStateStoreModel(asset_id=asset.id, key=KEY, value=json.dumps("v")),
            TaskStateStoreModel(
                dag_run_id=dag_run.id,
                dag_id=DAG_ID,
                run_id=RUN_ID,
                task_id=TASK_ID,
                region_index=-1,
                key=KEY,
                value=json.dumps("v"),
            ),
        ]
    )
    session.flush()
    # The triggers routes only list a trigger that its task instance still refers to.
    ti.trigger_id = trigger.id
    session.add(AssetDagRunQueue(target_dag_id=DAG_ID, asset_id=asset.id, asset_event_id=asset_event.id))
    XComModel.set(key=KEY, value=1, dag_id=DAG_ID, task_id=TASK_ID, run_id=RUN_ID, session=session)
    session.commit()

    relative_fileloc = session.scalar(select(DagModel.relative_fileloc).where(DagModel.dag_id == DAG_ID))
    return {
        "dag_id": DAG_ID,
        "dag_run_id": RUN_ID,
        "run_id": RUN_ID,
        "task_id": TASK_ID,
        "map_index": "-1",
        "try_number": "1",
        "task_try_number": "1",
        "version_number": "1",
        "start_date": SEEDED_DATE.isoformat(),
        "group_id": GROUP_ID,
        "key": KEY,
        "xcom_key": KEY,
        "pool_name": "seeded_pool",
        "variable_key": "seeded_variable",
        "connection_id": "seeded_connection",
        "bundle_name": dag_maker.bundle_name,
        "provider_name": "apache-airflow-providers-standard",
        "asset_id": str(asset.id),
        "asset_alias_id": str(alias.id),
        "backfill_id": str(backfill.id),
        "event_log_id": str(log.id),
        "import_error_id": str(import_error.id),
        "trigger_id": str(trigger.id),
        "callback_id": str(deadline.callback_id),
        "Airflow-Connection-Test-Token": connection_test.token,
        "file_token": _get_file_token_serializer().dumps(
            {"bundle_name": dag_maker.bundle_name, "relative_fileloc": relative_fileloc}
        ),
    }


@pytest.mark.db_test
class TestNoSyncDbOnEventLoop:
    """
    No route may run sync DB statements on the event loop.

    A blocked loop cannot release the connections held by sync endpoints, which stalled the whole API
    server in https://github.com/apache/airflow/issues/76417. Each root-app route is requested in both
    modes against seeded rows, with path values naming those rows and the required query parameters,
    headers and body built from the route's own fields. In multi-team mode the rows belong to a team.
    A route can still reject that input before its DB call, and is then not covered. Mounted sub-apps
    such as ``/execution`` reject the UI token before any dependency runs, so they are skipped.

    Known offenders are strict xfails listed in ``known_sync_db_on_event_loop.txt`` next to this test.
    """

    def setup_method(self):
        _clear_db_rows_the_sweep_creates()

    def teardown_method(self):
        _clear_db_rows_the_sweep_creates()

    @pytest.mark.parametrize("mode", MODES)
    def test_unlisted_routes_do_not_block_the_event_loop(
        self, test_client, event_loop_queries, dag_maker, session, testing_team, mode
    ):
        routes = _list_routes(test_client.app)
        assert routes, "found no routes, so this would pass vacuously"
        known = set(KNOWN_SYNC_DB)
        values = _seed_rows(dag_maker, session, testing_team.name if mode == "multi_team" else None)

        offenders = []
        statuses = {}
        for method, path, route in routes:
            entry = f"{method} {path}::{mode}"
            if entry in known:
                continue
            status, sites = _send_request(test_client, event_loop_queries, method, path, route, mode, values)
            statuses[f"{method} {path}"] = status
            if sites:
                offenders.append("\n    ".join([entry, *sites]))

        if offenders:
            pytest.fail(
                "These routes ran sync DB statements on the event loop. Fix them, or paste the unindented "
                "lines into known_sync_db_on_event_loop.txt next to this test:\n" + "\n".join(offenders),
                pytrace=False,
            )
        uncovered = [
            f"{route} returned {statuses.get(route)} in {mode} mode"
            for route in COVERAGE_FLOOR_ROUTES
            if f"{route}::{mode}" not in known and not 200 <= (statuses.get(route) or 0) < 300
        ]
        if uncovered:
            pytest.fail(
                "These routes no longer return 2xx against the seeded rows, so the sweep no longer reaches "
                "their handlers. Check the seeding and request building:\n" + "\n".join(uncovered),
                pytrace=False,
            )

    @pytest.mark.parametrize(
        "entry",
        _build_xfail_params(
            KNOWN_SYNC_DB,
            "known to run sync DB statements on the event loop; delete the line from "
            "known_sync_db_on_event_loop.txt once fixed or the route is gone",
        ),
    )
    def test_known_route_no_longer_blocks(
        self, test_client, event_loop_queries, dag_maker, session, testing_team, entry
    ):
        method_and_path, mode = entry.rsplit("::", 1)
        method, path = method_and_path.split(" ", 1)
        route = next((r for m, p, r in _list_routes(test_client.app) if (m, p) == (method, path)), None)
        if route is None:
            return
        values = _seed_rows(dag_maker, session, testing_team.name if mode == "multi_team" else None)
        _, sites = _send_request(test_client, event_loop_queries, method, path, route, mode, values)
        assert not sites

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize(
        ("method", "url", "body", "expected_status"),
        [
            pytest.param("POST", "/api/v2/pools", {"name": "new_pool", "slots": 1}, 201, id="post-pool"),
            pytest.param(
                "POST",
                "/api/v2/connections",
                {"connection_id": "new_conn", "conn_type": "http"},
                201,
                id="post-connection",
            ),
            pytest.param(
                "POST", "/api/v2/variables", {"key": "new_var", "value": "v"}, 201, id="post-variable"
            ),
            pytest.param(
                "PATCH",
                "/api/v2/pools/team_pool",
                {"name": "team_pool", "slots": 2, "include_deferred": False},
                200,
                id="patch-pool",
            ),
            pytest.param(
                "PATCH",
                "/api/v2/connections/team_conn",
                {"connection_id": "team_conn", "conn_type": "http"},
                200,
                id="patch-connection",
            ),
            pytest.param(
                "PATCH",
                "/api/v2/variables/team_var",
                {"key": "team_var", "value": "v2"},
                200,
                id="patch-variable",
            ),
        ],
    )
    def test_team_lookup_runs_no_sync_sql_on_the_event_loop(
        self, test_client, event_loop_queries, testing_team, session, method, url, body, expected_status
    ):
        """The event loop sweep sends ``{}`` as the body, so it never reaches the lookup of a ``team_name`` in it."""
        session.add_all(
            [
                Pool(pool="team_pool", slots=1, include_deferred=False),
                Connection(conn_id="team_conn", conn_type="http"),
                Variable(key="team_var", val="v"),
            ]
        )
        session.commit()

        response = test_client.request(method, url, json={**body, "team_name": testing_team.name})

        assert response.status_code == expected_status
        assert [query.site for query in event_loop_queries] == []


@pytest.mark.db_test
class TestNoAuthManagerCallOnEventLoop:
    """
    No route may call the auth manager on the event loop.

    Each root-app route is requested the same way as in ``TestNoSyncDbOnEventLoop``, with the same
    coverage limits.
    """

    def setup_method(self):
        _clear_db_rows_the_sweep_creates()

    def teardown_method(self):
        _clear_db_rows_the_sweep_creates()

    @pytest.mark.parametrize("mode", MODES)
    def test_no_route_calls_the_auth_manager_on_the_event_loop(
        self, test_client, event_loop_auth_calls, dag_maker, session, testing_team, mode
    ):
        routes = _list_routes(test_client.app)
        assert routes, "found no routes, so this would pass vacuously"
        values = _seed_rows(dag_maker, session, testing_team.name if mode == "multi_team" else None)

        offenders = []
        for method, path, route in routes:
            _, sites = _send_request(
                test_client, event_loop_auth_calls.on_event_loop, method, path, route, mode, values
            )
            if sites:
                offenders.append("\n    ".join([f"{method} {path}::{mode}", *sites]))

        assert event_loop_auth_calls.total, "no route called the auth manager, so this would pass vacuously"
        assert not offenders, (
            "These routes called the auth manager on the event loop. Run the check in the threadpool:\n"
            + "\n".join(offenders)
        )


class _OffloadFinder(ast.NodeVisitor):
    """Collect ``<file>::<Qualified.function>`` of every call that hands work to a thread."""

    def __init__(self, relative_path: str):
        self.relative_path = relative_path
        self.scope: list[str] = []
        self.sites: set[str] = set()
        self.offload_names = set(OFFLOAD_NAMES)

    def _visit_scope(self, node):
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    visit_ClassDef = visit_FunctionDef = visit_AsyncFunctionDef = _visit_scope

    def visit_ImportFrom(self, node: ast.ImportFrom):
        for alias in node.names:
            if (node.module, alias.name) in OFFLOAD_IMPORTS:
                self.offload_names.add(alias.asname or alias.name)

    def visit_Call(self, node: ast.Call):
        func = node.func
        if isinstance(func, ast.Name):
            is_offload = func.id in self.offload_names
        elif isinstance(func, ast.Attribute):
            is_offload = func.attr in OFFLOAD_NAMES or ast.unparse(func).endswith("to_thread.run_sync")
        else:
            is_offload = False
        if is_offload:
            self.sites.add(f"{self.relative_path}::{'.'.join(self.scope) or '<module>'}")
        self.generic_visit(node)


def _find_offloads() -> set[str]:
    sites: set[str] = set()
    for path in sorted(API_FASTAPI_PATH.rglob("*.py")):
        finder = _OffloadFinder(path.relative_to(AIRFLOW_ROOT_PATH).as_posix())
        finder.visit(ast.parse(path.read_text()))
        sites |= finder.sites
    return sites


class TestNoThreadpoolOffload:
    """
    The API server must not hide sync DB work behind an explicit threadpool offload.

    Offloading keeps the event loop free, but each call needs a threadpool worker that the sync
    endpoints also need, so under load it waits behind them. Prefer an async DB call. Known sites are
    listed in ``known_api_server_threadpool_offloads.txt`` next to this test.
    """

    def test_no_unlisted_offload(self):
        unexpected = sorted(_find_offloads() - ALLOWED_OFFLOADS - set(KNOWN_OFFLOADS))
        assert not unexpected, (
            "These functions offload work to a thread. Use an async call instead, or paste the lines "
            "into known_api_server_threadpool_offloads.txt next to this test:\n" + "\n".join(unexpected)
        )

    def test_allowed_offloads_still_exist(self):
        stale = sorted(ALLOWED_OFFLOADS - _find_offloads())
        assert not stale, "These ALLOWED_OFFLOADS no longer offload, remove them:\n" + "\n".join(stale)

    @pytest.mark.parametrize(
        "site",
        _build_xfail_params(
            KNOWN_OFFLOADS,
            "known to offload to a thread; delete the line from "
            "known_api_server_threadpool_offloads.txt once fixed or the function is gone",
        ),
    )
    def test_known_site_no_longer_offloads(self, site):
        assert site not in _find_offloads()
