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
import gc
import threading
from contextlib import asynccontextmanager
from unittest import mock
from uuid import UUID

import httpx2
import pytest
from cadwyn import route_generation
from fastapi import APIRouter, Depends, FastAPI, Request, status
from fastapi.params import Security as SecurityParam
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from opentelemetry import context as otel_context, propagate as otel_propagate
from sqlalchemy import event, select, text
from sqlalchemy.exc import SQLAlchemyError

from airflow import settings
from airflow.api_fastapi.app import create_app
from airflow.api_fastapi.execution_api.app import (
    InProcessExecutionAPI,
    _extract_w3c_trace_context,
    _get_newest_version_only,
    _inject_trace_context_dep,
    _is_trace_context_dep,
    create_jwt_generator,
    create_task_execution_api_app,
)
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.routes import execution_api_router
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.api_fastapi.execution_api.versions import bundle
from airflow.models.xcom import XComModel
from airflow.utils.session import create_session_async

from tests_common.test_utils.api_fastapi import iter_api_routes
from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test


@pytest.mark.parametrize("supply_dag_bag", [False, True])
@pytest.mark.filterwarnings("error::DeprecationWarning:airflow.api_fastapi.execution_api.app")
@mock.patch("airflow.api_fastapi.common.dagbag.create_dag_bag", autospec=True)
def test_create_app_initializes_dag_bag(mock_create_dag_bag, supply_dag_bag):
    dag_bag = mock.sentinel.dag_bag if supply_dag_bag else None
    app = create_task_execution_api_app(dag_bag=dag_bag)

    if supply_dag_bag:
        assert app.state.dag_bag is dag_bag
        mock_create_dag_bag.assert_not_called()
    else:
        assert app.state.dag_bag is mock_create_dag_bag.return_value
        mock_create_dag_bag.assert_called_once_with()


NEWEST_VERSION = bundle.versions[0].value
ALL_VERSIONS = [version.value for version in bundle.versions]


@pytest.mark.parametrize(
    ("only_version", "served"),
    [
        pytest.param(None, ALL_VERSIONS, id="not-requested"),
        pytest.param(NEWEST_VERSION, [NEWEST_VERSION], id="newest"),
        pytest.param(ALL_VERSIONS[-1], ALL_VERSIONS, id="older"),
    ],
)
def test_only_version_serves_just_the_newest_version(only_version, served):
    app = create_task_execution_api_app(dag_bag=mock.sentinel.dag_bag, only_version=only_version)

    assert [version.value for version in app.versions.versions] == served


def test_newest_version_only_app_handles_requests():
    # Routes that exist only in older versions are left out; a single version could not place them.
    app = create_task_execution_api_app(dag_bag=mock.sentinel.dag_bag, only_version=NEWEST_VERSION)

    with TestClient(app) as client:
        assert client.get("/health", headers={"Airflow-API-Version": NEWEST_VERSION}).status_code == 200
        assert client.get("/health", headers={"Airflow-API-Version": ALL_VERSIONS[-1]}).status_code == 404


@pytest.mark.parametrize("missing", ["_DELETED_ROUTE_TAG", "copy_router"])
def test_only_version_serves_every_version_without_cadwyn_helpers(monkeypatch, missing):
    monkeypatch.delattr(route_generation, missing)

    app = create_task_execution_api_app(dag_bag=mock.sentinel.dag_bag, only_version=NEWEST_VERSION)

    assert [version.value for version in app.versions.versions] == ALL_VERSIONS


def test_only_version_serves_every_version_when_head_has_changes(monkeypatch):
    monkeypatch.setattr(bundle.head_version, "changes", (mock.sentinel.change,))

    app = create_task_execution_api_app(dag_bag=mock.sentinel.dag_bag, only_version=NEWEST_VERSION)

    assert [version.value for version in app.versions.versions] == ALL_VERSIONS


def test_newest_version_only_apps_share_one_version_bundle():
    first = _get_newest_version_only(execution_api_router, bundle, NEWEST_VERSION)
    second = _get_newest_version_only(execution_api_router, bundle, NEWEST_VERSION)

    assert first is not None
    assert second is not None
    # Cadwyn keeps the models it generates for each bundle for good, so a bundle per app would pile them up.
    assert first[0] is second[0]
    # Each app adds its own dependencies to its router's routes.
    assert first[1] is not second[1]
    assert first[1].routes is not second[1].routes


@pytest.mark.parametrize("in_process_first", [False, True])
@conf_vars({("api_auth", "jwt_secret"): "execution-api-hosting-test-secret"})
def test_server_and_in_process_apps_isolate_auth(in_process_first, monkeypatch):
    monkeypatch.setenv("AIRFLOW_VAR_EXECUTION_API_HOSTING", "shared-value")
    if in_process_first:
        api = InProcessExecutionAPI()
        assert api.app is not None
        server_app = create_app(apps="execution")
    else:
        server_app = create_app(apps="execution")
        api = InProcessExecutionAPI()

    with (
        TestClient(server_app) as server,
        httpx2.Client(transport=api.transport, base_url="http://in-process.invalid") as local,
    ):
        response = local.get("/variables/execution_api_hosting")
        assert response.status_code == 200
        assert response.json() == {"key": "execution_api_hosting", "value": "shared-value"}
        assert server.get("/execution/variables/execution_api_hosting").status_code == 401
        token = create_jwt_generator().generate({"sub": "00000000-0000-0000-0000-000000000000"})
        authenticated_response = server.get(
            "/execution/variables/execution_api_hosting", headers={"Authorization": f"Bearer {token}"}
        )
        # Missing credentials bypass JWTValidator; only an authenticated request detects a leaked stub.
        assert authenticated_response.status_code == 200
        assert authenticated_response.json() == response.json()


def test_custom_openapi_includes_extra_schemas(client):
    """Test to ensure that extra schemas are correctly included in the OpenAPI schema."""
    response = client.get(f"/execution/openapi.json?version={bundle.version_values[0]}")
    assert response.status_code == 200

    openapi_schema = response.json()

    assert "TaskInstance" in openapi_schema["components"]["schemas"]
    schema = openapi_schema["components"]["schemas"]["TaskInstance"]

    assert schema["properties"].keys() == TaskInstance.model_json_schema()["properties"].keys()


def test_access_api_contract(client):
    response = client.get("/execution/docs")
    assert response.status_code == 200
    assert response.headers["airflow-api-version"] == bundle.versions[0].value


@conf_vars({("api", "expose_stacktrace"): "False"})
@mock.patch("airflow.api_fastapi.common.exceptions.get_random_string", return_value="test-error-id")
def test_direct_execution_api_app_handles_sqlalchemy_errors(mock_get_random_string):
    app = create_task_execution_api_app()

    @app.get("/test-sqlalchemy-error")
    def trigger_error():
        raise SQLAlchemyError("boom")

    response = TestClient(app, raise_server_exceptions=False).get("/test-sqlalchemy-error")

    assert response.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert response.json()["detail"]["reason"] == "Database error"


def test_ti_self_routes_have_task_instance_id_param(client):
    """Every route with ti:self scope must have a {task_instance_id} path parameter."""
    app = client.app

    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        for dep in route.dependencies:
            if isinstance(dep, SecurityParam) and "ti:self" in (dep.scopes or []):
                assert "task_instance_id" in route.dependant.path_param_names, (
                    f"Route {route.path} has ti:self scope but no {{task_instance_id}} path parameter"
                )


def test_ct_self_routes_have_connection_test_id_param(client):
    """Every route with ct:self scope must have a {connection_test_id} path parameter."""
    from fastapi.params import Security as SecurityParam
    from fastapi.routing import APIRoute

    app = client.app

    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        for dep in route.dependencies:
            if isinstance(dep, SecurityParam) and "ct:self" in (dep.scopes or []):
                assert "connection_test_id" in route.dependant.path_param_names, (
                    f"Route {route.path} has ct:self scope but no {{connection_test_id}} path parameter"
                )


# Execution-API routes that expose a {task_instance_id} path parameter but intentionally do NOT
# enforce the ti:self scope. Add a route here only with a clear justification.
TI_ID_ROUTES_WITHOUT_TI_SELF: set[str] = set()


def test_routes_with_task_instance_id_param_enforce_ti_self(client):
    """Dual of :func:`test_ti_self_routes_have_task_instance_id_param`.

    Every operation that exposes a ``{task_instance_id}`` path parameter must require the
    ``ti:self`` scope, so a caller can only act on its own task instance -- unless the path is
    explicitly listed in ``TI_ID_ROUTES_WITHOUT_TI_SELF``. This guards against a new endpoint
    accepting a caller-supplied ``task_instance_id`` while silently skipping the ownership check
    (the bug fixed alongside this test, where ``/task-reschedules/{task_instance_id}/start_date``
    lacked it). Checked against the served OpenAPI spec of every API version, since the execution
    API assembles its routes per version.
    """
    http_methods = {"get", "put", "post", "delete", "patch", "options", "head", "trace"}
    offenders = []
    checked = 0
    for version in bundle.versions:
        spec = client.get(f"/execution/openapi.json?version={version.value}").json()
        for path, operations in spec.get("paths", {}).items():
            if "{task_instance_id}" not in path or path in TI_ID_ROUTES_WITHOUT_TI_SELF:
                continue
            for method, operation in operations.items():
                if method.lower() not in http_methods or not isinstance(operation, dict):
                    continue
                checked += 1
                requirements = operation.get("security") or []
                has_ti_self = any(
                    "ti:self" in scopes for requirement in requirements for scopes in requirement.values()
                )
                if not has_ti_self:
                    offenders.append(f"[{version.value}] {method.upper()} {path}")

    assert checked, "Found no {task_instance_id} operations in any API version -- the test is vacuous."
    assert not offenders, (
        "These execution-API operations expose a {task_instance_id} path parameter without the "
        "ti:self scope. Add `Security(require_auth, scopes=['ti:self'])` to the router, or add the "
        "path to TI_ID_ROUTES_WITHOUT_TI_SELF with a justification:\n" + "\n".join(sorted(offenders))
    )


@conf_vars({("api_auth", "jwt_secret"): None})
def test_in_process_execution_api_runs_without_jwt_secret():
    """The in-process API must not require ``api_auth/jwt_secret`` to be configured."""
    api = InProcessExecutionAPI()
    with httpx2.Client(transport=api.transport) as client:
        response = client.get("http://localhost/health")
    assert response.status_code == 200


def test_in_process_task_xcom_write_uses_its_attempt_id(create_task_instance, session):
    ti = create_task_instance()
    session.commit()
    path = f"/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/return_value"

    with TestClient(InProcessExecutionAPI().app) as client:
        wrong = client.post(path, json="wrong", headers={"X-Airflow-In-Process-Attempt-Id": str(UUID(int=1))})
        correct = client.post(path, json="correct", headers={"X-Airflow-In-Process-Attempt-Id": str(ti.id)})

    assert wrong.status_code == 404
    assert correct.status_code == 201
    stored = session.scalar(select(XComModel).where(XComModel.task_instance_id == ti.id))
    assert stored.value == "correct"


def test_in_process_execution_api_does_not_reenter_task_sdk(session):
    """A request served in-process must not route back out through the Task SDK.

    Under ``dag.test()`` the API server and the task share one process, so ``SUPERVISOR_COMMS`` is
    visible to the route handler too. Without a request-scoped server context the handler reads it,
    decides it is client-side, and issues another Execution API request -- looping until the caller
    is killed. No env var is set here on purpose: ``dag.test()`` from a script sets none, so the
    ContextVar is the only thing preventing re-entry.
    """
    from airflow.models.variable import Variable

    # Patched below, not by decorator: this setup must run before ``SUPERVISOR_COMMS`` is visible.
    Variable.set(key="inproc_key", value="VALUE", session=session)
    session.commit()

    api = InProcessExecutionAPI()
    with (
        mock.patch.dict(
            "sys.modules",
            {"airflow.sdk.execution_time.task_runner": mock.Mock(spec=["SUPERVISOR_COMMS"])},
        ),
        mock.patch(
            "airflow.sdk.Variable.get",
            side_effect=AssertionError("in-process Execution API re-entered the Task SDK path"),
        ),
        httpx2.Client(transport=api.transport) as client,
    ):
        response = client.get("http://localhost/variables/inproc_key")

    assert response.status_code == 200
    assert response.json() == {"key": "inproc_key", "value": "VALUE"}


def test_in_process_execution_api_transport_lifecycle():
    """The background loop + thread lifecycle is tied to the ``.transport``, not the factory instance.

    Callers build a sync ``Client`` from ``InProcessExecutionAPI().transport`` and drop the factory
    object. Dropping the instance must NOT stop the loop while the transport is still held -- doing so
    left every later request hanging on a stopped loop. Dropping the transport must stop the loop and
    join the daemon thread (the a2wsgi background-thread leak guard).
    """
    # Collect earlier tests' garbage first. If GC runs a failing __del__ (an aiomysql connection on a closed loop)
    # while the app below is built, pytest keeps that error, and its __context__ chain holds the app-building
    # frames, which keep the transport alive.
    gc.collect()
    before = {t for t in threading.enumerate() if t.name == "InProcessExecutionAPI-loop"}

    api = InProcessExecutionAPI()
    transport = api.transport  # triggers loop + thread creation; the transport is what callers keep

    new_threads = {t for t in threading.enumerate() if t.name == "InProcessExecutionAPI-loop"} - before
    assert len(new_threads) == 1
    thread = new_threads.pop()
    assert thread.is_alive()

    # Dropping only the factory instance must leave the loop running for the still-live transport.
    del api
    gc.collect()
    assert thread.is_alive()

    # Dropping the transport runs the weakref.finalize: loop stopped, daemon thread joined (no leak).
    del transport
    gc.collect()
    thread.join(timeout=5)
    assert not thread.is_alive()


@pytest.mark.parametrize("task_id", ["Købsmoms", "タスク"])
def test_in_process_execution_api_handles_non_ascii_path(task_id):
    """Non-ASCII path segments (e.g. a non-ASCII task_id) must reach the app intact."""
    app = FastAPI()

    @app.get("/echo/{task_id}")
    async def echo(task_id: str):
        return task_id

    api = InProcessExecutionAPI(app)
    with httpx2.Client(transport=api.transport) as client:
        response = client.get(f"http://localhost/echo/{task_id}")
    assert response.status_code == 200
    assert response.json() == task_id


@pytest.mark.parametrize("script_name", ["/Købsmoms", "/タスク"])
def test_in_process_execution_api_handles_non_ascii_script_name(script_name):
    """A non-ASCII ``SCRIPT_NAME`` must reach the app intact as the ASGI ``root_path``."""
    app = FastAPI()

    @app.get("/echo")
    async def echo(request: Request):
        return request.scope["root_path"]

    api = InProcessExecutionAPI(app)
    transport = httpx2.WSGITransport(app=api.transport.app, script_name=script_name)
    with httpx2.Client(transport=transport) as client:
        response = client.get("http://localhost/echo")
    assert response.status_code == 200
    assert response.json() == script_name


@pytest.fixture
def in_process_db_app():
    engine = settings.async_engine
    opened, closed = [], []
    app = FastAPI()

    def record_connect(connection, record):
        opened.append((connection, asyncio.get_running_loop()))

    def record_close(connection, record):
        closed.append((connection, asyncio.get_running_loop()))

    @app.get("/")
    async def query():
        async with create_session_async() as session:
            return (await session.execute(text("SELECT 1"))).scalar_one()

    event.listen(engine.sync_engine, "connect", record_connect)
    event.listen(engine.sync_engine, "close", record_close)
    try:
        yield app, opened, closed
    finally:
        event.remove(engine.sync_engine, "connect", record_connect)
        event.remove(engine.sync_engine, "close", record_close)


@pytest.mark.parametrize("fail_shutdown", [False, True])
def test_in_process_shutdown_closes_connections_after_lifespan(in_process_db_app, fail_shutdown):
    app, opened, closed = in_process_db_app
    shutdown_loops = []

    @asynccontextmanager
    async def lifespan(app):
        yield
        async with create_session_async() as session:
            assert (await session.execute(text("SELECT 1"))).scalar_one() == 1
        assert closed == []
        shutdown_loops.append(asyncio.get_running_loop())
        if fail_shutdown:
            raise RuntimeError("shutdown failed")

    app.router.lifespan_context = lifespan
    api = InProcessExecutionAPI(app)
    with httpx2.Client(transport=api.transport) as client:
        assert client.get("http://localhost/").json() == 1
    del client, api
    gc.collect()

    assert len(opened) == 1
    assert closed == opened
    assert shutdown_loops == [opened[0][1]]


def test_session_factory_remains_usable_after_in_process_shutdown(in_process_db_app):
    app, opened, closed = in_process_db_app
    engine, factory = settings.async_engine, settings.AsyncSession
    api = InProcessExecutionAPI(app)
    with httpx2.Client(transport=api.transport) as client:
        assert client.get("http://localhost/").json() == 1
    del client, api
    gc.collect()

    assert settings.async_engine is engine
    assert settings.AsyncSession is factory

    async def query_after_shutdown():
        try:
            async with create_session_async() as session:
                assert (await session.execute(text("SELECT 1"))).scalar_one() == 1
        finally:
            await settings.dispose_async_engine()

    asyncio.run(query_after_shutdown())
    assert len(opened) == 2
    assert opened[0][1] is not opened[1][1]
    assert closed == opened


class TestCorrelationIdMiddleware:
    def test_correlation_id_echoed_in_response_headers(self, client):
        """Test that correlation-id from request is echoed back in response headers."""
        correlation_id = "test-correlation-id-12345"
        response = client.get("/execution/health", headers={"correlation-id": correlation_id})

        assert response.status_code == 200
        assert response.headers["correlation-id"] == correlation_id

    def test_correlation_id_in_error_response_content(self, client):
        """Test that correlation-id is included in error response content."""
        correlation_id = "error-test-correlation-id-67890"

        # Force an error by calling a non-existent endpoint
        response = client.get("/execution/non-existent-endpoint", headers={"correlation-id": correlation_id})

        assert response.status_code == 404
        # Correlation-id should still be in response headers from middleware
        assert response.headers.get("correlation-id") == correlation_id

    def test_correlation_id_propagates_through_request_lifecycle(self, client):
        """Test that correlation-id propagates through the entire request lifecycle."""
        correlation_id = "lifecycle-test-correlation-id"

        # Make a successful request
        response = client.get("/execution/health", headers={"correlation-id": correlation_id})
        assert response.status_code == 200
        assert response.headers["correlation-id"] == correlation_id

        # Make an error request (404)
        response = client.get("/execution/nonexistent", headers={"correlation-id": correlation_id})
        assert response.status_code == 404
        assert response.headers["correlation-id"] == correlation_id

    def test_multiple_requests_with_different_correlation_ids(self, client):
        """Test that different requests maintain their own correlation-ids."""
        correlation_id_1 = "request-1-correlation-id"
        correlation_id_2 = "request-2-correlation-id"

        # Make first request
        response1 = client.get("/execution/health", headers={"correlation-id": correlation_id_1})
        assert response1.status_code == 200
        assert response1.headers["correlation-id"] == correlation_id_1

        # Make second request with different correlation-id
        response2 = client.get("/execution/health", headers={"correlation-id": correlation_id_2})
        assert response2.status_code == 200
        assert response2.headers["correlation-id"] == correlation_id_2

        # Verify they didn't interfere with each other
        assert correlation_id_1 != correlation_id_2


class TestTraceContextPropagation:
    """Exercise ``execution_api.otel_trace_propagation`` on the real Execution API app."""

    @pytest.fixture(autouse=True)
    def _restore_route_dependencies(self):
        from airflow.api_fastapi.execution_api.routes import execution_api_router

        routes = [context.original_route for context in iter_api_routes(execution_api_router.routes)]
        snapshot = [list(route.dependencies) for route in routes]
        yield
        for route, dependencies in zip(routes, snapshot):
            route.dependencies[:] = dependencies

    @staticmethod
    def _build_app(mode: str):
        with conf_vars({("execution_api", "otel_trace_propagation"): mode}):
            return create_task_execution_api_app()

    @pytest.mark.parametrize(
        ("mode", "path", "valid_auth", "expect_extract", "expect_status"),
        [
            pytest.param("unsafe-always", "/health", False, True, 200, id="always-unauthenticated"),
            pytest.param("unsafe-always", "/variables/k", False, True, 401, id="always-auth-failure"),
            pytest.param("unsafe-always", "/variables/k", True, True, 200, id="always-authenticated"),
            pytest.param("only-authenticated", "/health", False, False, 200, id="onlyauth-unauthenticated"),
            pytest.param("only-authenticated", "/variables/k", False, False, 401, id="onlyauth-auth-failure"),
            pytest.param("only-authenticated", "/variables/k", True, True, 200, id="onlyauth-authenticated"),
            pytest.param("never", "/health", False, False, 200, id="never-unauthenticated"),
            pytest.param("never", "/variables/k", False, False, 401, id="never-auth-failure"),
            pytest.param("never", "/variables/k", True, False, 200, id="never-authenticated"),
        ],
    )
    # The bare app's lifespan does not dispose the async engine, so keep the route off the database.
    @mock.patch(
        "airflow.api_fastapi.execution_api.routes.variables.resolve_variable",
        autospec=True,
        return_value="value",
    )
    def test_trace_context_extraction(
        self, resolve_variable, mode, path, valid_auth, expect_extract, expect_status
    ):
        app = self._build_app(mode)

        if valid_auth:

            async def mock_require_auth(request: Request) -> TIToken:
                ti_id = UUID(
                    request.path_params.get("task_instance_id", "00000000-0000-0000-0000-000000000000")
                )
                return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

            app.dependency_overrides[require_auth] = mock_require_auth

        headers = {"Authorization": "Bearer fake"} if valid_auth else {}
        real_extract = otel_propagate.extract
        with (
            mock.patch.object(otel_propagate, "extract", wraps=real_extract) as spy,
            TestClient(app) as test_client,
        ):
            response = test_client.get(path, headers=headers)

        assert spy.called is expect_extract
        assert response.status_code == expect_status

    def test_only_authenticated_detects_auth_added_by_include_router(self):
        router = APIRouter()
        router.add_api_route("/variables/{key}", lambda key: None)
        parent = APIRouter()
        parent.include_router(router, dependencies=[Depends(require_auth)])

        _inject_trace_context_dep(parent.routes, "only-authenticated")

        assert any(_is_trace_context_dep(d) for d in router.routes[0].dependencies)

    def test_trace_context_dep_cleans_up_on_route_exception(self):
        """Verify extract and cleanup run correctly when a route handler raises."""
        app = self._build_app("unsafe-always")

        async def mock_require_auth(request: Request) -> TIToken:
            ti_id = UUID(request.path_params.get("task_instance_id", "00000000-0000-0000-0000-000000000000"))
            return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

        app.dependency_overrides[require_auth] = mock_require_auth

        real_extract = otel_propagate.extract
        # raise_server_exceptions=False lets the app's @exception_handler(Exception)
        # return a 500 response rather than re-raising, matching production behaviour
        # where AsyncExitStack unwinds the generator in the correct asyncio context.
        with (
            mock.patch.object(otel_propagate, "extract", wraps=real_extract) as extract_spy,
            mock.patch(
                "airflow.api_fastapi.execution_api.routes.variables.resolve_variable",
                autospec=True,
                side_effect=RuntimeError("boom"),
            ),
            TestClient(app, raise_server_exceptions=False) as test_client,
        ):
            response = test_client.get("/variables/k", headers={"Authorization": "Bearer fake"})

        assert extract_spy.called
        assert response.status_code == 500

    @staticmethod
    def _make_request() -> Request:
        return Request({"type": "http", "headers": []})

    @pytest.mark.asyncio
    async def test_detach_runs_on_same_task_aclose(self):
        """Same-task aclose (e.g. normal shutdown) must still call detach.

        The task-guard allows detach because the finalizer runs in the same asyncio
        Task that called attach, so the contextvars.Context matches and reset() succeeds.
        A real client-disconnect force-close runs in a *different* task; that case is
        covered by test_detach_skipped_on_cross_task_aclose.
        """
        with mock.patch.object(otel_context, "detach") as detach_spy:
            gen = _extract_w3c_trace_context(self._make_request(), dependency_solver="fastapi")
            await gen.asend(None)  # run up to and including the yield (after attach)
            await gen.aclose()  # raises GeneratorExit at the yield, same task → detach runs

        detach_spy.assert_called_once()

    @pytest.mark.asyncio
    async def test_detach_skipped_on_cross_task_aclose(self):
        """Cross-task force-close (real client disconnect) must NOT call detach.

        When the finalizer runs in a different asyncio Task than attach did, the
        contextvars.Context differs and reset() would raise "Token was created in a
        different Context" — OTel logs that at ERROR before any suppression here
        could see it. The task guard detects the mismatch and skips detach.
        """
        gen = _extract_w3c_trace_context(self._make_request(), dependency_solver="fastapi")
        await gen.asend(None)  # run up to the yield in the current (test) task

        with mock.patch.object(otel_context, "detach") as detach_spy:
            # Close from a different asyncio task, simulating a cross-task force-close.
            await asyncio.create_task(gen.aclose())

        detach_spy.assert_not_called()

    @pytest.mark.asyncio
    async def test_detach_runs_on_route_exception(self):
        """A route handler error (athrow at the yield) runs in the same task, so detach
        must run -- otherwise the upstream trace context leaks into the error handling.
        """
        with mock.patch.object(otel_context, "detach") as detach_spy:
            gen = _extract_w3c_trace_context(self._make_request(), dependency_solver="fastapi")
            await gen.asend(None)  # run up to the yield
            with pytest.raises(RuntimeError, match="boom"):
                await gen.athrow(RuntimeError("boom"))  # FastAPI's route-error finalization

        detach_spy.assert_called_once()

    @pytest.mark.asyncio
    async def test_detach_runs_on_normal_completion(self):
        """Normal completion still detaches the token in the request's own Context."""
        with mock.patch.object(otel_context, "detach") as detach_spy:
            gen = _extract_w3c_trace_context(self._make_request(), dependency_solver="fastapi")
            await gen.asend(None)  # run up to the yield
            with pytest.raises(StopAsyncIteration):
                await gen.asend(None)  # resume past the yield -> else branch -> detach

        detach_spy.assert_called_once()


def test_in_process_execution_api_serves_requests_as_the_server_side():
    """
    Under dag.test() the task, its supervisor and the in-process API share one process.

    The code serving a request, on the API's event loop or in the worker thread of a sync route, must
    act as the server side and not see the task's comms. A thread of the task that is not serving the
    request keeps them meanwhile, so its own Variable or Connection lookups still go to the supervisor.
    """
    from airflow.sdk.execution_time import task_runner

    comms = object()
    seen: dict[str, object] = {}
    route_entered = threading.Event()
    task_thread_read = threading.Event()

    def task_thread():
        route_entered.wait(5)
        seen["task thread"] = task_runner.get_supervisor_comms()
        task_thread_read.set()

    async def probe_async():
        seen["async route"] = task_runner.get_supervisor_comms()

    def probe_sync():
        route_entered.set()
        task_thread_read.wait(5)
        seen["sync route"] = task_runner.get_supervisor_comms()

    api = InProcessExecutionAPI()
    api.app.add_api_route("/probe-async", probe_async, methods=["GET"])
    api.app.add_api_route("/probe-sync", probe_sync, methods=["GET"])

    with mock.patch.object(task_runner, "SUPERVISOR_COMMS", comms, create=True):
        thread = threading.Thread(target=task_thread)
        thread.start()
        with httpx2.Client(transport=api.transport, base_url="http://localhost") as client:
            assert client.get("/probe-async").status_code == 200
            assert client.get("/probe-sync").status_code == 200
        thread.join(5)
        seen["after"] = task_runner.get_supervisor_comms()

    assert seen == {"async route": None, "sync route": None, "task thread": comms, "after": comms}
