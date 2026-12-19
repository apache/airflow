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

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from types import SimpleNamespace
from typing import get_args
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import anyio
import jwt
import pytest
import svcs
from fastapi import APIRouter, FastAPI, Request, Security
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import select, update
from structlog.testing import capture_logs

from airflow.api_fastapi.auth.tokens import JWTGenerator, JWTValidator
from airflow.api_fastapi.execution_api import security
from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI, lifespan
from airflow.api_fastapi.execution_api.datamodels.token import (
    DagParseClaims,
    DagParseToken,
    DagProcessorClaims,
    DagProcessorSessionClaims,
    DagProcessorSessionToken,
    DagProcessorToken,
    ExecutionClaims,
    ExecutionToken,
    TIClaims,
    TIToken,
    TokenScope,
)
from airflow.api_fastapi.execution_api.security import (
    ASSET_WATCHER_ID,
    DAG_BUNDLE_HEADER,
    DagInGrantedBundle,
    ExecutionAPIRoute,
    ExecutionOrProcessorSecretsToken,
    SelectedDagBundle,
    _jwt_bearer,
    get_team_name_dep,
    require_auth,
)
from airflow.jobs.job import Job, JobState
from airflow.models import DagModel
from airflow.models.asset import AssetActive, AssetModel
from airflow.models.callback import Callback, CallbackFetchMethod, ExecutorCallback
from airflow.models.connection import Connection
from airflow.models.connection_test import ConnectionTestRequest, ConnectionTestState
from airflow.models.dagbundle import DagBundleModel
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.taskinstance import LegacyTaskDataOwner, TaskInstance
from airflow.models.team import Team
from airflow.models.variable import Variable
from airflow.models.xcom import XComModel, XComModelV1, XComModelV2
from airflow.sdk.api.client import XComOperations
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.execution_time import request_handlers, task_runner
from airflow.sdk.execution_time.comms import DeleteXCom, GetXCom
from airflow.utils.state import CallbackState, TaskInstanceState

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_callbacks,
    clear_db_connections,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_jobs,
    clear_db_teams,
    clear_db_variables,
)

TOKEN_EXPIRY = datetime(2030, 1, 1, tzinfo=UTC).timestamp()
DAG_PROCESSOR_CLAIMS = DagProcessorClaims(dag_bundles=frozenset({"granted"}), job_id=1, exp=TOKEN_EXPIRY)
SESSION_SUB = "00000000-0000-0000-0000-000000000001"
JOB_ID = 4242
REGISTRATION_ID = UUID("00000000-0000-0000-0000-00000000000a")
OTHER_REGISTRATION_ID = UUID("00000000-0000-0000-0000-00000000000b")
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)


class TestTIClaims:
    def test_defaults_scope_and_retains_extra(self):
        claims = TIClaims(team="data")

        assert claims.scope == "execution"
        assert claims.team == "data"
        assert claims.exp is None

    def test_accepts_sub_as_extra_claim(self):
        claims = TIClaims(sub="not-a-uuid")

        assert claims.sub == "not-a-uuid"

    @pytest.mark.parametrize("scope", ["dag_processor_session", "dag_processor", "dag_parse"])
    def test_rejects_processor_scopes(self, scope):
        with pytest.raises(ValidationError):
            TIClaims.model_validate(
                {
                    "scope": scope,
                    "dag_bundles": ["granted"],
                    "job_id": JOB_ID,
                    "session_id": SESSION_SUB,
                    "relative_fileloc": "dag.py",
                }
            )

    def test_task_token_rejects_processor_claims(self):
        with pytest.raises(ValidationError):
            TIToken.model_validate({"id": SESSION_SUB, "claims": DAG_PROCESSOR_CLAIMS})


class TestExecutionClaims:
    @pytest.mark.parametrize(
        ("scope", "claims_type"),
        [
            ("execution", TIClaims),
            ("workload", TIClaims),
            ("callback", TIClaims),
            ("dag_processor_session", DagProcessorSessionClaims),
            ("dag_processor", DagProcessorClaims),
            ("dag_parse", DagParseClaims),
        ],
    )
    def test_selects_claims_by_scope(self, scope, claims_type):
        token = ExecutionToken.model_validate(
            {
                "id": SESSION_SUB,
                "claims": {
                    "scope": scope,
                    "exp": TOKEN_EXPIRY,
                    "dag_bundles": ["granted"],
                    "job_id": JOB_ID,
                    "session_id": SESSION_SUB,
                    "relative_fileloc": "dag.py",
                },
            }
        )

        assert type(token.claims) is claims_type

    @pytest.mark.parametrize("scope", ["dag_processor_session", "dag_processor", "dag_parse"])
    @pytest.mark.parametrize("dag_bundles", [None, [], [""]])
    def test_dag_processor_scopes_require_a_bundle_grant(self, scope, dag_bundles):
        with pytest.raises(ValidationError):
            ExecutionToken.model_validate(
                {
                    "id": SESSION_SUB,
                    "claims": {
                        "scope": scope,
                        "exp": TOKEN_EXPIRY,
                        "dag_bundles": dag_bundles,
                        "job_id": JOB_ID,
                        "session_id": SESSION_SUB,
                        "relative_fileloc": "dag.py",
                    },
                }
            )

    def test_dag_processor_scope_requires_a_job(self):
        with pytest.raises(ValidationError, match="job_id"):
            DagProcessorClaims.model_validate({"dag_bundles": ["a"], "exp": TOKEN_EXPIRY})

    def test_dag_processor_scopes_keep_their_claims(self):
        claims = DagProcessorClaims.model_validate(
            {"scope": "dag_processor", "dag_bundles": ["a", "b", "a"], "job_id": 7, "exp": TOKEN_EXPIRY}
        )

        assert (claims.dag_bundles, claims.job_id) == (frozenset({"a", "b"}), 7)

    @pytest.mark.parametrize("scope", ["dag_processor_session", "dag_processor", "dag_parse"])
    @pytest.mark.parametrize("expiry", [{}, {"exp": None}], ids=["missing", "null"])
    def test_processor_credentials_require_expiry(self, scope, expiry):
        with pytest.raises(ValidationError, match="exp"):
            ExecutionToken.model_validate(
                {
                    "id": SESSION_SUB,
                    "claims": {
                        "scope": scope,
                        "dag_bundles": ["granted"],
                        "job_id": JOB_ID,
                        "session_id": SESSION_SUB,
                        "relative_fileloc": "dag.py",
                        **expiry,
                    },
                }
            )


class TestExecutionAPIRoute:
    """Unit tests for ExecutionAPIRoute precomputing allowed_token_types from Security scopes."""

    def test_defaults_to_execution_only(self):
        route = ExecutionAPIRoute(
            path="/test",
            endpoint=lambda: None,
            dependencies=[Security(require_auth)],
        )
        assert route.allowed_token_types == frozenset({"execution"})

    def test_extracts_token_scopes(self):
        route = ExecutionAPIRoute(
            path="/test",
            endpoint=lambda: None,
            dependencies=[
                Security(require_auth),
                Security(require_auth, scopes=["token:execution", "token:workload"]),
            ],
        )
        assert route.allowed_token_types == frozenset({"execution", "workload"})

    def test_ignores_non_token_scopes(self):
        route = ExecutionAPIRoute(
            path="/test",
            endpoint=lambda: None,
            dependencies=[
                Security(require_auth, scopes=["ti:self", "token:execution"]),
            ],
        )
        assert route.allowed_token_types == frozenset({"execution"})

    def test_extracts_callback_token_scope(self):
        route = ExecutionAPIRoute(
            path="/test",
            endpoint=lambda: None,
            dependencies=[
                Security(require_auth, scopes=["cb:self", "token:callback"]),
            ],
        )
        assert route.allowed_token_types == frozenset({"callback"})

    def test_rejects_invalid_token_types(self):
        with pytest.raises(ValueError, match="Invalid token types"):
            ExecutionAPIRoute(
                path="/test",
                endpoint=lambda: None,
                dependencies=[
                    Security(require_auth, scopes=["token:bogus"]),
                ],
            )


class TestTokenTypeScopeEnforcement:
    """End-to-end: ExecutionAPIRoute + require_auth enforce token types via Security scopes."""

    @pytest.fixture
    def token_type_app(self):
        """
        Mirrors the real router structure: an authenticated_router with Security(require_auth),
        a child ti_id_router with ExecutionAPIRoute and ti:self, and a specific endpoint on that
        router opting in to workload tokens via endpoint-level Security scopes.
        """
        app = FastAPI()

        authenticated_router = APIRouter(dependencies=[Security(require_auth)])
        ti_id_router = APIRouter(
            route_class=ExecutionAPIRoute,
            dependencies=[Security(require_auth, scopes=["ti:self"])],
        )

        @ti_id_router.get("/{task_instance_id}/state")
        def default_endpoint(task_instance_id: str):
            return {"ok": True}

        @ti_id_router.get(
            "/{task_instance_id}/run",
            dependencies=[Security(require_auth, scopes=["token:execution", "token:workload"])],
        )
        def workload_endpoint(task_instance_id: str):
            return {"ok": True}

        authenticated_router.include_router(ti_id_router, prefix="/task-instances")
        app.include_router(authenticated_router)

        return app

    TI_ID = "00000000-0000-0000-0000-000000000001"

    def _override_jwt(self, app, scope: TokenScope):
        ti_id = self.TI_ID

        async def mock_jwt(request: Request):
            return ExecutionToken.model_validate({"id": ti_id, "claims": {"scope": scope}})

        app.dependency_overrides[_jwt_bearer] = mock_jwt

    def test_workload_token_rejected_on_default_route(self, token_type_app):
        self._override_jwt(token_type_app, "workload")
        client = TestClient(token_type_app)

        resp = client.get(f"/task-instances/{self.TI_ID}/state", headers={"Authorization": "Bearer fake"})
        assert resp.status_code == 403
        assert "Token type 'workload' not allowed" in resp.json()["detail"]

    def test_workload_token_accepted_on_opted_in_route(self, token_type_app):
        self._override_jwt(token_type_app, "workload")
        client = TestClient(token_type_app)

        resp = client.get(f"/task-instances/{self.TI_ID}/run", headers={"Authorization": "Bearer fake"})
        assert resp.status_code == 200

    def test_execution_token_accepted_on_both_routes(self, token_type_app):
        self._override_jwt(token_type_app, "execution")
        client = TestClient(token_type_app)

        state = client.get(f"/task-instances/{self.TI_ID}/state", headers={"Authorization": "Bearer fake"})
        run = client.get(f"/task-instances/{self.TI_ID}/run", headers={"Authorization": "Bearer fake"})
        assert state.status_code == 200
        assert run.status_code == 200


class TestJWTBearer:
    @pytest.fixture
    def app(self):
        app = FastAPI()
        app.state.svcs_registry = svcs.Registry()
        router = APIRouter(route_class=ExecutionAPIRoute)

        @router.get(
            "/protected",
            dependencies=[
                Security(require_auth, scopes=["token:execution", "token:workload", "token:callback"])
            ],
        )
        def protected(token: TIToken = security.CurrentTIToken):
            return {
                "id": str(token.id),
                "token_type": type(token).__name__,
                "claims_type": type(token.claims).__name__,
            }

        @router.get(
            "/principal",
            dependencies=[
                Security(
                    require_auth,
                    scopes=[
                        *[f"token:{scope}" for scope in get_args(TokenScope)],
                        security.JOB_UNCHECKED_SCOPE,
                    ],
                )
            ],
        )
        def principal(token: ExecutionToken = security.CurrentExecutionToken):
            return {"token_type": type(token).__name__, "claims_type": type(token.claims).__name__}

        app.include_router(router)
        return app

    @pytest.mark.parametrize("scope", [pytest.param(None, id="legacy"), "execution", "workload", "callback"])
    def test_task_token_dependency_returns_task_token(self, app, scope):
        validator = MagicMock(spec=JWTValidator)
        claims = {"sub": SESSION_SUB}
        if scope is not None:
            claims["scope"] = scope
        validator.avalidated_claims.return_value = claims
        app.state.svcs_registry.register_value(JWTValidator, validator)

        response = TestClient(app).get("/protected", headers={"Authorization": "Bearer task-token"})

        assert response.status_code == 200
        assert response.json() == {"id": SESSION_SUB, "token_type": "TIToken", "claims_type": "TIClaims"}

    @pytest.mark.parametrize(
        ("scope", "token_type", "claims_type"),
        [
            ("dag_processor_session", "DagProcessorSessionToken", "DagProcessorSessionClaims"),
            ("dag_processor", "DagProcessorToken", "DagProcessorClaims"),
            ("dag_parse", "DagParseToken", "DagParseClaims"),
        ],
    )
    def test_processor_token_construction(self, app, scope, token_type, claims_type):
        validator = MagicMock(spec=JWTValidator)
        validator.avalidated_claims.return_value = {
            "sub": SESSION_SUB,
            "scope": scope,
            "exp": TOKEN_EXPIRY,
            "dag_bundles": ["granted"],
            "job_id": JOB_ID,
            "session_id": SESSION_SUB,
            "relative_fileloc": "dag.py",
        }
        app.state.svcs_registry.register_value(JWTValidator, validator)

        response = TestClient(app).get("/principal", headers={"Authorization": "Bearer processor-token"})

        assert response.status_code == 200
        assert response.json() == {"token_type": token_type, "claims_type": claims_type}

    @pytest.mark.parametrize(
        "scope",
        [
            pytest.param("unknown", id="unknown"),
            pytest.param(None, id="null"),
            pytest.param(["execution"], id="list"),
            pytest.param({"scope": "execution"}, id="dict"),
        ],
    )
    def test_invalid_scope_returns_forbidden(self, app, scope):
        validator = MagicMock(spec=JWTValidator)
        validator.avalidated_claims.return_value = {"sub": SESSION_SUB, "scope": scope}
        app.state.svcs_registry.register_value(JWTValidator, validator)

        response = TestClient(app).get("/principal", headers={"Authorization": "Bearer invalid-scope-token"})

        assert response.status_code == 403
        assert response.json()["detail"].startswith("Invalid auth token:")

    @pytest.mark.parametrize(
        "bearer_credential",
        [
            pytest.param("eyJ.invalid.jwt", id="jwt-looking-token"),
            pytest.param("opaque-token-value", id="opaque-token"),
        ],
    )
    def test_validation_failure_does_not_log_supplied_credential(self, app, bearer_credential):
        validator = MagicMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = ValueError("invalid token")
        app.state.svcs_registry.register_value(JWTValidator, validator)
        client = TestClient(app)

        with capture_logs() as logs:
            response = client.get(
                "/protected",
                headers={"Authorization": f"Bearer {bearer_credential}"},
            )

        assert response.status_code == 403
        assert response.json() == {"detail": "Invalid auth token"}
        validator.avalidated_claims.assert_awaited_once_with(bearer_credential, {})
        assert any(log["event"] == "Failed to validate JWT" for log in logs)
        assert bearer_credential not in repr(logs)
        assert "invalid token" not in response.text


class TestTypedTokenDependencies:
    @pytest.mark.parametrize(
        ("dependency", "allowed_scopes"),
        [
            (security.CurrentTIToken, {"execution", "workload", "callback"}),
            (security.CurrentDagProcessorSessionToken, {"dag_processor_session"}),
            (security.CurrentDagProcessorToken, {"dag_processor"}),
        ],
    )
    @pytest.mark.parametrize(
        ("token_type", "scope"),
        [
            (TIToken, "execution"),
            (TIToken, "workload"),
            (TIToken, "callback"),
            (DagProcessorSessionToken, "dag_processor_session"),
            (DagProcessorToken, "dag_processor"),
            (ExecutionToken, "dag_parse"),
        ],
    )
    def test_dependency_enforces_its_principal_type(self, dependency, allowed_scopes, token_type, scope):
        app = FastAPI()
        principal = token_type.model_validate(
            {
                "id": SESSION_SUB,
                "claims": {
                    "scope": scope,
                    "exp": TOKEN_EXPIRY,
                    "dag_bundles": ["granted"],
                    "job_id": JOB_ID,
                    "session_id": SESSION_SUB,
                    "relative_fileloc": "dag.py",
                },
            }
        )
        app.dependency_overrides[require_auth] = lambda: principal

        @app.get("/protected")
        def protected(token: ExecutionToken = dependency):
            return {"id": str(token.id)}

        response = TestClient(app).get("/protected")

        assert response.status_code == (200 if scope in allowed_scopes else 403)
        if scope in allowed_scopes:
            assert response.json() == {"id": SESSION_SUB}


class TestTiSelfScopeEnforcement:
    """Routes with the ``ti:self`` scope reject mismatched JWT subjects."""

    PATH_TI_ID = "00000000-0000-0000-0000-000000000001"
    OTHER_TI_ID = "00000000-0000-0000-0000-000000000002"

    @pytest.fixture
    def app(self):
        """One router enforces ti:self, another doesn't — to confirm enforcement is opt-in."""
        app = FastAPI()

        authenticated_router = APIRouter(dependencies=[Security(require_auth)])
        ti_self_router = APIRouter(dependencies=[Security(require_auth, scopes=["ti:self"])])

        @ti_self_router.get("/{task_instance_id}/state")
        def state_endpoint(task_instance_id: str):
            return {"ok": True}

        @authenticated_router.get("/no-scope/{task_instance_id}")
        def no_scope_endpoint(task_instance_id: str):
            return {"ok": True}

        authenticated_router.include_router(ti_self_router, prefix="/ti")
        app.include_router(authenticated_router)
        return app

    def _override_jwt(self, app: FastAPI, token_ti_id: UUID):
        async def mock_jwt(request: Request):
            return TIToken(id=token_ti_id, claims=TIClaims(scope="execution"))

        app.dependency_overrides[_jwt_bearer] = mock_jwt

    def test_matching_subject_is_accepted(self, app):
        self._override_jwt(app, self.PATH_TI_ID)
        client = TestClient(app)

        resp = client.get(
            f"/ti/{self.PATH_TI_ID}/state",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 200

    def test_mismatched_subject_is_rejected(self, app):
        """A task cannot read or write another task's resources."""
        self._override_jwt(app, self.OTHER_TI_ID)
        client = TestClient(app)

        resp = client.get(
            f"/ti/{self.PATH_TI_ID}/state",
            headers={"Authorization": "Bearer fake"},
        )

        assert resp.status_code == 403
        assert "does not match" in resp.json()["detail"]


class TestGetTeamNameDep:
    """Tests for get_team_name_dep avoiding unnecessary async sessions."""

    @pytest.mark.asyncio
    async def test_returns_none_without_session_when_multi_team_disabled(self):
        """When multi_team=False, no async session should be created."""
        token = MagicMock(spec=TIToken)

        with (
            patch("airflow.configuration.conf.getboolean", return_value=False),
            patch("airflow.utils.session.create_session_async") as mock_create_session,
        ):
            result = await get_team_name_dep(token=token)

        assert result is None
        mock_create_session.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.usefixtures("async_db_engine")
    @pytest.mark.parametrize("scope", ["dag_processor", "dag_parse"])
    async def test_dag_processor_token_resolves_the_team_of_its_bundle(self, session, scope):
        clear_db_dag_bundles()
        clear_db_teams()
        bundle = DagBundleModel(name="granted")
        bundle.teams.append(Team(name="team_a"))
        session.add(bundle)
        session.commit()
        token = {"dag_processor": DagProcessorToken, "dag_parse": DagParseToken}[scope].model_validate(
            {
                "id": UUID(int=2),
                "claims": {
                    "scope": scope,
                    "dag_bundles": ["granted"],
                    "job_id": 1,
                    "exp": TOKEN_EXPIRY,
                    "session_id": SESSION_SUB,
                    "relative_fileloc": "dag.py",
                },
            }
        )

        try:
            with conf_vars({("core", "multi_team"): "True"}):
                result = await get_team_name_dep(token=token, dag_bundle="granted")
        finally:
            clear_db_dag_bundles()
            clear_db_teams()

        assert result == "team_a"

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.usefixtures("async_db_engine")
    async def test_callback_token_resolves_the_team_of_its_bundle(self, session):
        clear_db_callbacks()
        clear_db_dag_bundles()
        clear_db_teams()
        bundle = DagBundleModel(name="callback_bundle")
        bundle.teams.append(Team(name="team_cb"))
        callback = ExecutorCallback(
            callback_def=SyncCallback("os.getpid", kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.bundle_name = "callback_bundle"
        session.add_all([bundle, callback])
        session.commit()
        token = TIToken(id=callback.id, claims=TIClaims(scope="execution"))

        try:
            with conf_vars({("core", "multi_team"): "True"}):
                result = await get_team_name_dep(token=token, dag_bundle=None)
        finally:
            clear_db_callbacks()
            clear_db_dag_bundles()
            clear_db_teams()

        assert result == "team_cb"


_TOKEN_TYPES: dict[type, type[ExecutionToken]] = {
    TIClaims: TIToken,
    DagProcessorSessionClaims: DagProcessorSessionToken,
    DagProcessorClaims: DagProcessorToken,
    DagParseClaims: DagParseToken,
}


def _build_client(app: FastAPI, claims: ExecutionClaims) -> TestClient:
    async def mock_jwt(request: Request):
        return _TOKEN_TYPES[type(claims)](id=UUID(int=1), claims=claims)

    app.dependency_overrides[_jwt_bearer] = mock_jwt
    return TestClient(app, headers={"Authorization": "Bearer fake"})


@patch("airflow.api_fastapi.execution_api.security._require_open_dag_processor_job", autospec=True)
class TestGetSelectedDagBundle:
    @pytest.fixture
    def app(self):
        app = FastAPI()
        router = APIRouter(route_class=ExecutionAPIRoute, dependencies=[Security(require_auth)])

        @router.get("/selected", dependencies=[ExecutionOrProcessorSecretsToken])
        def endpoint(dag_bundle=SelectedDagBundle):
            return {"dag_bundle": dag_bundle}

        app.include_router(router)
        return app

    @pytest.mark.parametrize(
        ("claims", "headers", "expected_status", "expected_body"),
        [
            pytest.param(
                TIClaims(scope="execution"),
                {DAG_BUNDLE_HEADER: "granted"},
                200,
                {"dag_bundle": None},
                id="execution-token-ignores-header",
            ),
            pytest.param(
                DAG_PROCESSOR_CLAIMS,
                {DAG_BUNDLE_HEADER: "granted"},
                200,
                {"dag_bundle": "granted"},
                id="granted-bundle",
            ),
            pytest.param(DAG_PROCESSOR_CLAIMS, {}, 400, None, id="missing-header"),
            pytest.param(
                DAG_PROCESSOR_CLAIMS, {DAG_BUNDLE_HEADER: "other"}, 403, None, id="ungranted-bundle"
            ),
        ],
    )
    def test_selected_bundle(self, _, app, claims, headers, expected_status, expected_body):
        response = _build_client(app, claims).get("/selected", headers=headers)

        assert response.status_code == expected_status
        if expected_body is not None:
            assert response.json() == expected_body

    def test_header_is_in_the_openapi_spec(self, _, app):
        parameters = app.openapi()["paths"]["/selected"]["get"]["parameters"]

        assert [(p["name"], p["in"], p["required"]) for p in parameters] == [
            (DAG_BUNDLE_HEADER, "header", False)
        ]


@pytest.fixture
def granted_and_other_dags(session):
    clear_db_dags()
    clear_db_dag_bundles()
    session.add_all([DagBundleModel(name="granted"), DagBundleModel(name="other")])
    session.flush()
    session.add_all(
        [
            DagModel(dag_id="granted_dag", bundle_name="granted"),
            DagModel(dag_id="other_dag", bundle_name="other"),
        ]
    )
    session.commit()
    yield
    clear_db_dags()
    clear_db_dag_bundles()


@pytest.mark.db_test
@pytest.mark.usefixtures("granted_and_other_dags", "async_db_engine")
@patch("airflow.api_fastapi.execution_api.security._require_open_dag_processor_job", autospec=True)
class TestRequireDagInGrantedBundle:
    @pytest.fixture
    def app(self):
        app = FastAPI()
        router = APIRouter(route_class=ExecutionAPIRoute, dependencies=[Security(require_auth)])

        @router.get("/dags/{dag_id}", dependencies=[ExecutionOrProcessorSecretsToken, DagInGrantedBundle])
        def by_path(dag_id: str):
            return {"ok": True}

        @router.get("/dags", dependencies=[ExecutionOrProcessorSecretsToken, DagInGrantedBundle])
        def by_query(dag_id: str | None = None):
            return {"ok": True}

        app.include_router(router)
        return app

    @pytest.mark.parametrize(
        ("url", "expected_status"),
        [
            pytest.param("/dags/granted_dag", 200, id="path-dag-in-granted-bundle"),
            pytest.param("/dags?dag_id=granted_dag", 200, id="query-dag-in-granted-bundle"),
            pytest.param("/dags/other_dag", 403, id="dag-in-other-bundle"),
            pytest.param("/dags/missing_dag", 200, id="dag-without-model-row"),
            pytest.param("/dags", 403, id="no-dag"),
        ],
    )
    def test_dag_processor_token(self, _, app, url, expected_status):
        response = _build_client(app, DAG_PROCESSOR_CLAIMS).get(url)

        assert response.status_code == expected_status

    def test_execution_token_is_not_limited_to_bundles(self, _, app):
        response = _build_client(app, TIClaims(scope="execution")).get("/dags/other_dag")

        assert response.status_code == 200


@pytest.mark.db_test
@pytest.mark.usefixtures("granted_and_other_dags")
class TestDagProcessorTokenOverHTTP:
    """Signed Dag processor tokens against the real Execution API routes."""

    SECRET = "dag-processor-test-secret"
    AUDIENCE = "urn:airflow.apache.org:task"

    @pytest.fixture(autouse=True)
    def real_jwt_signing(self, exec_app):
        exec_app.dependency_overrides.pop(require_auth, None)
        lifespan.registry.register_value(
            JWTValidator, JWTValidator(secret_key=self.SECRET, audience=self.AUDIENCE)
        )
        lifespan.registry.register_value(
            JWTGenerator, JWTGenerator(secret_key=self.SECRET, audience=self.AUDIENCE, valid_for=300)
        )

    @pytest.fixture(autouse=True)
    def variable(self):
        clear_db_variables()
        Variable.set(key="key1", value="value1")
        yield
        clear_db_variables()

    @pytest.fixture(autouse=True)
    def clean_jobs(self):
        clear_db_jobs()
        yield
        clear_db_jobs()

    @pytest.fixture
    def open_job(self, session):
        job = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
        job.id = JOB_ID
        job.session_id = UUID(SESSION_SUB)
        session.add(job)
        session.commit()

    def _generate_token(self, *, secret: str = SECRET, valid_for: float = 300, **claims) -> str:
        generator = JWTGenerator(secret_key=secret, audience=self.AUDIENCE, valid_for=valid_for)
        return generator.generate({"sub": SESSION_SUB, **claims})

    def _generate_job_token(self, **kwargs) -> str:
        return self._generate_token(scope="dag_processor", dag_bundles=["granted"], job_id=JOB_ID, **kwargs)

    def _exchange_parse_token(self, client, **body):
        return client.post(
            f"/execution/jobs/{JOB_ID}/parse-token",
            headers={"Authorization": f"Bearer {self._generate_job_token(valid_for=30)}"},
            json={
                "attempt_id": str(REGISTRATION_ID),
                "bundle_name": "granted",
                "relative_fileloc": "folder/dag.py",
                **body,
            },
        )

    @pytest.mark.usefixtures("open_job")
    def test_exchange_binds_identity_and_expiry_to_the_file_and_job(self, client):
        response = self._exchange_parse_token(client)

        assert response.status_code == 200, response.text
        claims = jwt.decode(
            response.json()["token"], self.SECRET, algorithms=["HS512"], audience=self.AUDIENCE
        )
        assert claims["sub"] == str(REGISTRATION_ID)
        assert claims["session_id"] == SESSION_SUB
        assert claims["job_id"] == JOB_ID
        assert claims["scope"] == "dag_parse"
        assert claims["dag_bundles"] == ["granted"]
        assert claims["relative_fileloc"] == "folder/dag.py"
        assert 0 < claims["exp"] - claims["iat"] <= 30
        assert response.json()["expires_in"] == claims["exp"] - claims["iat"]

    @pytest.mark.parametrize(
        ("body", "status"),
        [
            ({"bundle_name": "other"}, 403),
            ({"relative_fileloc": ""}, 422),
            ({"relative_fileloc": "/absolute.py"}, 422),
            ({"relative_fileloc": "../outside.py"}, 422),
            ({"relative_fileloc": "nested/../outside.py"}, 422),
            ({"relative_fileloc": "nested//dag.py"}, 422),
            ({"relative_fileloc": "nested\\dag.py"}, 422),
            ({"relative_fileloc": "dag\x00.py"}, 422),
            ({"attempt_id": "not-a-uuid"}, 422),
        ],
    )
    @pytest.mark.usefixtures("open_job")
    def test_exchange_rejects_invalid_grants_and_file_identity(self, client, body, status):
        assert self._exchange_parse_token(client, **body).status_code == status

    @pytest.mark.parametrize(
        ("method", "path", "headers", "expected"),
        [
            ("GET", "/variables/key1", {}, 200),
            ("GET", "/variables/key1", {DAG_BUNDLE_HEADER: "granted"}, 200),
            ("GET", "/variables/key1", {DAG_BUNDLE_HEADER: "other"}, 403),
            ("GET", "/variables/keys", {}, 200),
            ("PUT", "/variables/key1", {}, 201),
            ("GET", "/task-instances/count?dag_id=granted_dag", {}, 200),
            ("GET", "/task-instances/previous/granted_dag/task", {}, 200),
            ("GET", "/xcoms/granted_dag/run/task/key", {}, 404),
            ("HEAD", "/xcoms/granted_dag/run/task/key", {}, 200),
            ("GET", "/xcoms/granted_dag/run/task/key/item/0", {}, 404),
            ("GET", "/xcoms/granted_dag/run/task/key/slice", {}, 200),
            ("GET", "/task-instances/count?dag_id=other_dag", {}, 403),
            ("POST", f"/jobs/{JOB_ID}/heartbeat", {}, 403),
            ("POST", f"/jobs/{JOB_ID}/complete", {}, 403),
            ("POST", f"/jobs/{JOB_ID}/parse-token", {}, 403),
            ("POST", "/jobs", {}, 403),
            ("POST", "/xcoms/granted_dag/run/task/key", {}, 403),
            ("GET", f"/task-instances/{SESSION_SUB}/previous-successful-dagrun", {}, 403),
        ],
    )
    @pytest.mark.usefixtures("open_job")
    def test_parsing_token_route_boundaries(self, client, method, path, headers, expected):
        exchanged = self._exchange_parse_token(client)
        assert exchanged.status_code == 200, exchanged.text

        response = client.request(
            method,
            f"/execution{path}",
            headers={"Authorization": f"Bearer {exchanged.json()['token']}", **headers},
            json={"value": "updated"},
        )

        assert response.status_code == expected, response.text
        assert "Refreshed-API-Token" not in response.headers

    @pytest.mark.usefixtures("open_job")
    def test_parsing_token_can_query_a_dag_before_its_first_parse(self, client):
        exchanged = self._exchange_parse_token(client)
        assert exchanged.status_code == 200, exchanged.text

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "missing_dag"},
            headers={"Authorization": f"Bearer {exchanged.json()['token']}"},
        )

        assert response.status_code == 200, response.text
        assert response.json() == 0

    @pytest.mark.parametrize("retirement", ["completed", "replaced"])
    @pytest.mark.usefixtures("open_job")
    def test_retiring_the_job_ends_parsing_credentials(self, client, session, retirement):
        token = self._exchange_parse_token(client).json()["token"]
        values = {"end_date": LONG_AGO} if retirement == "completed" else {"session_id": None}
        session.execute(update(Job).where(Job.id == JOB_ID).values(**values))
        session.commit()

        response = client.get("/execution/variables/key1", headers={"Authorization": f"Bearer {token}"})

        assert response.status_code == 403
        assert response.json()["detail"]["reason"] == "job_closed"
        assert self._exchange_parse_token(client).status_code == 403

    @pytest.mark.parametrize(
        "claims",
        [
            {"dag_bundles": ["granted", "other"]},
            {"dag_bundles": []},
            {"relative_fileloc": None},
            {"session_id": None},
            {"job_id": None},
            {"sub": "not-a-uuid"},
            {"valid_for": -60},
            {"secret": "wrong-signing-key"},
        ],
    )
    @pytest.mark.usefixtures("open_job")
    def test_malformed_or_expired_parsing_credentials_are_rejected(self, client, claims):
        token = self._generate_token(
            **{
                "sub": str(REGISTRATION_ID),
                "scope": "dag_parse",
                "dag_bundles": ["granted"],
                "relative_fileloc": "dag.py",
                "session_id": SESSION_SUB,
                "job_id": JOB_ID,
                **claims,
            }
        )

        response = client.get("/execution/variables/key1", headers={"Authorization": f"Bearer {token}"})

        assert response.status_code == 403, response.text

    def _register(self, client, registration_id: UUID):
        session_token = self._generate_token(scope="dag_processor_session", dag_bundles=["granted"])
        return client.post(
            "/execution/jobs",
            headers={"Authorization": f"Bearer {session_token}"},
            json={"registration_id": str(registration_id), "hostname": "processor-1"},
        )

    @staticmethod
    def _get_variable_status(client, token: str) -> int:
        headers = {"Authorization": f"Bearer {token}", DAG_BUNDLE_HEADER: "granted"}
        return client.get("/execution/variables/key1", headers=headers).status_code

    @pytest.mark.parametrize(
        ("method", "url", "headers", "expected_status"),
        [
            pytest.param("GET", "/variables/key1", {DAG_BUNDLE_HEADER: "granted"}, 200, id="granted-bundle"),
            pytest.param("GET", "/variables/key1", {DAG_BUNDLE_HEADER: "other"}, 403, id="forged-bundle"),
            pytest.param("GET", "/variables/key1", {}, 400, id="no-bundle"),
            pytest.param("GET", "/variables/keys", {DAG_BUNDLE_HEADER: "granted"}, 403, id="no-list"),
            pytest.param("PUT", "/variables/key1", {DAG_BUNDLE_HEADER: "granted"}, 403, id="no-write"),
            pytest.param("DELETE", "/variables/key1", {DAG_BUNDLE_HEADER: "granted"}, 403, id="no-delete"),
            pytest.param(
                "GET", "/task-instances/count?dag_id=granted_dag", {}, 403, id="requires-parsing-token"
            ),
            pytest.param("GET", "/task-instances/count?dag_id=other_dag", {}, 403, id="dag-in-other-bundle"),
            pytest.param("POST", "/xcoms/granted_dag/run/task/key", {}, 403, id="unsupported-write"),
            pytest.param(
                "GET",
                "/task-instances/00000000-0000-0000-0000-000000000001/previous-successful-dagrun",
                {},
                403,
                id="task-instance-route",
            ),
        ],
    )
    @pytest.mark.usefixtures("open_job")
    def test_route_matrix(self, client, method, url, headers, expected_status):
        token = self._generate_job_token()

        response = client.request(
            method, f"/execution{url}", headers={"Authorization": f"Bearer {token}", **headers}, json="value"
        )

        assert response.status_code == expected_status, response.text

    @pytest.mark.parametrize(
        "token_kwargs",
        [
            pytest.param({"scope": "dag_processor", "job_id": JOB_ID}, id="no-bundle-grant"),
            pytest.param({"scope": "dag_processor", "dag_bundles": ["granted"]}, id="no-job"),
            pytest.param(
                {"scope": "dag_processor", "dag_bundles": ["granted"], "job_id": JOB_ID, "secret": "other"},
                id="forged",
            ),
            pytest.param(
                {"scope": "dag_processor", "dag_bundles": ["granted"], "job_id": JOB_ID, "valid_for": -60},
                id="expired",
            ),
            pytest.param({"scope": "dag_processor_session", "dag_bundles": ["granted"]}, id="session-token"),
            pytest.param({"scope": "workload"}, id="wrong-token-type"),
        ],
    )
    @pytest.mark.usefixtures("open_job")
    def test_invalid_token_is_rejected(self, client, token_kwargs):
        token = self._generate_token(**token_kwargs)

        response = client.get(
            "/execution/variables/key1",
            headers={"Authorization": f"Bearer {token}", DAG_BUNDLE_HEADER: "granted"},
        )

        assert response.status_code == 403, response.text

    @pytest.mark.usefixtures("open_job")
    def test_expiring_token_is_not_reissued(self, client):
        token = self._generate_job_token(valid_for=30)

        response = client.get(
            "/execution/variables/key1",
            headers={"Authorization": f"Bearer {token}", DAG_BUNDLE_HEADER: "granted"},
        )

        assert response.status_code == 200, response.text
        assert "Refreshed-API-Token" not in response.headers

    def test_job_token_lasts_until_its_job_completes(self, client):
        registered = self._register(client, REGISTRATION_ID)
        assert registered.status_code == 201, registered.text
        job_token = registered.json()["token"]
        job_url = f"/execution/jobs/{registered.json()['job_id']}"
        auth = {"Authorization": f"Bearer {job_token}"}
        assert self._get_variable_status(client, job_token) == 200
        assert client.post(f"{job_url}/heartbeat", headers=auth).json() == {"state": "running"}

        completed = client.post(f"{job_url}/complete", headers=auth, json={"state": "success"})
        assert completed.status_code == 204, completed.text
        assert self._get_variable_status(client, job_token) == 403
        assert client.post(f"{job_url}/heartbeat", headers=auth).status_code == 403
        replayed = client.post(f"{job_url}/complete", headers=auth, json={"state": "success"})
        assert replayed.status_code == 204, replayed.text

        assert self._register(client, REGISTRATION_ID).status_code == 409
        restarted = self._register(client, OTHER_REGISTRATION_ID)
        assert restarted.status_code == 201, restarted.text
        assert self._get_variable_status(client, job_token) == 403
        assert self._get_variable_status(client, restarted.json()["token"]) == 200

    def test_replacing_a_stopped_job_ends_its_tokens(self, client, session):
        first = self._register(client, REGISTRATION_ID)
        assert first.status_code == 201, first.text
        self._mark_heartbeat_expired(session, first.json()["job_id"])

        second = self._register(client, OTHER_REGISTRATION_ID)

        assert second.status_code == 201, second.text
        closed = client.get(
            "/execution/variables/key1",
            headers={"Authorization": f"Bearer {first.json()['token']}", DAG_BUNDLE_HEADER: "granted"},
        )
        assert closed.status_code == 403
        assert closed.json()["detail"]["reason"] == "job_closed"
        assert self._get_variable_status(client, second.json()["token"]) == 200
        self._mark_heartbeat_expired(session, second.json()["job_id"])
        replaced_again = self._register(client, REGISTRATION_ID)
        assert replaced_again.status_code == 409
        assert replaced_again.json()["detail"]["reason"] == "registration_retired"

    @staticmethod
    def _mark_heartbeat_expired(session, job_id: int) -> None:
        session.execute(update(Job).where(Job.id == job_id).values(latest_heartbeat=LONG_AGO))
        session.commit()


@pytest.mark.db_test
class TestExecutionSubject:
    @pytest.fixture
    def sign(self, exec_app):
        exec_app.dependency_overrides.pop(require_auth)
        config = {
            "secret_key": "execution-subject-test-secret-key",
            "audience": "urn:airflow.apache.org:task",
        }
        lifespan.registry.register_value(JWTValidator, JWTValidator(**config))
        generator = JWTGenerator(**config, valid_for=300)
        lifespan.registry.register_value(JWTGenerator, generator)
        return generator.generate

    @pytest.fixture
    def shared_id(self, create_task_instance, session):
        ti = create_task_instance(state=TaskInstanceState.RUNNING)
        bundle = DagBundleModel(name="callback_bundle")
        bundle.teams.append(Team(name="callback_team"))
        callback = ExecutorCallback(
            callback_def=SyncCallback("os.getpid", kwargs={}), fetch_method=CallbackFetchMethod.IMPORT_PATH
        )
        callback.id = ti.id
        callback.bundle_name = bundle.name
        callback.state = CallbackState.QUEUED
        session.add_all([callback, bundle])
        session.commit()
        try:
            yield ti
        finally:
            session.rollback()
            clear_db_callbacks()
            clear_db_variables()
            clear_db_connections()
            clear_db_teams()
            session.delete(bundle)
            session.commit()

    @conf_vars({("core", "multi_team"): "True"})
    def test_callback_exchange_uses_callback_bundle(self, client, sign, shared_id, session, time_machine):
        ti = shared_id
        task_bundle = session.get(
            DagBundleModel, session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == ti.dag_id))
        )
        task_bundle.teams.append(Team(name="task_team"))
        session.commit()
        session.add(
            Connection(conn_id="shared", conn_type="http", host="callback", team_name="callback_team")
        )
        session.commit()
        Variable.set("shared", "callback", team_name="callback_team")
        Variable.set("fallback", "global")
        time_machine.move_to(1743451846, tick=False)
        token = sign({"sub": str(ti.id), "scope": "callback"})
        response = client.patch(
            f"/execution/callbacks/{ti.id}/run", headers={"Authorization": f"Bearer {token}"}
        )
        assert response.status_code == 204, response.text
        client.headers["Authorization"] = f"Bearer {response.headers['Refreshed-API-Token']}"
        time_machine.move_to(1743451846 + 275, tick=False)
        connection = client.get("/execution/connections/shared")
        assert connection.status_code == 200, connection.text
        assert connection.json()["host"] == "callback"
        client.headers["Authorization"] = f"Bearer {connection.headers['Refreshed-API-Token']}"
        path = "/execution/variables/shared"
        assert client.get(path).json()["value"] == "callback"
        assert client.put(path, json={"value": "changed"}).status_code == 201
        assert Variable.get("shared", team_name="callback_team") == "changed"
        assert client.delete(path).status_code == 204
        assert client.get(path).status_code == 404
        assert client.get("/execution/variables/fallback").json()["value"] == "global"

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize(
        ("sub_type", "expected"), [("task_instance", 404), (None, 403), ("unknown", 403)]
    )
    def test_teamless_task_does_not_inherit_callback_team(self, client, sign, shared_id, sub_type, expected):
        Variable.set("shared", "callback", team_name="callback_team")
        claims = {"sub": str(shared_id.id)}
        if sub_type is not None:
            claims["sub_type"] = sub_type
        token = sign(claims)
        response = client.get("/execution/variables/shared", headers={"Authorization": f"Bearer {token}"})
        assert response.status_code == expected

    @pytest.mark.parametrize(
        ("sub_type", "path"),
        [
            ("callback", "task-instances/{}/heartbeat"),
            ("task_instance", "callbacks/{}/state"),
        ],
    )
    def test_self_scope_checks_resource_type(self, client, sign, shared_id, sub_type, path):
        token = sign({"sub": str(shared_id.id), "sub_type": sub_type})
        response = client.request(
            "PUT" if sub_type == "callback" else "PATCH",
            "/execution/" + path.format(shared_id.id),
            headers={"Authorization": f"Bearer {token}"},
            json={"hostname": "test", "pid": 1} if sub_type == "callback" else {"state": "success"},
        )
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("sub_type", "other_table", "team"),
        [("task_instance", "callback", None), ("callback", "task_instance", "callback_team")],
    )
    def test_typed_lookup_queries_only_subject_table(self, shared_id, session, sub_type, other_table, team):
        token = TIToken(id=shared_id.id, claims=TIClaims(sub_type=sub_type))
        with assert_queries_count(1, session=session), capture_orm_selects(other_table) as unrelated:
            assert security.get_execution_team_name(token, session=session) == team
        assert not unrelated

    @pytest.mark.parametrize("sub_type", ["task_instance", "callback"])
    def test_missing_subject_cannot_borrow_liveness(self, client, sign, shared_id, session, sub_type):
        ti = shared_id
        path = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result"
        token = sign({"sub": str(ti.id), "sub_type": sub_type})
        session.delete(ti if sub_type == "task_instance" else session.get(Callback, ti.id))
        session.commit()
        client.headers["Authorization"] = f"Bearer {token}"
        assert client.post(path, json="value").status_code == 404
        with conf_vars({("core", "multi_team"): "True"}):
            assert client.put("/execution/variables/shared", json={"value": "value"}).status_code == 404

    @pytest.mark.parametrize(
        ("method", "path", "body"),
        [
            ("PUT", "task-instances/{ti.id}/heartbeat", {"hostname": "worker", "pid": 123}),
            ("GET", "task-instances/{ti.id}/previous-successful-dagrun", None),
            ("GET", "task-instances/previous/{ti.dag_id}/{ti.task_id}", None),
            ("PATCH", "callbacks/{ti.id}/state", {"state": "success"}),
            ("GET", "xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result", None),
            ("PUT", "store/asset/by-name/value?name=legacy_asset&key=result", {"value": "new"}),
        ],
    )
    def test_ambiguous_legacy_subject_is_forbidden(
        self, client, sign, shared_id, session, method, path, body
    ):
        ti = shared_id
        ti.hostname, ti.pid = "worker", 123
        session.get(Callback, ti.id).state = CallbackState.RUNNING
        session.add(XComModelV2(task_instance_id=ti.id, key="result", value="original"))
        asset = AssetModel(name="legacy_asset", uri="s3://legacy/asset", group="asset")
        session.add(asset)
        session.flush()
        session.add(AssetActive.for_asset(asset))
        session.commit()
        token = sign({"sub": str(ti.id), "scope": "execution"})
        try:
            response = client.request(
                method,
                "/execution/" + path.format(ti=ti),
                headers={"Authorization": f"Bearer {token}"},
                json=body,
            )
            assert response.status_code == 403, response.text
        finally:
            session.rollback()
            session.delete(asset)
            session.commit()

    @pytest.mark.parametrize("version", ["2026-06-30", "2027-02-28"])
    def test_legacy_xcom_write_requires_unique_subject_on_all_versions(
        self, client, sign, shared_id, session, version
    ):
        ti = shared_id
        token = sign({"sub": str(ti.id)})
        client.headers.update({"Authorization": f"Bearer {token}", "Airflow-API-Version": version})
        path = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result"
        with assert_queries_count(1):
            assert client.post(path, json="new").status_code == 403
        session.delete(session.get(Callback, ti.id))
        session.commit()
        assert client.post(path, json="new").status_code == 201

    def test_legacy_callback_can_report_state_without_matching_task(self, client, sign, shared_id, session):
        callback_id = shared_id.id
        session.get(Callback, callback_id).state = CallbackState.RUNNING
        session.delete(shared_id)
        session.commit()
        token = sign({"sub": str(callback_id), "scope": "execution"})
        response = client.patch(
            f"/execution/callbacks/{callback_id}/state",
            headers={"Authorization": f"Bearer {token}"},
            json={"state": "success"},
        )
        assert response.status_code == 204, response.text

    @pytest.mark.parametrize(("typed", "queries"), [(False, 2), (True, 1)])
    def test_heartbeat_checks_only_legacy_subjects_once(
        self, client, sign, create_task_instance, session, typed, queries
    ):
        ti = create_task_instance(state=TaskInstanceState.RUNNING, hostname="worker", pid=123)
        session.commit()
        claims = {"sub": str(ti.id)}
        if typed:
            claims["sub_type"] = "task_instance"
        token = sign(claims)
        url = f"/execution/task-instances/{ti.id}/heartbeat"
        with assert_queries_count(queries):
            response = client.put(
                url, headers={"Authorization": f"Bearer {token}"}, json={"hostname": "worker", "pid": 123}
            )
        assert response.status_code == 204, response.text

    def test_archived_task_still_makes_legacy_callback_ambiguous(self, client, sign, shared_id, session):
        ti = shared_id
        session.get(Callback, ti.id).state = CallbackState.RUNNING
        ti.prepare_db_for_next_try(session)
        session.commit()
        token = sign({"sub": str(ti.id)})
        response = client.patch(
            f"/execution/callbacks/{ti.id}/state",
            headers={"Authorization": f"Bearer {token}"},
            json={"state": "success"},
        )
        assert response.status_code == 403, response.text

    def test_callback_does_not_inherit_archived_attempt(self, client, sign, shared_id, session):
        ti = shared_id
        ti.prepare_db_for_next_try(session)
        session.commit()
        token = sign({"sub": str(ti.id), "sub_type": "callback"})
        client.headers["Authorization"] = f"Bearer {token}"
        path = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result"
        assert client.post(path, json="value").status_code == 201
        assert client.get(path).json()["value"] == "value"
        assert XComModelV2.get_for_attempt(ti.id, "result", session=session) is None


@pytest.mark.db_test
class TestAttemptLiveness:
    @pytest.fixture
    def caller(self, client, exec_app, monkeypatch, create_task_instance, session):
        ti = create_task_instance(state=TaskInstanceState.RUNNING)
        session.commit()
        token = TIToken(id=ti.id, claims=TIClaims())

        async def authenticated_token():
            return token

        monkeypatch.delitem(exec_app.dependency_overrides, require_auth)
        monkeypatch.setitem(exec_app.dependency_overrides, _jwt_bearer, authenticated_token)
        return ti, token

    @pytest.mark.parametrize("archival", ["retry", "delete"])
    def test_archived_attempt_cannot_replace_or_delete_xcom(self, client, caller, session, archival):
        ti, token = caller
        path = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result"
        assert client.post(path, json="original").status_code == 201
        old_id = ti.id
        if archival == "retry":
            successor = ti.prepare_db_for_next_try(session)
            successor.state = TaskInstanceState.UP_FOR_RETRY
        else:
            session.delete(ti)
        session.commit()

        expected_status = 410 if archival == "retry" else 404
        assert client.post(path, json="stale").status_code == expected_status
        assert client.delete(path).status_code == expected_status

        if archival == "retry":
            assert (
                session.scalar(
                    select(TaskInstance.id)
                    .where(TaskInstance.id == old_id, TaskInstance.working_set.is_(None))
                    .execution_options(include_all_attempts=True)
                )
                == old_id
            )
            assert client.get(path).status_code == 410
            token.id = successor.id
            assert client.post(path, json="replacement").status_code == 201
            token.id = old_id
            assert client.delete(path).status_code == 410
            assert client.get(path).status_code == 410

    @pytest.mark.parametrize("identity", ["unknown", "asset-watcher"])
    def test_non_ti_identity_cannot_write_xcom(self, client, caller, session, identity):
        ti, token = caller
        token.id = ASSET_WATCHER_ID if identity == "asset-watcher" else uuid4()
        path = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/result"

        assert client.post(path, json="unowned").status_code == 404
        assert session.scalar(select(XComModel).where(XComModel.dag_id == ti.dag_id)) is None

    @pytest.mark.parametrize("identity", ["unknown", "archived"])
    def test_non_ti_identity_can_write_variables(self, client, caller, session, identity):
        ti, token = caller
        if identity == "archived":
            ti.prepare_db_for_next_try(session)
            session.commit()
        else:
            token.id = uuid4()
        key = f"attempt-liveness-{uuid4()}"
        try:
            assert client.put(f"/execution/variables/{key}", json={"value": "unowned"}).status_code == 201
            assert Variable.get(key) == "unowned"
            assert client.delete(f"/execution/variables/{key}").status_code == 204
            with pytest.raises(KeyError):
                Variable.get(key)
        finally:
            Variable.delete(key)

    def test_archived_attempt_writes_variable_to_its_team(self, client, caller, session):
        ti, _ = caller
        bundle_name = session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == ti.dag_id))
        bundle = session.get(DagBundleModel, bundle_name)
        bundle.teams.append(Team(name="team_a"))
        ti.prepare_db_for_next_try(session)
        session.commit()
        key = f"attempt-liveness-{uuid4()}"
        try:
            with conf_vars({("core", "multi_team"): "True"}):
                response = client.put(f"/execution/variables/{key}", json={"value": "zombie"})
            assert response.status_code == 201
            assert session.scalar(select(Variable.team_name).where(Variable.key == key)) == "team_a"
        finally:
            Variable.delete(key)
            clear_db_teams()

    ARCHIVED_ROUTES = [
        ("put", "/execution/store/ti/{ti_id}/key", {"value": "stale"}),
        ("delete", "/execution/store/ti/{ti_id}/key", None),
        ("delete", "/execution/store/ti/{ti_id}", None),
        ("put", "/execution/task-instances/{ti_id}/rtif", {}),
        ("post", "/execution/hitlDetails/{ti_id}", {}),
        ("patch", "/execution/hitlDetails/{ti_id}", {}),
        ("put", "/execution/store/asset/by-name/value?name=asset&key=k", {"value": "stale"}),
        ("delete", "/execution/store/asset/by-name/clear?name=asset", None),
        ("post", "/execution/dag-runs/target/run", {}),
        ("post", "/execution/dag-runs/target/run/clear", None),
        ("post", "/execution/xcoms/{dag_id}/{run_id}/{task_id}/key", "late"),
    ]

    @pytest.mark.parametrize(
        ("method", "path", "body"),
        [pytest.param(*route, id=f"{route[0]}:{route[1]}") for route in ARCHIVED_ROUTES],
    )
    def test_archived_attempt_rejected_before_mutation(self, client, caller, session, method, path, body):
        ti, token = caller
        path = path.format(ti_id=token.id, dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id)
        ti.prepare_db_for_next_try(session)
        session.commit()

        response = client.request(method, path, json=body)

        assert response.status_code == 410, response.text

    def test_callback_execution_token_can_write_xcom(self, client, caller, session):
        ti, token = caller
        callback = Callback()
        callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        callback.state = CallbackState.QUEUED
        session.add(callback)
        session.commit()
        token.id = callback.id
        token.claims.scope = "callback"
        try:
            response = client.patch(f"/execution/callbacks/{callback.id}/run")
            assert response.status_code == 204
            claims = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
            token.id = UUID(claims["sub"])
            token.claims = TIClaims(**claims)

            response = client.post(
                f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/key", json="callback"
            )
            assert response.status_code == 201, response.text
        finally:
            session.delete(callback)
            session.commit()

    def test_connection_test_workload_keeps_its_own_lifecycle(self, client, caller, session):
        _, token = caller
        connection_test = ConnectionTestRequest(connection_id="liveness", conn_type="http")
        connection_test.state = ConnectionTestState.QUEUED
        session.add(connection_test)
        session.commit()
        token.id = connection_test.id
        token.claims.scope = "workload"
        try:
            assert client.get(f"/execution/connection-tests/{token.id}/connection").status_code == 200
            response = client.patch(
                f"/execution/connection-tests/{token.id}", json={"state": "success", "result_message": "ok"}
            )
            assert response.status_code == 204
            session.refresh(connection_test)
            assert connection_test.state == ConnectionTestState.SUCCESS
        finally:
            session.delete(connection_test)
            session.commit()

    def test_trusted_in_process_caller_without_ti_can_write(self, caller, session):
        ti, _ = caller
        with TestClient(InProcessExecutionAPI().app) as client:
            response = client.post(f"/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/key", json="watcher")
        assert response.status_code == 201, response.text
        assert XComModelV2.get_for_attempt(ti.id, "key", session=session).value == "watcher"

    @pytest.mark.parametrize("delete_rejected", [False, True], ids=["accepted", "archived-token-rejected"])
    def test_trusted_in_process_xcom_uses_current_owner_without_attempt_token(
        self, caller, create_task_instance, session, monkeypatch, delete_rejected
    ):
        archived, _ = caller
        XComModel.set_for_attempt(
            task_instance_id=archived.id, key="key", value="archived", serialize=False, session=session
        )
        current = archived.prepare_db_for_next_try(session)
        other = create_task_instance(dag_id="other_dag", task_id="other_task")
        session.commit()
        path = f"/xcoms/{archived.dag_id}/{archived.run_id}/{archived.task_id}/key"

        with TestClient(InProcessExecutionAPI().app) as client:
            other_attempt = {"X-Airflow-In-Process-Attempt-Id": str(other.id)}
            assert client.post(path, json="other", headers=other_attempt).status_code == 201
            assert client.delete(path, headers=other_attempt).status_code == 200
            archived_header = {"X-Airflow-In-Process-Attempt-Id": str(archived.id)}
            assert client.post(path, json="stale", headers=archived_header).status_code == 410
            assert client.delete(path, headers=archived_header).status_code == 410
            assert client.post(path, json="current").status_code == 201
            session.expire_all()
            assert XComModelV2.get_for_attempt(current.id, "key", session=session).value == "current"

            class APITransport:
                def get(self, path, *, params):
                    response = client.get(f"/{path}", params=params)
                    response.raise_for_status()
                    return response

                def delete(self, path, *, params):
                    headers = (
                        {"X-Airflow-In-Process-Attempt-Id": str(archived.id)} if delete_rejected else None
                    )
                    response = client.delete(f"/{path}", params=params, headers=headers)
                    if response.status_code != 200:
                        raise RuntimeError(f"DELETE rejected: {response.status_code}")
                    return response

            api = SimpleNamespace(xcoms=XComOperations(APITransport()))

            class InlineComms:
                def send(self, message):
                    if isinstance(message, GetXCom):
                        return request_handlers.handle_get_xcom(api, message)[0]
                    if isinstance(message, DeleteXCom):
                        return request_handlers.handle_delete_xcom(api, message)[0]
                    raise AssertionError(type(message))

            monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", InlineComms(), raising=False)
            with patch.object(BaseXCom, "purge", autospec=True) as purge:
                kwargs = {
                    "key": "key",
                    "dag_id": archived.dag_id,
                    "run_id": archived.run_id,
                    "task_id": archived.task_id,
                    "map_index": archived.map_index,
                }
                if delete_rejected:
                    with pytest.raises(RuntimeError, match="DELETE rejected: 410"):
                        BaseXCom.delete(**kwargs)
                    purge.assert_not_called()
                else:
                    BaseXCom.delete(**kwargs)
                    assert purge.call_args.args[0].value == "current"

        session.expire_all()
        current_row = XComModelV2.get_for_attempt(current.id, "key", session=session)
        assert (current_row.value if current_row is not None else None) == (
            "current" if delete_rejected else None
        )
        assert XComModelV2.get_for_attempt(archived.id, "key", session=session).value == "archived"

    @pytest.mark.parametrize("operation", ["xcom_write", "xcom_delete", "rtif_write"])
    def test_admitted_child_mutation_stays_with_archived_uuid(
        self, client, caller, session, monkeypatch, operation
    ):
        attempt, _ = caller
        old_id = attempt.id
        xcom_path = f"/execution/xcoms/{attempt.dag_id}/{attempt.run_id}/{attempt.task_id}/value"
        XComModel.set_for_attempt(
            task_instance_id=old_id, key="value", value="original", serialize=False, session=session
        )
        if operation == "xcom_delete":
            session.add(
                LegacyTaskDataOwner(
                    dag_id=attempt.dag_id,
                    task_id=attempt.task_id,
                    run_id=attempt.run_id,
                    map_index=attempt.map_index,
                    task_instance_id=old_id,
                )
            )
            session.add(
                XComModelV1(
                    dag_run_id=attempt.dag_run.id,
                    dag_id=attempt.dag_id,
                    task_id=attempt.task_id,
                    run_id=attempt.run_id,
                    map_index=attempt.map_index,
                    key="value",
                    value="legacy",
                )
            )
        session.commit()
        path = {"rtif_write": f"/execution/task-instances/{old_id}/rtif"}.get(operation, xcom_path)
        method = {"xcom_write": "POST", "xcom_delete": "DELETE", "rtif_write": "PUT"}[operation]
        body = {"rtif_write": {"field": "late"}}.get(operation, "late")
        admitted, finish = Event(), Event()
        check = security._require_live_attempt

        async def pause_after_check(*args, **kwargs):
            await check(*args, **kwargs)
            admitted.set()
            assert await anyio.to_thread.run_sync(finish.wait, 10)

        monkeypatch.setattr(security, "_require_live_attempt", pause_after_check)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(client.request, method, path, json=body)
            try:
                assert admitted.wait(10)
                successor = attempt.prepare_db_for_next_try(session)
                XComModel.set_for_attempt(
                    task_instance_id=successor.id,
                    key="value",
                    value="successor",
                    serialize=False,
                    session=session,
                )
                RenderedTaskInstanceFields.set_for_attempt(
                    task_instance_id=successor.id, rendered_fields={"field": "successor"}, session=session
                )
                session.commit()
            finally:
                finish.set()
            response = pending.result(timeout=10)
        expected_status = {"xcom_write": 201, "xcom_delete": 200, "rtif_write": 410}[operation]
        assert response.status_code == expected_status, response.text
        session.expire_all()
        assert XComModelV2.get_for_attempt(successor.id, "value", session=session).value == "successor"
        assert RenderedTaskInstanceFields.get_for_attempt(successor.id, session=session).rendered_fields == {
            "field": "successor"
        }
        if operation == "xcom_write":
            assert XComModelV2.get_for_attempt(old_id, "value", session=session).value == "late"
        elif operation == "xcom_delete":
            assert XComModelV2.get_for_attempt(old_id, "value", session=session) is None
            assert (
                session.get(XComModelV1, (attempt.dag_run.id, attempt.task_id, attempt.map_index, "value"))
                is None
            )
        else:
            assert RenderedTaskInstanceFields.get_for_attempt(old_id, session=session) is None

    def test_public_execution_api_ignores_in_process_attempt_header(self, client, caller, session):
        archived, _ = caller
        successor = archived.prepare_db_for_next_try(session)
        session.commit()

        response = client.post(
            f"/execution/xcoms/{archived.dag_id}/{archived.run_id}/{archived.task_id}/value",
            headers={"X-Airflow-In-Process-Attempt-Id": str(successor.id)},
            json="spoofed",
        )

        assert response.status_code == 410
        assert XComModelV2.get_for_attempt(successor.id, "value", session=session) is None
