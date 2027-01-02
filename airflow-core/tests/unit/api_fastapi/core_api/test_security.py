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

from contextlib import asynccontextmanager
from json import JSONDecodeError
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException, Request
from itsdangerous import URLSafeSerializer
from jwt import ExpiredSignatureError, InvalidTokenError
from sqlalchemy import Result, select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.datastructures import Headers

from airflow import settings
from airflow.api_fastapi.app import create_app
from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN, BaseAuthManager
from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.api_fastapi.auth.managers.models.resource_details import (
    AccessView,
    AssetAliasDetails,
    AssetDetails,
    ConnectionDetails,
    DagAccessEntity,
    DagDetails,
    PoolDetails,
    VariableDetails,
)
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.api_fastapi.core_api.datamodels.common import BulkBody
from airflow.api_fastapi.core_api.datamodels.connections import ConnectionBody
from airflow.api_fastapi.core_api.datamodels.pools import PoolBody
from airflow.api_fastapi.core_api.datamodels.variables import VariableBody
from airflow.api_fastapi.core_api.security import (
    PermittedAssetEventByAssetFilter,
    PermittedAssetFilter,
    PermittedTriggerFilter,
    _build_dag_run_access_requests,
    get_optional_user,
    get_user,
    is_safe_url,
    permitted_asset_filter_factory,
    requires_access_asset,
    requires_access_asset_alias,
    requires_access_backfill,
    requires_access_connection,
    requires_access_connection_bulk,
    requires_access_dag,
    requires_access_dag_from_file_token,
    requires_access_event_log,
    requires_access_pool,
    requires_access_pool_bulk,
    requires_access_variable,
    requires_access_variable_bulk,
    resolve_user_from_token,
)
from airflow.models import Connection, Pool, Variable
from airflow.models.asset import AssetEvent, AssetModel, AssetWatcherModel
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.trigger import Trigger

from tests_common.test_utils.api_fastapi import is_on_event_loop
from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_dags


@pytest.mark.db_test
def test_build_dag_run_access_requests_batches_team_lookup():
    """The bulk dag-run team resolution must be a single query regardless of Dag count (no N+1)."""
    entity_methods = [(f"dag_{i}", "GET") for i in range(25)]
    with assert_queries_count(1):
        requests = _build_dag_run_access_requests(entity_methods)
    assert len(requests) == 25


@pytest.mark.db_test
def test_build_dag_run_access_requests_empty_skips_query():
    with assert_queries_count(0):
        assert _build_dag_run_access_requests([]) == []


@pytest.mark.db_test
def test_build_dag_run_access_requests_includes_team_name(testing_team):
    """A team-owned Dag must surface its team name in the generated access request."""
    session = settings.Session()
    bundle = DagBundleModel(name="team-owned-bundle")
    bundle.teams.append(testing_team)
    session.add(bundle)
    session.flush()
    session.add(DagModel(dag_id="team_owned_dag", bundle_name="team-owned-bundle", is_stale=False))
    session.flush()
    try:
        requests = _build_dag_run_access_requests([("team_owned_dag", "GET")])
    finally:
        clear_db_dags()
        clear_db_dag_bundles()

    assert len(requests) == 1
    assert requests[0]["details"].id == "team_owned_dag"
    assert requests[0]["details"].team_name == "testing"


@pytest.fixture
def backfill_session_events():
    return []


@pytest.fixture
def backfill_lookup_session(backfill_session_events):
    """Stand in for the short session ``requires_access_backfill`` opens for its lookups."""
    session = Mock(spec=AsyncSession)

    @asynccontextmanager
    async def create_session_async():
        backfill_session_events.append("open")
        yield session
        backfill_session_events.append("close")

    with patch("airflow.api_fastapi.core_api.security.create_session_async", create_session_async):
        yield session


@pytest.mark.asyncio
class TestFastApiSecurity:
    @classmethod
    def setup_class(cls):
        with conf_vars(
            {
                (
                    "core",
                    "auth_manager",
                ): "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager",
            }
        ):
            create_app()

    @pytest.fixture
    def lookup_session(self):
        lookup_session = Mock(spec=AsyncSession)
        with patch(
            "airflow.api_fastapi.core_api.security.create_session_async", autospec=True
        ) as create_session_async:
            create_session_async.return_value.__aenter__.return_value = lookup_session
            yield lookup_session

    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_resolve_user_from_token(self, mock_get_auth_manager):
        token_str = "test-token"
        user = SimpleAuthManagerUser(username="username", role="admin")

        auth_manager = AsyncMock()
        auth_manager.get_user_from_token.return_value = user
        mock_get_auth_manager.return_value = auth_manager

        result = await resolve_user_from_token(token_str)

        auth_manager.get_user_from_token.assert_called_once_with(token_str)
        assert result == user

    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_get_user_wrong_token(self, mock_get_auth_manager):
        token_str = "test-token"

        auth_manager = AsyncMock()
        auth_manager.get_user_from_token.side_effect = InvalidTokenError()
        mock_get_auth_manager.return_value = auth_manager

        with pytest.raises(HTTPException, match="Invalid JWT token"):
            await resolve_user_from_token(token_str)

        auth_manager.get_user_from_token.assert_called_once_with(token_str)

    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_get_user_expired_token(self, mock_get_auth_manager):
        token_str = "test-token"

        auth_manager = AsyncMock()
        auth_manager.get_user_from_token.side_effect = ExpiredSignatureError()
        mock_get_auth_manager.return_value = auth_manager

        with pytest.raises(HTTPException, match="Token Expired"):
            await resolve_user_from_token(token_str)

        auth_manager.get_user_from_token.assert_called_once_with(token_str)

    async def test_resolve_user_from_token_no_token_raises(self):
        """No token always produces 401; public-user fallback is handled by middleware, not here."""
        with pytest.raises(HTTPException, match="Not authenticated"):
            await resolve_user_from_token(None)

    @patch("airflow.api_fastapi.core_api.security.resolve_user_from_token")
    async def test_get_user_with_trusted_request_state(self, mock_resolve_user_from_token):
        """A `request.state.user` paired with the trust sentinel is honoured."""
        from airflow.api_fastapi.core_api.security import USER_INJECTED_BY_TRUSTED_MIDDLEWARE

        user = Mock()
        request = Mock()
        request.state.user = user
        request.state.user_authenticated_via = USER_INJECTED_BY_TRUSTED_MIDDLEWARE

        result = await get_user(request, None, None)

        assert result == user
        mock_resolve_user_from_token.assert_not_called()

    @patch("airflow.api_fastapi.core_api.security.resolve_user_from_token")
    async def test_get_user_ignores_request_state_without_trust_marker(self, mock_resolve_user_from_token):
        """An un-marked `request.state.user` is ignored — falls through to JWT.

        Defends against unrelated middleware accidentally writing `state.user`
        and silently bypassing JWT validation.
        """
        injected_user = Mock(name="injected_user")
        resolved_user = Mock(name="resolved_user")
        mock_resolve_user_from_token.return_value = resolved_user

        request = Mock()
        request.state.user = injected_user
        # Trust marker deliberately not set — simulates a non-auth middleware
        # that wrote `state.user` without going through the auth path.
        request.state.user_authenticated_via = None
        request.headers = Headers({"Cookie": f"{COOKIE_NAME_JWT_TOKEN}=cookie_token"})

        result = await get_user(request, None, None)

        assert result == resolved_user
        mock_resolve_user_from_token.assert_called_once_with("cookie_token")

    @patch("airflow.api_fastapi.core_api.security.resolve_user_from_token")
    async def test_get_user_explicit_credential_beats_cookie_user(self, mock_resolve_user_from_token):
        """An explicitly supplied credential wins over the cookie-derived session user.

        `JWTRefreshMiddleware` resolves a user from the `_token` cookie alone and stamps
        it on `request.state`. When the client *also* presents an explicit credential,
        that credential is the identity the caller asked to act as, so it must be the one
        that is resolved — otherwise the request executes, and is audit-logged, as the
        cookie's principal instead.
        """
        from airflow.api_fastapi.core_api.security import USER_INJECTED_BY_TRUSTED_MIDDLEWARE

        cookie_user = Mock(name="cookie_user")
        token_user = Mock(name="token_user")
        mock_resolve_user_from_token.return_value = token_user

        request = Mock()
        request.state.user = cookie_user
        request.state.user_authenticated_via = USER_INJECTED_BY_TRUSTED_MIDDLEWARE
        request.headers = Headers({"Cookie": f"{COOKIE_NAME_JWT_TOKEN}=cookie_token"})

        bearer_credentials = Mock()
        bearer_credentials.scheme = "bearer"
        bearer_credentials.credentials = "bearer_token"

        result = await get_user(request, None, bearer_credentials)

        assert result == token_user
        assert result != cookie_user
        mock_resolve_user_from_token.assert_called_once_with("bearer_token")

    @pytest.mark.parametrize(
        ("bearer_credentials_creds", "cookie", "expected"),
        [
            ("bearer_credentials_creds", "", "bearer_credentials_creds"),
            (None, f"{COOKIE_NAME_JWT_TOKEN}=cookie_token", "cookie_token"),
            # A stale ``_token`` at ``/`` comes after the subpath one the browser sends first.
            (
                None,
                f"{COOKIE_NAME_JWT_TOKEN}=subpath_token; {COOKIE_NAME_JWT_TOKEN}=root_token",
                "subpath_token",
            ),
        ],
    )
    @patch("airflow.api_fastapi.core_api.security.resolve_user_from_token")
    async def test_get_user_with_token(
        self, mock_resolve_user_from_token, bearer_credentials_creds, cookie, expected
    ):
        user = Mock()
        mock_resolve_user_from_token.return_value = user

        request = Mock()
        request.state.user = None
        request.headers = Headers({"Cookie": cookie})
        bearer_credentials = None
        if bearer_credentials_creds:
            bearer_credentials = Mock()
            bearer_credentials.scheme = "bearer"
            bearer_credentials.credentials = bearer_credentials_creds

        result = await get_user(request, None, bearer_credentials)

        assert result == user
        mock_resolve_user_from_token.assert_called_once_with(expected)

    @patch("airflow.api_fastapi.core_api.security.get_user", autospec=True)
    async def test_get_optional_user_returns_authenticated_user(self, mock_get_user):
        user = SimpleAuthManagerUser(username="username", role="admin")
        mock_get_user.return_value = user
        request = Mock(spec=Request)

        assert await get_optional_user(request, None) == user
        mock_get_user.assert_awaited_once_with(request, _oauth_token=None, bearer_credentials=None)

    @pytest.mark.parametrize("status_code", [401, 403])
    @patch("airflow.api_fastapi.core_api.security.get_user", autospec=True)
    async def test_get_optional_user_returns_none_for_authentication_errors(self, mock_get_user, status_code):
        mock_get_user.side_effect = HTTPException(status_code=status_code)

        assert await get_optional_user(Mock(spec=Request), None) is None

    @patch("airflow.api_fastapi.core_api.security.get_user", autospec=True)
    async def test_get_optional_user_propagates_other_http_errors(self, mock_get_user):
        mock_get_user.side_effect = HTTPException(status_code=500)

        with pytest.raises(HTTPException) as error:
            await get_optional_user(Mock(spec=Request), None)

        assert error.value.status_code == 500

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("param_dag_id", "path_params", "query_params", "expected_dag_id"),
        [
            # param_dag_id takes precedence when provided
            ("dag_id_from_param", {}, {}, "dag_id_from_param"),
            (
                "dag_id_from_param",
                {"dag_id": "dag_id_from_path_params"},
                {"dag_id": "dag_id_from_query_params"},
                "dag_id_from_param",
            ),
            # path_params used when param_dag_id is None
            (None, {"dag_id": "dag_id_from_path_params"}, {}, "dag_id_from_path_params"),
            (
                None,
                {"dag_id": "dag_id_from_path_params"},
                {"dag_id": "dag_id_from_query_params"},
                "dag_id_from_path_params",
            ),
            # query_params used when param_dag_id and path_params have no dag_id
            (None, {}, {"dag_id": "dag_id_from_query_params"}, "dag_id_from_query_params"),
            # "~" is treated as None
            (None, {"dag_id": "~"}, {}, None),
            (None, {}, {"dag_id": "~"}, None),
            # No source → dag_id None
            (None, {}, {}, None),
        ],
    )
    @patch.object(DagModel, "get_team_name")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_dag_authorized(
        self,
        mock_get_auth_manager,
        mock_get_team_name,
        param_dag_id,
        path_params,
        query_params,
        expected_dag_id,
    ):
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1" if expected_dag_id else None

        fastapi_request = Mock()
        fastapi_request.path_params = path_params
        fastapi_request.query_params = query_params
        user = Mock()

        requires_access_dag("GET", DagAccessEntity.CODE, param_dag_id=param_dag_id)(fastapi_request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.CODE,
            details=DagDetails(id=expected_dag_id, team_name=mock_get_team_name.return_value),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("param_dag_id", "path_params", "query_params", "expected_dag_id"),
        [
            ("dag_id_from_param", {}, {}, "dag_id_from_param"),
            (None, {"dag_id": "dag_id_from_path_params"}, {}, "dag_id_from_path_params"),
            (None, {}, {"dag_id": "dag_id_from_query_params"}, "dag_id_from_query_params"),
            (None, {}, {}, None),
        ],
    )
    @patch.object(DagModel, "get_team_name")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_dag_unauthorized(
        self,
        mock_get_auth_manager,
        mock_get_team_name,
        param_dag_id,
        path_params,
        query_params,
        expected_dag_id,
    ):
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1" if expected_dag_id else None

        fastapi_request = Mock()
        fastapi_request.path_params = path_params
        fastapi_request.query_params = query_params
        user = Mock()

        with pytest.raises(HTTPException, match="Forbidden"):
            requires_access_dag("GET", DagAccessEntity.CODE, param_dag_id=param_dag_id)(fastapi_request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.CODE,
            details=DagDetails(id=expected_dag_id, team_name=mock_get_team_name.return_value),
            user=user,
        )

    @patch.object(DagBundleModel, "get_team_name")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_dag_from_file_token_no_dag_reparse_scoped_to_files_team(
        self, mock_get_auth_manager, mock_get_team_name
    ):
        # Reparsing a file with no registered Dag is authorized on the dedicated REPARSE_ALL
        # permission, scoped to the file's own team (from its bundle), so a caller cannot reparse
        # another team's file.
        auth_manager = Mock()
        auth_manager.authorize_view.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team_b"

        secret_key = "secret"
        request = Mock()
        request.app.state.secret_key = secret_key
        token = URLSafeSerializer(secret_key).dumps(
            {"bundle_name": "team_b_bundle", "relative_fileloc": "dags/broken.py"}
        )
        session = Mock()
        session.scalars.return_value = []  # no registered Dags
        session.scalar.return_value = 1  # an import error row exists
        user = Mock()

        requires_access_dag_from_file_token("PUT")(token, request, user, session)

        mock_get_team_name.assert_called_once_with("team_b_bundle", session=session)
        auth_manager.authorize_view.assert_called_once_with(
            access_view=AccessView.REPARSE_ALL, user=user, team_name="team_b"
        )

    @patch.object(DagBundleModel, "get_team_name")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_dag_from_file_token_no_dag_reparse_forbidden(
        self, mock_get_auth_manager, mock_get_team_name
    ):
        # Without REPARSE_ALL on the file's team, reparse of a no-Dag file is denied with a
        # message that names the no-registered-Dag case.
        auth_manager = Mock()
        auth_manager.authorize_view.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None

        secret_key = "secret"
        request = Mock()
        request.app.state.secret_key = secret_key
        token = URLSafeSerializer(secret_key).dumps(
            {"bundle_name": "some_bundle", "relative_fileloc": "dags/broken.py"}
        )
        session = Mock()
        session.scalars.return_value = []
        session.scalar.return_value = 1
        user = Mock()

        with pytest.raises(HTTPException) as exc_info:
            requires_access_dag_from_file_token("PUT")(token, request, user, session)

        assert exc_info.value.status_code == 403
        assert exc_info.value.detail == "You do not have permission to reparse files with no registered Dag"

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_authorized_from_path(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session
    ):
        """When backfill_id is in path and Backfill exists, dag_id from backfill is used."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"

        backfill_lookup_session.scalar.return_value = "backfill_dag_id"

        request = Mock()
        request.path_params = {"backfill_id": "42"}
        request.json = AsyncMock(return_value={})

        user = Mock()

        inner = requires_access_backfill("PUT")
        await inner(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="PUT",
            access_entity=DagAccessEntity.RUN,
            details=DagDetails(id="backfill_dag_id", team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("method", "expected_dag_id"),
        [
            pytest.param("POST", "body_dag_id", id="create-reads-the-body"),
            pytest.param("GET", "query_dag_id", id="list-ignores-the-body"),
        ],
    )
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_authorized_without_backfill_id(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session, method, expected_dag_id
    ):
        """With no backfill_id in the path, POST routes read the Dag from the body, the list from the query string."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"

        request = Mock()
        request.path_params = {}
        request.query_params = {"dag_id": "query_dag_id"}
        request.json = AsyncMock(return_value={"dag_id": "body_dag_id"})
        user = Mock()

        await requires_access_backfill(method)(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method=method,
            access_entity=DagAccessEntity.RUN,
            details=DagDetails(id=expected_dag_id, team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_unauthorized(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session
    ):
        """A caller who may not read the backfill's Dag is told it does not exist."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None

        backfill_lookup_session.scalar.return_value = "unauthorized_dag"

        request = Mock()
        request.path_params = {"backfill_id": "1"}
        user = Mock()

        inner = requires_access_backfill("GET")
        with pytest.raises(HTTPException) as exc_info:
            await inner(request, user)

        assert exc_info.value.status_code == 404
        assert exc_info.value.detail == "Backfill not found"
        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.RUN,
            details=DagDetails(id="unauthorized_dag", team_name=None),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_forbidden_when_the_dag_is_readable(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session
    ):
        """A caller who may read the Dag but not write it keeps the Forbidden answer."""
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_dag.side_effect = lambda *, method, **kwargs: method == "GET"
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None

        backfill_lookup_session.scalar.return_value = "readable_dag"

        request = Mock(spec=Request)
        request.path_params = {"backfill_id": "1"}
        user = Mock(spec=BaseUser)

        with pytest.raises(HTTPException) as exc_info:
            await requires_access_backfill("PUT")(request, user)

        assert exc_info.value.status_code == 403

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_unknown_id_ignores_the_request_dag_id(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session
    ):
        """An unknown backfill is not authorized against a Dag the caller names."""
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"

        backfill_lookup_session.scalar.return_value = None

        request = Mock(spec=Request)
        request.path_params = {"backfill_id": "999"}
        request.query_params = {"dag_id": "caller_dag_id"}
        request.json = AsyncMock(return_value={"dag_id": "caller_dag_id"})

        user = Mock(spec=BaseUser)

        with pytest.raises(HTTPException) as exc_info:
            await requires_access_backfill("PUT")(request, user)

        assert exc_info.value.status_code == 404
        assert exc_info.value.detail == "Backfill not found"
        auth_manager.is_authorized_dag.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize("backfill_id", ["42", "42.0", "42.00"])
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_authorizes_the_backfill_the_handler_will_act_on(
        self, mock_get_auth_manager, mock_get_team_name, backfill_id, backfill_lookup_session
    ):
        """The dependency must resolve the same backfill the handler does, for every spelling.

        The endpoints declare ``backfill_id: NonNegativeInt``, and pydantic's lax mode coerces
        ``"42.0"`` and ``"42.00"`` to ``42`` -- both are spellings the handler accepts and serves
        against backfill 42. Parsing with ``int()`` here rejected them and left ``dag_id``
        unresolved, so the two disagreed about which Dag the request concerned.
        """
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"

        backfill_lookup_session.scalar.return_value = "backfill_dag"

        request = Mock(spec=Request)
        request.path_params = {"backfill_id": backfill_id}
        request.query_params = {"dag_id": "some_other_dag"}
        request.json = AsyncMock(return_value={"dag_id": "some_other_dag"})

        user = Mock(spec=BaseUser)

        await requires_access_backfill("PUT")(request, user)

        # the backfill's own Dag, not the one supplied on the request
        auth_manager.is_authorized_dag.assert_called_once_with(
            method="PUT",
            access_entity=DagAccessEntity.RUN,
            details=DagDetails(id="backfill_dag", team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("method", "path_params", "body"),
        [
            pytest.param("GET", {"backfill_id": "1"}, {}, id="backfill-in-path"),
            pytest.param("POST", {}, {"dag_id": "body_dag"}, id="dag-in-body"),
        ],
    )
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_closes_its_session_before_authorizing(
        self,
        mock_get_auth_manager,
        mock_get_team_name,
        method,
        path_params,
        body,
        backfill_lookup_session,
        backfill_session_events,
    ):
        """The lookup session is gone before the handler runs, rather than held idle through it."""

        def authorize(**_):
            backfill_session_events.append("authorize")
            return True

        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_dag.side_effect = authorize
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None
        backfill_lookup_session.scalar.return_value = "backfill_dag"

        request = Mock(spec=Request)
        request.path_params = path_params
        request.query_params = {}
        request.json = AsyncMock(return_value=body)

        await requires_access_backfill(method)(request, Mock(spec=BaseUser))

        assert backfill_session_events == ["open", "close", "authorize"]

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_authorized_from_path(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """When event_log_id is in path and the Log exists, dag_id from the row is used."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"
        lookup_session.execute.return_value = Mock(
            one_or_none=Mock(return_value=Mock(id=42, dag_id="event_log_dag_id"))
        )

        request = Mock()
        request.path_params = {"event_log_id": "42"}
        user = Mock()

        await requires_access_event_log("GET")(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.AUDIT_LOG,
            details=DagDetails(id="event_log_dag_id", team_name="team1"),
            user=user,
        )
        mock_get_team_name.assert_called_once_with("event_log_dag_id", session=lookup_session)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_unauthorized(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """When is_authorized_dag returns False for the event log's dag_id, Forbidden is raised."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None
        lookup_session.execute.return_value = Mock(
            one_or_none=Mock(return_value=Mock(id=1, dag_id="unauthorized_dag"))
        )

        request = Mock()
        request.path_params = {"event_log_id": "1"}
        user = Mock()

        with pytest.raises(HTTPException, match="Forbidden"):
            await requires_access_event_log("GET")(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.AUDIT_LOG,
            details=DagDetails(id="unauthorized_dag", team_name=None),
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_row_not_found(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """When the Log row does not exist, dag_id is None and the generic AUDIT_LOG check applies."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        lookup_session.execute.return_value = Mock(one_or_none=Mock(return_value=None))

        request = Mock()
        request.path_params = {"event_log_id": "999"}
        request.query_params = {}
        user = Mock()

        await requires_access_event_log("GET")(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.AUDIT_LOG,
            details=DagDetails(id=None, team_name=None),
            user=user,
        )
        mock_get_team_name.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_non_dag_row_uses_audit_logs_all(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """A row that exists with a NULL dag_id is gated on AUDIT_LOGS_ALL, not the Dag check.

        Such a row records an operation that is not tied to a Dag, so there is no per-Dag key
        to authorize on. It must not fall through to an unscoped ``DagDetails(id=None)`` check,
        which any caller holding Dag-level audit access would pass.
        """
        auth_manager = Mock()
        auth_manager.authorize_view.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        lookup_session.execute.return_value = Mock(one_or_none=Mock(return_value=Mock(id=7, dag_id=None)))

        request = Mock()
        request.path_params = {"event_log_id": "7"}
        request.query_params = {}
        user = Mock()

        await requires_access_event_log("GET")(request, user)

        auth_manager.authorize_view.assert_called_once_with(access_view=AccessView.AUDIT_LOGS_ALL, user=user)
        auth_manager.is_authorized_dag.assert_not_called()
        mock_get_team_name.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_non_dag_row_denied(self, mock_get_auth_manager, lookup_session):
        """Without AUDIT_LOGS_ALL, a non-Dag row is Forbidden rather than returned."""
        auth_manager = Mock()
        auth_manager.authorize_view.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        lookup_session.execute.return_value = Mock(one_or_none=Mock(return_value=Mock(id=7, dag_id=None)))

        request = Mock()
        request.path_params = {"event_log_id": "7"}
        request.query_params = {}

        with pytest.raises(HTTPException, match="Forbidden"):
            await requires_access_event_log("GET")(request, Mock())

    @pytest.mark.db_test
    @pytest.mark.parametrize("bad_event_log_id", ["abc", "1.5", "1,2", ""])
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_non_integer_id_returns_400(
        self, mock_get_auth_manager, bad_event_log_id, lookup_session
    ):
        """Non-integer event_log_id in the path must be rejected with 400 before authz."""
        request = Mock()
        request.path_params = {"event_log_id": bad_event_log_id}

        with pytest.raises(HTTPException) as exc_info:
            await requires_access_event_log("GET")(request, Mock())

        assert exc_info.value.status_code == 400
        assert "event_log_id" in exc_info.value.detail
        mock_get_auth_manager.assert_not_called()
        lookup_session.execute.assert_not_called()

    @pytest.mark.db_test
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_no_path_param_uses_generic_check(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """When called on the list endpoint (no event_log_id), the generic AUDIT_LOG check applies."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager

        request = Mock()
        request.path_params = {}
        request.query_params = {}
        user = Mock()

        await requires_access_event_log("GET")(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.AUDIT_LOG,
            details=DagDetails(id=None, team_name=None),
            user=user,
        )
        mock_get_team_name.assert_not_called()
        lookup_session.execute.assert_not_called()

    @pytest.mark.db_test
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_event_log_query_dag_id_uses_its_team(
        self, mock_get_auth_manager, mock_get_team_name, lookup_session
    ):
        """On the list endpoint, a ``dag_id`` in the query string scopes the check to that Dag and its team."""
        auth_manager = Mock()
        auth_manager.is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = "team1"

        request = Mock()
        request.path_params = {}
        request.query_params = {"dag_id": "query_dag"}
        user = Mock()

        await requires_access_event_log("GET")(request, user)

        auth_manager.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.AUDIT_LOG,
            details=DagDetails(id="query_dag", team_name="team1"),
            user=user,
        )
        mock_get_team_name.assert_called_once_with("query_dag", session=lookup_session)

    @pytest.mark.parametrize(
        ("url", "expected_is_safe"),
        [
            ("https://server_base_url.com/prefix/some_page?with_param=3", True),
            ("https://server_base_url.com/prefix/", True),
            ("https://server_base_url.com/prefix", True),
            ("/prefix/some_other", True),
            ("prefix/some_other", True),
            ("https://requesting_server_base_url.com/prefix2", True),  # safe in regards to the request url
            # Relative path, will go up one level escaping the prefix folder
            ("some_other", False),
            ("./some_other", False),
            # wrong scheme
            ("javascript://server_base_url.com/prefix/some_page?with_param=3", False),
            # wrong netloc
            ("https://some_netlock.com/prefix/some_page?with_param=3", False),
            # Absolute path escaping the prefix folder
            ("/some_other_page/", False),
            # traversal, escaping the `prefix` folder
            ("/../../../../some_page?with_param=3", False),
            # encoded url
            ("https%3A%2F%2Frequesting_server_base_url.com%2Fprefix2", True),
            ("https%3A%2F%2Fserver_base_url.com%2Fprefix", True),
            ("https%3A%2F%2Fsome_netlock.com%2Fprefix%2Fsome_page%3Fwith_param%3D3", False),
            ("https%3A%2F%2Frequesting_server_base_url.com%2Fprefix2%2Fsub_path", True),
            ("%2F..%2F..%2F..%2F..%2Fsome_page%3Fwith_param%3D3", False),
        ],
    )
    @conf_vars({("api", "base_url"): "https://server_base_url.com/prefix"})
    def test_is_safe_url(self, url, expected_is_safe):
        request = Mock()
        request.base_url = "https://requesting_server_base_url.com/prefix2"
        assert is_safe_url(url, request=request) == expected_is_safe

    @pytest.mark.parametrize(
        ("url", "expected_is_safe"),
        [
            # Using \ or /// to escape host check
            ("///some_netlock.com/prefix", False),
            ("\\\\some_netlock.com/prefix", False),
            # encoded url
            ("%5C%5C%5C%5Csome_netlock.com/prefix", False),
            # \ after the scheme, which a browser reads as the start of the authority
            ("https:\\\\some_netlock.com", False),
            ("https:/\\some_netlock.com", False),
            ("https:\\/some_netlock.com", False),
            ("https%3A%5C%5Csome_netlock.com", False),
            # slashes after the scheme, which a browser skips to reach the authority
            ("https:///some_netlock.com", False),
            ("https:/some_netlock.com", False),
            ("https%3A%2F%2F%2Fsome_netlock.com", False),
            # a separator encoded in the authority, which the browser following the redirect does not decode
            ("https://requesting_server_base_url.com%5C@some_netlock.com", False),
            ("https://requesting_server_base_url.com\\@some_netlock.com", False),
            ("https://requesting_server_base_url.com%2F@some_netlock.com", False),
            # a single leading \ still resolves to a same-origin path
            ("\\some_page", True),
            ("/some_page", True),
        ],
    )
    def test_is_safe_url_without_prefix(self, url, expected_is_safe):
        request = Mock()
        request.base_url = "https://requesting_server_base_url.com/"
        assert is_safe_url(url, request=request) == expected_is_safe

    @pytest.mark.parametrize(
        ("url", "expected_is_safe"),
        [
            ("https://server_base_url.com/prefix", False),
            ("https://requesting_server_base_url.com/prefix2", True),
            ("prefix/some_other", False),
            ("https%3A%2F%2Fserver_base_url.com%2Fprefix", False),
            ("https%3A%2F%2Frequesting_server_base_url.com%2Fprefix2", True),
            ("https%3A%2F%2Frequesting_server_base_url.com%2Fprefix2%2Fsub_path", True),
            ("%2F..%2F..%2F..%2F..%2Fsome_page%3Fwith_param%3D3", False),
        ],
    )
    def test_is_safe_url_with_base_url_unset(self, url, expected_is_safe):
        request = Mock()
        request.base_url = "https://requesting_server_base_url.com/prefix2"
        assert is_safe_url(url, request=request) == expected_is_safe

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "team_name",
        [None, "team1"],
    )
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection(self, mock_get_auth_manager, team_name, lookup_session):
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"connection_id": "conn_id"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={})
        user = Mock()
        lookup_session.scalar.return_value = team_name

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_connection("GET")(fastapi_request, user)

        auth_manager.is_authorized_connection.assert_called_once_with(
            method="GET",
            details=ConnectionDetails(conn_id="conn_id", team_name=team_name),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_team_from_body(self, mock_get_auth_manager, lookup_session):
        """When connection doesn't exist yet (POST), team_name is read from request body."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "team1"})
        user = Mock()
        lookup_session.scalar.return_value = "team1"

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_connection("POST")(fastapi_request, user)

        auth_manager.is_authorized_connection.assert_called_once_with(
            method="POST",
            details=ConnectionDetails(conn_id=None, team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_put_checks_both_teams(
        self, mock_get_auth_manager, lookup_session
    ):
        """PUT checks both existing team (from DB) and new team (from body)."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"connection_id": "conn_id"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "new-team"})
        user = Mock()
        lookup_session.scalar.side_effect = ["old-team", "new-team"]

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_connection("PUT")(fastapi_request, user)

        assert auth_manager.is_authorized_connection.call_count == 2
        auth_manager.is_authorized_connection.assert_any_call(
            method="PUT",
            details=ConnectionDetails(conn_id="conn_id", team_name="old-team"),
            user=user,
        )
        auth_manager.is_authorized_connection.assert_any_call(
            method="PUT",
            details=ConnectionDetails(conn_id="conn_id", team_name="new-team"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_post_invalid_team_returns_400(
        self, mock_get_auth_manager, lookup_session
    ):
        """POST with a team_name that doesn't exist raises 400."""
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "nonexistent"})
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_connection("POST")(fastapi_request, user)

        assert exc_info.value.status_code == 400
        assert "nonexistent" in exc_info.value.detail

    @pytest.mark.db_test
    @pytest.mark.parametrize("method", ["POST", "PUT"])
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_body_parse_failure_returns_400(
        self, mock_get_auth_manager, method, lookup_session
    ):
        """If the request body cannot be parsed, fail closed with 400 before any authz check."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"connection_id": "conn_id"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(side_effect=JSONDecodeError("expecting value", "", 0))
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_connection(method)(fastapi_request, user)

        assert exc_info.value.status_code == 400
        auth_manager.is_authorized_connection.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.parametrize("method", ["POST", "PUT"])
    @pytest.mark.parametrize(
        "parse_error",
        [
            UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"),
            ValueError("Exceeds the limit (4300 digits) for integer string conversion"),
            RecursionError("maximum recursion depth exceeded while decoding a JSON array"),
        ],
        ids=["invalid-utf8", "oversized-int", "deep-nesting"],
    )
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_body_parse_failure_other_than_jsondecodeerror(
        self, mock_get_auth_manager, parse_error, method, lookup_session
    ):
        """``json.loads`` raises these three besides JSONDecodeError; each must fail closed."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"connection_id": "conn_id"}
        fastapi_request.body = AsyncMock(return_value=b"<unparsable>")
        fastapi_request.json = AsyncMock(side_effect=parse_error)
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_connection(method)(fastapi_request, user)

        assert exc_info.value.status_code == 400
        auth_manager.is_authorized_connection.assert_not_called()

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_empty_body_names_no_team(
        self, mock_get_auth_manager, lookup_session
    ):
        """``POST /connections/defaults`` declares no body model, so a bodyless request reaches
        here unparsed: it names no team and must be authorized, not rejected as unparsable."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"")
        fastapi_request.json = AsyncMock(return_value={})
        user = Mock()

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_connection("POST")(fastapi_request, user)

        fastapi_request.json.assert_not_called()
        auth_manager.is_authorized_connection.assert_called_once()
        assert auth_manager.is_authorized_connection.call_args.kwargs["details"].team_name is None

    @pytest.mark.db_test
    @pytest.mark.parametrize("method", ["POST", "PUT"])
    @pytest.mark.parametrize("bad_team_name", [123, ["x"], {"name": "x"}, True])
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_connection_non_string_team_name_returns_400(
        self, mock_get_auth_manager, bad_team_name, method, lookup_session
    ):
        """Non-string team_name in the body must be rejected with 400 before authz; POST reads nothing from the DB."""
        auth_manager = Mock()
        auth_manager.is_authorized_connection.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"connection_id": "conn_id"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": bad_team_name})
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_connection(method)(fastapi_request, user)

        assert exc_info.value.status_code == 400
        assert "team_name" in exc_info.value.detail
        auth_manager.is_authorized_connection.assert_not_called()
        assert lookup_session.scalar.call_count == (0 if method == "POST" else 1)

    @pytest.mark.db_test
    @pytest.mark.parametrize("bad_dag_id", [123, ["x"], {"name": "x"}, True])
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_backfill_non_string_dag_id_returns_400(
        self, mock_get_auth_manager, bad_dag_id
    ):
        """Non-string dag_id in the body must be rejected with 400 before authz."""
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.json = AsyncMock(return_value={"dag_id": bad_dag_id})
        user = Mock()

        with pytest.raises(HTTPException) as exc_info:
            await requires_access_backfill("POST")(fastapi_request, user)

        assert exc_info.value.status_code == 400
        assert "dag_id" in exc_info.value.detail
        mock_get_auth_manager.assert_not_called()

    @patch.object(Connection, "get_conn_id_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_connection_bulk(
        self, mock_get_auth_manager, mock_get_conn_id_to_team_name_mapping
    ):
        auth_manager = Mock()
        auth_manager.batch_is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        # test4 already exists with team1 — the CREATE+OVERWRITE PUT check must run against team1
        # so the bulk authz behaviour matches the single-item PUT endpoint.
        mock_get_conn_id_to_team_name_mapping.return_value = {"test4": "team1"}

        request = BulkBody[ConnectionBody].model_validate(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"connection_id": "test1", "conn_type": "test1"},
                            {"connection_id": "test2", "conn_type": "test2"},
                        ],
                    },
                    {
                        "action": "delete",
                        "entities": ["test3"],
                    },
                    {
                        "action": "create",
                        "entities": [
                            {"connection_id": "test4", "conn_type": "test4"},
                        ],
                        "action_on_existence": "overwrite",
                    },
                ]
            }
        )
        user = Mock()
        requires_access_connection_bulk()(request, user)

        # CREATE+OVERWRITE entities are now included in the existing-team lookup so the PUT check
        # gets the actual team of the resource being overwritten (regression test for the bypass
        # where the PUT check ran with team_name=None).
        mock_get_conn_id_to_team_name_mapping.assert_called_once()
        looked_up = mock_get_conn_id_to_team_name_mapping.call_args.args[0]
        assert set(looked_up) == {"test3", "test4"}

        auth_manager.batch_is_authorized_connection.assert_called_once_with(
            requests=[
                {
                    "method": "POST",
                    "details": ConnectionDetails(conn_id="test1"),
                },
                {
                    "method": "POST",
                    "details": ConnectionDetails(conn_id="test2"),
                },
                {
                    "method": "DELETE",
                    "details": ConnectionDetails(conn_id="test3"),
                },
                {
                    "method": "POST",
                    "details": ConnectionDetails(conn_id="test4", team_name="team1"),
                },
                {
                    "method": "PUT",
                    "details": ConnectionDetails(conn_id="test4", team_name="team1"),
                },
            ],
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "team_name",
        [None, "team1"],
    )
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_variable(self, mock_get_auth_manager, team_name, lookup_session):
        auth_manager = Mock()
        auth_manager.is_authorized_variable.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"variable_key": "var_key"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={})
        user = Mock()
        lookup_session.scalar.return_value = team_name

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_variable("GET")(fastapi_request, user)

        auth_manager.is_authorized_variable.assert_called_once_with(
            method="GET",
            details=VariableDetails(key="var_key", team_name=team_name),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_variable_team_from_body(self, mock_get_auth_manager, lookup_session):
        """When variable doesn't exist yet (POST), team_name is read from request body."""
        auth_manager = Mock()
        auth_manager.is_authorized_variable.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "team1"})
        user = Mock()
        lookup_session.scalar.return_value = "team1"

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_variable("POST")(fastapi_request, user)

        auth_manager.is_authorized_variable.assert_called_once_with(
            method="POST",
            details=VariableDetails(key=None, team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_variable_put_checks_both_teams(
        self, mock_get_auth_manager, lookup_session
    ):
        """PUT checks both existing team (from DB) and new team (from body)."""
        auth_manager = Mock()
        auth_manager.is_authorized_variable.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"variable_key": "var_key"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "new-team"})
        user = Mock()
        lookup_session.scalar.side_effect = ["old-team", "new-team"]

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_variable("PUT")(fastapi_request, user)

        assert auth_manager.is_authorized_variable.call_count == 2
        auth_manager.is_authorized_variable.assert_any_call(
            method="PUT",
            details=VariableDetails(key="var_key", team_name="old-team"),
            user=user,
        )
        auth_manager.is_authorized_variable.assert_any_call(
            method="PUT",
            details=VariableDetails(key="var_key", team_name="new-team"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_variable_post_invalid_team_returns_400(
        self, mock_get_auth_manager, lookup_session
    ):
        """POST with a team_name that doesn't exist raises 400."""
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "nonexistent"})
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_variable("POST")(fastapi_request, user)

        assert exc_info.value.status_code == 400
        assert "nonexistent" in exc_info.value.detail

    @patch.object(Variable, "get_key_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_variable_bulk(self, mock_get_auth_manager, mock_get_key_to_team_name_mapping):
        auth_manager = Mock()
        auth_manager.batch_is_authorized_variable.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        # var4 already exists with team1 — the CREATE+OVERWRITE PUT check must run against team1
        # so the bulk authz behaviour matches the single-item PUT endpoint.
        mock_get_key_to_team_name_mapping.return_value = {"var4": "team1"}
        request = BulkBody[VariableBody].model_validate(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"key": "var1", "value": "value1"},
                            {"key": "var2", "value": "value2"},
                        ],
                    },
                    {
                        "action": "delete",
                        "entities": ["var3"],
                    },
                    {
                        "action": "create",
                        "entities": [
                            {"key": "var4", "value": "value4"},
                        ],
                        "action_on_existence": "overwrite",
                    },
                ]
            }
        )
        user = Mock()
        requires_access_variable_bulk()(request, user)

        mock_get_key_to_team_name_mapping.assert_called_once()
        looked_up = mock_get_key_to_team_name_mapping.call_args.args[0]
        assert set(looked_up) == {"var3", "var4"}

        auth_manager.batch_is_authorized_variable.assert_called_once_with(
            requests=[
                {
                    "method": "POST",
                    "details": VariableDetails(key="var1"),
                },
                {
                    "method": "POST",
                    "details": VariableDetails(key="var2"),
                },
                {
                    "method": "DELETE",
                    "details": VariableDetails(key="var3"),
                },
                {
                    "method": "POST",
                    "details": VariableDetails(key="var4", team_name="team1"),
                },
                {
                    "method": "PUT",
                    "details": VariableDetails(key="var4", team_name="team1"),
                },
            ],
            user=user,
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "team_name",
        [None, "team1"],
    )
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_pool(self, mock_get_auth_manager, team_name, lookup_session):
        auth_manager = Mock()
        auth_manager.is_authorized_pool.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"pool_name": "pool"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={})
        user = Mock()
        lookup_session.scalar.return_value = team_name

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_pool("GET")(fastapi_request, user)

        auth_manager.is_authorized_pool.assert_called_once_with(
            method="GET",
            details=PoolDetails(name="pool", team_name=team_name),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_pool_team_from_body(self, mock_get_auth_manager, lookup_session):
        """When pool doesn't exist yet (POST), team_name is read from request body."""
        auth_manager = Mock()
        auth_manager.is_authorized_pool.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "team1"})
        user = Mock()
        lookup_session.scalar.return_value = "team1"

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_pool("POST")(fastapi_request, user)

        auth_manager.is_authorized_pool.assert_called_once_with(
            method="POST",
            details=PoolDetails(name=None, team_name="team1"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_pool_put_checks_both_teams(self, mock_get_auth_manager, lookup_session):
        """PUT checks both existing team (from DB) and new team (from body)."""
        auth_manager = Mock()
        auth_manager.is_authorized_pool.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        fastapi_request = Mock()
        fastapi_request.path_params = {"pool_name": "pool"}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "new-team"})
        user = Mock()
        lookup_session.scalar.side_effect = ["old-team", "new-team"]

        with conf_vars({("core", "multi_team"): "True"}):
            await requires_access_pool("PUT")(fastapi_request, user)

        assert auth_manager.is_authorized_pool.call_count == 2
        auth_manager.is_authorized_pool.assert_any_call(
            method="PUT",
            details=PoolDetails(name="pool", team_name="old-team"),
            user=user,
        )
        auth_manager.is_authorized_pool.assert_any_call(
            method="PUT",
            details=PoolDetails(name="pool", team_name="new-team"),
            user=user,
        )

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    async def test_requires_access_pool_post_invalid_team_returns_400(
        self, mock_get_auth_manager, lookup_session
    ):
        """POST with a team_name that doesn't exist raises 400."""
        fastapi_request = Mock()
        fastapi_request.path_params = {}
        fastapi_request.body = AsyncMock(return_value=b"{}")
        fastapi_request.json = AsyncMock(return_value={"team_name": "nonexistent"})
        user = Mock()
        lookup_session.scalar.return_value = None

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(HTTPException) as exc_info:
                await requires_access_pool("POST")(fastapi_request, user)

        assert exc_info.value.status_code == 400
        assert "nonexistent" in exc_info.value.detail

    @patch.object(Pool, "get_name_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_pool_bulk(self, mock_get_auth_manager, mock_get_name_to_team_name_mapping):
        auth_manager = Mock()
        auth_manager.batch_is_authorized_pool.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        # pool4 already exists with team1 — the CREATE+OVERWRITE PUT check must run against team1
        # so the bulk authz behaviour matches the single-item PUT endpoint.
        mock_get_name_to_team_name_mapping.return_value = {"pool4": "team1"}
        request = BulkBody[PoolBody].model_validate(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"pool": "pool1", "slots": 1},
                            {"pool": "pool2", "slots": 1},
                        ],
                    },
                    {
                        "action": "delete",
                        "entities": ["pool3"],
                    },
                    {
                        "action": "create",
                        "entities": [
                            {"pool": "pool4", "slots": 1},
                        ],
                        "action_on_existence": "overwrite",
                    },
                ]
            }
        )
        user = Mock()
        requires_access_pool_bulk()(request, user)

        mock_get_name_to_team_name_mapping.assert_called_once()
        looked_up = mock_get_name_to_team_name_mapping.call_args.args[0]
        assert set(looked_up) == {"pool3", "pool4"}

        auth_manager.batch_is_authorized_pool.assert_called_once_with(
            requests=[
                {
                    "method": "POST",
                    "details": PoolDetails(name="pool1"),
                },
                {
                    "method": "POST",
                    "details": PoolDetails(name="pool2"),
                },
                {
                    "method": "DELETE",
                    "details": PoolDetails(name="pool3"),
                },
                {
                    "method": "POST",
                    "details": PoolDetails(name="pool4", team_name="team1"),
                },
                {
                    "method": "PUT",
                    "details": PoolDetails(name="pool4", team_name="team1"),
                },
            ],
            user=user,
        )

    @patch.object(Pool, "get_name_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_pool_bulk_checks_destination_team(
        self, mock_get_auth_manager, mock_get_name_to_team_name_mapping
    ):
        """Bulk UPDATE that changes team_name must authorize the destination team."""
        auth_manager = Mock()
        auth_manager.batch_is_authorized_pool.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_name_to_team_name_mapping.return_value = {"pool1": "team_b"}

        request = BulkBody[PoolBody].model_validate(
            {
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"pool": "pool1", "slots": 5, "team_name": "team_a"}],
                    },
                ]
            }
        )
        user = Mock()
        requires_access_pool_bulk()(request, user)

        auth_manager.batch_is_authorized_pool.assert_called_once_with(
            requests=[
                {"method": "PUT", "details": PoolDetails(name="pool1", team_name="team_b")},
                {"method": "PUT", "details": PoolDetails(name="pool1", team_name="team_a")},
            ],
            user=user,
        )

    @patch.object(Connection, "get_conn_id_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_connection_bulk_checks_destination_team(
        self, mock_get_auth_manager, mock_get_conn_id_to_team_name_mapping
    ):
        """Bulk UPDATE that changes team_name must authorize the destination team."""
        auth_manager = Mock()
        auth_manager.batch_is_authorized_connection.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_conn_id_to_team_name_mapping.return_value = {"conn1": "team_b"}

        request = BulkBody[ConnectionBody].model_validate(
            {
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"connection_id": "conn1", "conn_type": "http", "team_name": "team_a"}],
                    },
                ]
            }
        )
        user = Mock()
        requires_access_connection_bulk()(request, user)

        auth_manager.batch_is_authorized_connection.assert_called_once_with(
            requests=[
                {"method": "PUT", "details": ConnectionDetails(conn_id="conn1", team_name="team_b")},
                {"method": "PUT", "details": ConnectionDetails(conn_id="conn1", team_name="team_a")},
            ],
            user=user,
        )

    @patch.object(Variable, "get_key_to_team_name_mapping")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_variable_bulk_checks_destination_team(
        self, mock_get_auth_manager, mock_get_key_to_team_name_mapping
    ):
        """Bulk UPDATE that changes team_name must authorize the destination team."""
        auth_manager = Mock()
        auth_manager.batch_is_authorized_variable.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_key_to_team_name_mapping.return_value = {"var1": "team_b"}

        request = BulkBody[VariableBody].model_validate(
            {
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"key": "var1", "value": "val", "team_name": "team_a"}],
                    },
                ]
            }
        )
        user = Mock()
        requires_access_variable_bulk()(request, user)

        auth_manager.batch_is_authorized_variable.assert_called_once_with(
            requests=[
                {"method": "PUT", "details": VariableDetails(key="var1", team_name="team_b")},
                {"method": "PUT", "details": VariableDetails(key="var1", team_name="team_a")},
            ],
            user=user,
        )

    @pytest.mark.parametrize(
        ("entity", "expect_global_check"),
        [
            pytest.param({"pool": "pool1", "slots": 5, "team_name": None}, True, id="explicit-null"),
            pytest.param({"pool": "pool1", "slots": 5}, False, id="omitted"),
        ],
    )
    @patch.object(Pool, "get_name_to_team_name_mapping", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_pool_bulk_checks_global_destination(
        self, mock_get_auth_manager, mock_get_name_to_team_name_mapping, entity, expect_global_check
    ):
        """Bulk UPDATE setting team_name to null must authorize global scope; omitting it must not."""
        auth_manager = mock_get_auth_manager.return_value
        auth_manager.batch_is_authorized_pool.return_value = True
        mock_get_name_to_team_name_mapping.return_value = {"pool1": "team_a"}

        request = BulkBody[PoolBody].model_validate({"actions": [{"action": "update", "entities": [entity]}]})
        user = Mock(spec=BaseUser)
        requires_access_pool_bulk()(request, user)

        expected = [{"method": "PUT", "details": PoolDetails(name="pool1", team_name="team_a")}]
        if expect_global_check:
            expected.append({"method": "PUT", "details": PoolDetails(name="pool1", team_name=None)})
        auth_manager.batch_is_authorized_pool.assert_called_once_with(requests=expected, user=user)

    @pytest.mark.parametrize(
        ("entity", "expect_global_check"),
        [
            pytest.param(
                {"connection_id": "conn1", "conn_type": "http", "team_name": None}, True, id="explicit-null"
            ),
            pytest.param({"connection_id": "conn1", "conn_type": "http"}, False, id="omitted"),
        ],
    )
    @patch.object(Connection, "get_conn_id_to_team_name_mapping", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_connection_bulk_checks_global_destination(
        self, mock_get_auth_manager, mock_get_conn_id_to_team_name_mapping, entity, expect_global_check
    ):
        """Bulk UPDATE setting team_name to null must authorize global scope; omitting it must not."""
        auth_manager = mock_get_auth_manager.return_value
        auth_manager.batch_is_authorized_connection.return_value = True
        mock_get_conn_id_to_team_name_mapping.return_value = {"conn1": "team_a"}

        request = BulkBody[ConnectionBody].model_validate(
            {"actions": [{"action": "update", "entities": [entity]}]}
        )
        user = Mock(spec=BaseUser)
        requires_access_connection_bulk()(request, user)

        expected = [{"method": "PUT", "details": ConnectionDetails(conn_id="conn1", team_name="team_a")}]
        if expect_global_check:
            expected.append({"method": "PUT", "details": ConnectionDetails(conn_id="conn1", team_name=None)})
        auth_manager.batch_is_authorized_connection.assert_called_once_with(requests=expected, user=user)

    @pytest.mark.parametrize(
        ("entity", "expect_global_check"),
        [
            pytest.param({"key": "var1", "value": "val", "team_name": None}, True, id="explicit-null"),
            pytest.param({"key": "var1", "value": "val"}, False, id="omitted"),
        ],
    )
    @patch.object(Variable, "get_key_to_team_name_mapping", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    @conf_vars({("core", "multi_team"): "True"})
    def test_requires_access_variable_bulk_checks_global_destination(
        self, mock_get_auth_manager, mock_get_key_to_team_name_mapping, entity, expect_global_check
    ):
        """Bulk UPDATE setting team_name to null must authorize global scope; omitting it must not."""
        auth_manager = mock_get_auth_manager.return_value
        auth_manager.batch_is_authorized_variable.return_value = True
        mock_get_key_to_team_name_mapping.return_value = {"var1": "team_a"}

        request = BulkBody[VariableBody].model_validate(
            {"actions": [{"action": "update", "entities": [entity]}]}
        )
        user = Mock(spec=BaseUser)
        requires_access_variable_bulk()(request, user)

        expected = [{"method": "PUT", "details": VariableDetails(key="var1", team_name="team_a")}]
        if expect_global_check:
            expected.append({"method": "PUT", "details": VariableDetails(key="var1", team_name=None)})
        auth_manager.batch_is_authorized_variable.assert_called_once_with(requests=expected, user=user)

    @pytest.mark.parametrize(
        ("path_params", "name_and_uri", "expected_details"),
        [
            pytest.param(
                {"asset_id": "1"},
                ("simple1", "s3://bucket/key/1"),
                AssetDetails(id="1", name="simple1", uri="s3://bucket/key/1"),
                id="existing-asset",
            ),
            pytest.param({"asset_id": "1"}, None, AssetDetails(id="1"), id="missing-asset"),
            pytest.param({}, None, AssetDetails(id=None), id="no-asset-id"),
            pytest.param(
                {"asset_id": "+1"},
                ("simple1", "s3://bucket/key/1"),
                AssetDetails(id="1", name="simple1", uri="s3://bucket/key/1"),
                id="plus-sign",
            ),
            pytest.param(
                {"asset_id": "01"},
                ("simple1", "s3://bucket/key/1"),
                AssetDetails(id="1", name="simple1", uri="s3://bucket/key/1"),
                id="leading-zero",
            ),
            pytest.param(
                {"asset_id": " 1 "},
                ("simple1", "s3://bucket/key/1"),
                AssetDetails(id="1", name="simple1", uri="s3://bucket/key/1"),
                id="surrounding-spaces",
            ),
        ],
    )
    @patch.object(AssetModel, "get_name_and_uri")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_asset_resolves_name_and_uri(
        self, mock_get_auth_manager, mock_get_name_and_uri, path_params, name_and_uri, expected_details
    ):
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_asset.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        mock_get_name_and_uri.return_value = name_and_uri

        fastapi_request = Mock(spec=Request)
        fastapi_request.path_params = path_params
        user = Mock(spec=BaseUser)

        requires_access_asset("GET")(fastapi_request, user)

        auth_manager.is_authorized_asset.assert_called_once_with(
            method="GET", details=expected_details, user=user
        )
        if path_params:
            mock_get_name_and_uri.assert_called_once_with(1)
        else:
            mock_get_name_and_uri.assert_not_called()

    @pytest.mark.parametrize("asset_id", ["not-a-number", "¹"])
    @patch.object(AssetModel, "get_name_and_uri")
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager")
    def test_requires_access_asset_skips_lookup_for_non_numeric_id(
        self, mock_get_auth_manager, mock_get_name_and_uri, asset_id
    ):
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_asset.return_value = True
        mock_get_auth_manager.return_value = auth_manager

        fastapi_request = Mock(spec=Request)
        fastapi_request.path_params = {"asset_id": asset_id}
        user = Mock(spec=BaseUser)

        requires_access_asset("GET")(fastapi_request, user)

        mock_get_name_and_uri.assert_not_called()
        auth_manager.is_authorized_asset.assert_called_once_with(
            method="GET", details=AssetDetails(id=asset_id), user=user
        )

    @pytest.mark.parametrize("asset_alias_id", ["+1", "01", " 1 "])
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    def test_requires_access_asset_alias_authorizes_the_id_the_route_parses(
        self, mock_get_auth_manager, asset_alias_id
    ):
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_asset_alias.return_value = True
        mock_get_auth_manager.return_value = auth_manager

        fastapi_request = Mock(spec=Request)
        fastapi_request.path_params = {"asset_alias_id": asset_alias_id}
        user = Mock(spec=BaseUser)

        requires_access_asset_alias("GET")(fastapi_request, user)

        auth_manager.is_authorized_asset_alias.assert_called_once_with(
            method="GET", details=AssetAliasDetails(id="1"), user=user
        )

    @pytest.mark.parametrize(
        ("filter_class", "model", "expected_column"),
        [
            pytest.param(PermittedAssetFilter, AssetModel, "asset.id IN", id="assets"),
            pytest.param(
                PermittedAssetEventByAssetFilter, AssetEvent, "asset_event.asset_id IN", id="asset-events"
            ),
        ],
    )
    def test_permitted_asset_filters_scope_on_asset_id(self, filter_class, model, expected_column):
        rendered = str(filter_class({1, 2}).to_orm(select(model)))
        assert expected_column in rendered

    def test_permitted_asset_event_filter_keeps_events_of_deleted_assets(self):
        rendered = str(PermittedAssetEventByAssetFilter({1}).to_orm(select(AssetEvent)))
        assert "asset_event.asset_id NOT IN (SELECT asset.id" in rendered

    @pytest.mark.parametrize(
        "filter_class",
        [
            pytest.param(PermittedAssetFilter, id="default"),
            pytest.param(PermittedAssetEventByAssetFilter, id="events"),
        ],
    )
    def test_permitted_asset_filter_factory(self, filter_class):
        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.get_authorized_assets.return_value = {1, 3}
        user = Mock(spec=BaseUser)

        permitted_filter = permitted_asset_filter_factory("GET", filter_class)(user, auth_manager)

        assert isinstance(permitted_filter, filter_class)
        assert permitted_filter.value == {1, 3}
        auth_manager.get_authorized_assets.assert_called_once_with(user=user, method="GET")

    @pytest.mark.db_test
    @patch.object(DagModel, "get_team_name_async", autospec=True)
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    async def test_requires_access_backfill_from_path_calls_the_auth_manager_off_the_event_loop(
        self, mock_get_auth_manager, mock_get_team_name, backfill_lookup_session
    ):
        """The event loop sweep can't cover this path: its made-up backfill id matches no row."""
        ran_on_event_loop = []

        def record_event_loop(**kwargs):
            ran_on_event_loop.append(is_on_event_loop())
            return True

        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.is_authorized_dag.side_effect = record_event_loop
        mock_get_auth_manager.return_value = auth_manager
        mock_get_team_name.return_value = None
        backfill_lookup_session.scalar.return_value = "backfill_dag_id"
        request = Mock(spec=Request)
        request.path_params = {"backfill_id": "42"}

        await requires_access_backfill("GET")(request, Mock(spec=BaseUser))

        assert ran_on_event_loop == [False]

    @pytest.mark.db_test
    @patch("airflow.api_fastapi.core_api.security.get_auth_manager", autospec=True)
    async def test_requires_access_event_log_non_dag_row_calls_the_auth_manager_off_the_event_loop(
        self, mock_get_auth_manager, lookup_session
    ):
        """The event loop sweep reaches this path only if a log row with its made-up id happens to exist."""
        ran_on_event_loop = []

        def record_event_loop(**kwargs):
            ran_on_event_loop.append(is_on_event_loop())
            return True

        auth_manager = Mock(spec=BaseAuthManager)
        auth_manager.authorize_view.side_effect = record_event_loop
        mock_get_auth_manager.return_value = auth_manager
        result = Mock(spec=Result)
        result.one_or_none.return_value = SimpleNamespace(id=7, dag_id=None)
        lookup_session.execute.return_value = result
        request = Mock(spec=Request)
        request.path_params = {"event_log_id": "7"}
        request.query_params = {}

        await requires_access_event_log("GET")(request, Mock(spec=BaseUser))

        assert ran_on_event_loop == [False]


class TestAuthManagerDependency:
    """Test the auth_manager_from_app dependency function."""

    def test_auth_manager_from_app_returns_instance_from_state(self):
        """Test that auth_manager_from_app correctly retrieves auth_manager from app.state."""
        from airflow.api_fastapi.core_api.security import auth_manager_from_app

        # Create a mock auth manager
        mock_auth_manager = Mock()

        # Create a mock request with app.state.auth_manager
        mock_request = Mock()
        mock_request.app.state.auth_manager = mock_auth_manager

        # Call the dependency function
        result = auth_manager_from_app(mock_request)

        # Assert it returns the correct auth manager
        assert result is mock_auth_manager

    def test_auth_manager_from_app_integration_with_test_client(self, test_client):
        """Test that auth_manager_from_app works with the test client setup."""
        from airflow.api_fastapi.core_api.security import auth_manager_from_app

        # Create a mock request using the test client's app
        mock_request = Mock()
        mock_request.app = test_client.app

        # Get the auth manager
        auth_manager = auth_manager_from_app(mock_request)

        # Verify it's not None (should be SimpleAuthManager from test fixture)
        assert auth_manager is not None
        assert hasattr(auth_manager, "get_url_login")
        assert hasattr(auth_manager, "get_url_logout")


@pytest.mark.parametrize(
    ("used_by_ref", "dag_id", "watched", "expected"),
    [
        pytest.param({"ti_id": "ti"}, "task_dag", [1], True, id="task-trigger-of-a-readable-dag"),
        pytest.param({"ti_id": "ti"}, "other", [1], False, id="task-trigger-not-through-its-asset"),
        pytest.param({"callback_id": "cb"}, "callback_dag", [], True, id="callback-of-a-readable-dag"),
        pytest.param({"callback_id": "cb"}, "task_dag", [], False, id="callback-by-the-callback-rule"),
        pytest.param(None, None, [2, 1], True, id="watcher-of-a-readable-asset"),
        pytest.param(None, None, [2], False, id="watcher-of-another-asset"),
    ],
)
def test_permitted_trigger_filter_permits_each_kind_by_its_own_rule(used_by_ref, dag_id, watched, expected):
    trigger = Mock(
        spec=Trigger,
        used_by_ref=used_by_ref,
        dag_id=dag_id,
        asset_watchers=[Mock(spec=AssetWatcherModel, asset_id=asset_id) for asset_id in watched],
    )
    readable = PermittedTriggerFilter(
        task_dag_ids={"task_dag"},
        callback_dag_ids={"callback_dag"},
        asset_ids={1},
        can_read_what_uses_triggers=True,
    )

    assert readable.permits(trigger) is expected
