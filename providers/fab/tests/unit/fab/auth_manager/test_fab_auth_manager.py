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
import time
from contextlib import ExitStack, asynccontextmanager, contextmanager, nullcontext, suppress
from itertools import chain, count
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import MagicMock, Mock
from urllib.parse import urlencode

import pytest
from cachetools import TTLCache
from flask import g
from flask_appbuilder.const import AUTH_DB, AUTH_LDAP, AUTH_OAUTH, AUTH_REMOTE_USER
from pydantic import SecretStr
from sqlalchemy import event, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError, PendingRollbackError
from sqlalchemy.orm import Session

from airflow import settings
from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX
from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN, BaseAuthManager
from airflow.api_fastapi.common.types import MenuItem
from airflow.exceptions import AirflowConfigException, AirflowProviderDeprecationWarning
from airflow.providers.fab.www.app import create_app
from airflow.providers.fab.www.utils import get_fab_auth_manager
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.db import resetdb

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from unit.fab.auth_manager.test_utils import create_role, create_user, delete_role, delete_user
from unit.fab.utils import client_with_login

with suppress(ImportError):
    from airflow.api_fastapi.auth.managers.models.resource_details import (
        AccessView,
        DagAccessEntity,
        DagDetails,
    )

from airflow.providers.common.compat.security.permissions import (
    RESOURCE_ASSET,
    RESOURCE_ASSET_ALIAS,
    RESOURCE_BACKFILL,
)
from airflow.providers.fab.auth_manager.api_fastapi.datamodels.roles import Role as RoleRef
from airflow.providers.fab.auth_manager.api_fastapi.datamodels.users import UserPatchBody
from airflow.providers.fab.auth_manager.api_fastapi.services.users import FABAuthManagerUsers
from airflow.providers.fab.auth_manager.fab_auth_manager import DAG_BUNDLES_ACCESS_VIEW, FabAuthManager
from airflow.providers.fab.auth_manager.models import User
from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
from airflow.providers.fab.www.security.permissions import (
    ACTION_CAN_ACCESS_MENU,
    ACTION_CAN_CREATE,
    ACTION_CAN_DELETE,
    ACTION_CAN_EDIT,
    ACTION_CAN_READ,
    RESOURCE_AUDIT_LOG,
    RESOURCE_CONFIG,
    RESOURCE_CONNECTION,
    RESOURCE_DAG,
    RESOURCE_DAG_BUNDLE,
    RESOURCE_DAG_RUN,
    RESOURCE_DOCS,
    RESOURCE_JOB,
    RESOURCE_PASSWORD,
    RESOURCE_PLUGIN,
    RESOURCE_POOL,
    RESOURCE_PROVIDER,
    RESOURCE_TASK_INSTANCE,
    RESOURCE_TRIGGER,
    RESOURCE_VARIABLE,
    RESOURCE_WEBSITE,
)
from airflow.utils.session import create_session, create_session_async

from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS

if AIRFLOW_V_3_1_PLUS:
    from airflow.providers.fab.www.security.permissions import RESOURCE_HITL_DETAIL

    HITL_ENDPOINT_TESTS = [
        # With global permissions on Dags, but no permission on HITL Detail
        (
            "GET",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG)],
            False,
        ),
        # With global permissions on Dags, but no permission on HITL Detail
        (
            "PUT",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG)],
            False,
        ),
        # With global permissions on Dags, with read permission on HITL Detail
        (
            "GET",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG), (ACTION_CAN_READ, RESOURCE_HITL_DETAIL)],
            True,
        ),
        # With global permissions on Dags, with read permission on HITL Detail, but wrong method
        (
            "PUT",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG), (ACTION_CAN_READ, RESOURCE_HITL_DETAIL)],
            False,
        ),
        # With global permissions on Dags, with write permission on HITL Detail, but wrong method
        (
            "GET",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG), (ACTION_CAN_EDIT, RESOURCE_HITL_DETAIL)],
            False,
        ),
        # With global permissions on Dags, with edit permission on HITL Detail
        (
            "PUT",
            DagAccessEntity.HITL_DETAIL,
            None,
            [(ACTION_CAN_READ, RESOURCE_DAG), (ACTION_CAN_EDIT, RESOURCE_HITL_DETAIL)],
            True,
        ),
    ]

if TYPE_CHECKING:
    from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod


@mock.patch(
    "airflow.providers.fab.auth_manager.fab_auth_manager.ApplessAirflowSecurityManager", autospec=True
)
def test_sync_dag_perms_without_auth_manager_initialization(mock_security_manager):
    dag = Mock(spec=["dag_id", "access_control"])
    dag.dag_id = "test"
    dag.access_control = {"Viewer": {"can_read"}}
    session = Mock(spec=Session)

    FabAuthManager.sync_dag_perms(dag, session=session)

    mock_security_manager.assert_called_once_with(session=session)
    mock_security_manager.return_value.sync_perm_for_dag.assert_called_once_with(
        dag.dag_id, dag.access_control
    )


IS_AUTHORIZED_METHODS_SIMPLE = {
    "is_authorized_configuration": RESOURCE_CONFIG,
    "is_authorized_connection": RESOURCE_CONNECTION,
    "is_authorized_asset": RESOURCE_ASSET,
    "is_authorized_asset_alias": RESOURCE_ASSET_ALIAS,
    "is_authorized_backfill": RESOURCE_BACKFILL,
    "is_authorized_variable": RESOURCE_VARIABLE,
}


@contextmanager
def user_set(app, user):
    g.user = user
    yield
    g.user = None


@pytest.fixture
def auth_manager():
    return FabAuthManager(None)


ISSUED_BEFORE_PASSWORD_CHANGE = "was issued before their last password change"


def _set_stored_token_generation(user_id: int, token_generation: int) -> None:
    """Write ``token_generation`` to the database only, leaving any cached ``User`` as it is."""
    with create_session() as session:
        session.execute(update(User).where(User.id == user_id).values(token_generation=token_generation))


def _get_stored_token_generation(user_id: int) -> int | None:
    with create_session() as session:
        return session.scalar(select(User.token_generation).where(User.id == user_id))


# Reading a user runs two queries: the user row, then its roles (``lazy="selectin"``).
QUERIES_PER_USER_READ = 2


class _LockCheckingCache(TTLCache):
    """A ``TTLCache`` that fails any read or write made without holding ``FabAuthManager.cache_lock``."""

    def __init__(self):
        super().__init__(maxsize=1024, ttl=60)

    def __getitem__(self, key):
        assert FabAuthManager.cache_lock.locked()
        return super().__getitem__(key)

    def __setitem__(self, key, value):
        assert FabAuthManager.cache_lock.locked()
        super().__setitem__(key, value)

    def __delitem__(self, key):
        assert FabAuthManager.cache_lock.locked()
        super().__delitem__(key)


def _change_password(auth_manager: FabAuthManager, username: str) -> None:
    FABAuthManagerUsers.update_user(
        username,
        UserPatchBody(password=SecretStr("new-password")),
        update_mask="password",
        caller=Mock(spec=User, perms={(ACTION_CAN_EDIT, RESOURCE_PASSWORD)}),
    )


def _reset_password(auth_manager: FabAuthManager, username: str) -> None:
    security_manager = auth_manager.security_manager
    user = security_manager.find_user(username=username)
    assert user is not None
    assert security_manager.reset_password(user.id, "new-password")


def _get_issued_api_token(response) -> str | None:
    for cookie in response.headers.getlist("Set-Cookie"):
        name, _, value = cookie.partition(";")[0].partition("=")
        if name == COOKIE_NAME_JWT_TOKEN and value:
            return value
    return None


@pytest.fixture
def flask_app():
    with conf_vars(
        {
            (
                "core",
                "auth_manager",
            ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        }
    ):
        app = create_app(enable_plugins=False)
        with app.app_context():
            yield app


@pytest.fixture
def auth_manager_with_appbuilder(flask_app):
    return get_fab_auth_manager()


@pytest.fixture(params=["sync", "async"])
def deserialize(request, auth_manager_with_appbuilder):
    """Both ways a token becomes a user: older Airflow cores call the synchronous method."""
    if request.param == "async":
        return auth_manager_with_appbuilder.deserialize_user_async

    async def deserialize_user(token):
        return auth_manager_with_appbuilder.deserialize_user(token)

    return deserialize_user


@pytest.mark.db_test
class TestFabAuthManager:
    @mock.patch("flask_login.utils._get_user")
    def test_get_user(self, mock_current_user, minimal_app_for_auth_api, auth_manager):
        user = Mock()
        user.is_anonymous.return_value = True
        mock_current_user.return_value = user
        with minimal_app_for_auth_api.app_context():
            assert auth_manager.get_user() == user

    @mock.patch("flask_login.utils._get_user")
    def test_get_user_from_flask_g(self, mock_current_user, minimal_app_for_auth_api, auth_manager):
        session_user = Mock()
        session_user.is_anonymous = True
        mock_current_user.return_value = session_user

        flask_g_user = Mock()
        flask_g_user.is_anonymous = False
        with minimal_app_for_auth_api.app_context():
            with user_set(minimal_app_for_auth_api, flask_g_user):
                assert auth_manager.get_user() == flask_g_user

    @conf_vars({("fab", "cache_ttl"): "1"})
    def test_deserialize_user(self, flask_app, auth_manager_with_appbuilder):
        """Test user objects are cached and that the cache expires after configured TTL."""
        user = create_user(flask_app, "test")
        with assert_queries_count(2):
            result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

        assert user.get_id() == result.get_id()

        with assert_queries_count(0):
            result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

        assert user.get_id() == result.get_id()

        time.sleep(1)
        with assert_queries_count(2):
            result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

        assert user.get_id() == result.get_id()

    @pytest.mark.asyncio
    async def test_deserialize_user_async(self, flask_app, auth_manager_with_appbuilder):
        user = create_user(flask_app, "async-test")
        auth_manager_with_appbuilder.cache.clear()

        result = await auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user.id)})

        assert result.get_id() == user.get_id()
        with assert_queries_count(0):
            result = await auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user.id)})

        assert result.get_id() == user.get_id()

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_session_async", autospec=True)
    @pytest.mark.asyncio
    async def test_deserialize_user_async_coalesces_concurrent_cache_misses(
        self, mock_create_session_async, auth_manager_with_appbuilder
    ):
        user_id = 99996
        user = Mock(spec=["id", "is_active", "token_generation"])
        user.id = user_id
        user.is_active = True
        user.token_generation = 0
        query_result = Mock(spec=["one_or_none"])
        query_result.one_or_none.return_value = user
        query_started = asyncio.Event()
        release_query = asyncio.Event()
        session = MagicMock(spec=["scalars"])

        async def scalars(*args, **kwargs):
            query_started.set()
            await release_query.wait()
            return query_result

        session.scalars = mock.AsyncMock(side_effect=scalars)
        auth_manager_with_appbuilder.cache.pop(user_id, None)

        @asynccontextmanager
        async def create_session():
            yield session

        mock_create_session_async.side_effect = create_session
        first_request = asyncio.create_task(
            auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user_id)})
        )
        await query_started.wait()
        second_request = asyncio.create_task(
            auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user_id)})
        )
        await asyncio.sleep(0)

        session.scalars.assert_awaited_once()
        release_query.set()

        first_result, second_result = await asyncio.gather(first_request, second_request)

        assert first_result is user
        assert second_result is user
        mock_create_session_async.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_deserialize_user_async_rejects_unknown_user(self, auth_manager_with_appbuilder):
        with pytest.raises(ValueError, match="User with id 99999 not found"):
            await auth_manager_with_appbuilder.deserialize_user_async({"sub": "99999"})

    @pytest.mark.asyncio
    @pytest.mark.parametrize("active", [False, None])
    async def test_deserialize_user_async_rejects_inactive_user(
        self, flask_app, auth_manager_with_appbuilder, active
    ):
        user = create_user(flask_app, f"async-inactive-{active}")
        user.active = active
        auth_manager_with_appbuilder.session.commit()
        auth_manager_with_appbuilder.cache.clear()

        with pytest.raises(ValueError, match=f"User with id {user.id} is not active"):
            await auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user.id)})

    @pytest.mark.skipif(
        not hasattr(BaseAuthManager, "deserialize_user_async"),
        reason="This Airflow version has no async user deserialization hook",
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager._get_token_validator",
        autospec=True,
    )
    @mock.patch.object(FabAuthManager, "deserialize_user")
    @pytest.mark.asyncio
    async def test_get_user_from_token_uses_async_deserialization(
        self, mock_deserialize_user, mock_get_token_validator, flask_app, auth_manager_with_appbuilder
    ):
        user = create_user(flask_app, "jwt-async-test")
        auth_manager_with_appbuilder.cache.clear()
        mock_get_token_validator.return_value.avalidated_claims = mock.AsyncMock(
            return_value={"sub": str(user.id)}
        )

        result = await auth_manager_with_appbuilder.get_user_from_token("token")

        assert result.get_id() == user.get_id()
        mock_deserialize_user.assert_not_called()

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager._get_token_validator",
        autospec=True,
    )
    @pytest.mark.asyncio
    async def test_get_user_from_token_uses_synchronous_deserialization_override(
        self, mock_get_token_validator
    ):
        user = mock.sentinel.user

        class CustomFabAuthManager(FabAuthManager):
            def deserialize_user(self, token):
                assert token == {"sub": "42"}
                return user

        mock_get_token_validator.return_value.avalidated_claims = mock.AsyncMock(return_value={"sub": "42"})

        result = await CustomFabAuthManager(None).get_user_from_token("token")

        assert result is user

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_session_async")
    @pytest.mark.asyncio
    async def test_deserialize_user_async_propagates_db_error_without_retry(
        self, mock_create_session_async, auth_manager_with_appbuilder
    ):
        user_id = 99996
        failed_session = MagicMock()
        failed_session.scalars = mock.AsyncMock(
            side_effect=OperationalError("connection dropped", None, Exception())
        )
        auth_manager_with_appbuilder.cache.pop(user_id, None)

        @asynccontextmanager
        async def create_session():
            yield failed_session

        mock_create_session_async.side_effect = create_session
        with pytest.raises(OperationalError):
            await auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user_id)})

        assert user_id not in auth_manager_with_appbuilder.cache
        failed_session.scalars.assert_awaited_once()
        mock_create_session_async.assert_called_once_with()

    def test_deserialize_user_rejects_inactive_user(self, flask_app, auth_manager_with_appbuilder):
        """A token naming a deactivated account must not resolve to a user."""
        user = create_user(flask_app, "test_inactive")
        auth_manager_with_appbuilder.cache.clear()

        user.active = False
        auth_manager_with_appbuilder.session.commit()
        auth_manager_with_appbuilder.cache.clear()

        with pytest.raises(ValueError, match=f"User with id {user.id} is not active"):
            auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

    def test_deserialize_user_rejects_null_active(self, flask_app, auth_manager_with_appbuilder):
        """``active`` is nullable; a null is treated as inactive, as on the password path."""
        user = create_user(flask_app, "test_null_active")
        user.active = None
        auth_manager_with_appbuilder.session.commit()
        auth_manager_with_appbuilder.cache.clear()

        with pytest.raises(ValueError, match=f"User with id {user.id} is not active"):
            auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

    def test_deserialize_user_accepts_active_user(self, flask_app, auth_manager_with_appbuilder):
        user = create_user(flask_app, "test_still_active")
        auth_manager_with_appbuilder.cache.clear()

        result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

        assert result.get_id() == user.get_id()

    def test_deserialize_user_not_found(self, flask_app, auth_manager_with_appbuilder):
        """Test that deserialize_user raises ValueError when the user does not exist."""
        non_existent_id = "99999"
        with pytest.raises(ValueError, match=f"User with id {non_existent_id} not found"):
            auth_manager_with_appbuilder.deserialize_user({"sub": non_existent_id})

    def test_deserialize_user_not_found_not_cached(self, flask_app, auth_manager_with_appbuilder):
        """Test that a failed lookup is not cached, so a subsequent call retries the DB."""
        non_existent_id = "99999"
        with pytest.raises(ValueError, match=f"User with id {non_existent_id} not found"):
            auth_manager_with_appbuilder.deserialize_user({"sub": non_existent_id})

        # Create the user after the first failed lookup
        user = create_user(flask_app, "latecomer")

        # If the exception were cached, this would still raise ValueError.
        # Instead it should succeed because exceptions are not cached.
        result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})
        assert user.get_id() == result.get_id()

    def test_serialize_user(self, flask_app, auth_manager_with_appbuilder):
        user_id = create_user(flask_app, "test").id
        _set_stored_token_generation(user_id, 3)
        user = auth_manager_with_appbuilder.security_manager.get_user_by_id(user_id)
        result = auth_manager_with_appbuilder.serialize_user(user)
        assert result == {"sub": str(user_id), "token_generation": 3}

    @mock.patch.object(FabAuthManager, "get_user")
    def test_is_logged_in(self, mock_get_user, auth_manager_with_appbuilder):
        user = Mock()
        user.is_anonymous.return_value = True
        mock_get_user.return_value = user

        assert auth_manager_with_appbuilder.is_logged_in() is False

    @mock.patch.object(FabAuthManager, "get_user")
    def test_is_logged_in_with_inactive_user(self, mock_get_user, auth_manager_with_appbuilder):
        # ``is_anonymous`` and ``is_active`` are properties on the real model, so the
        # mock has to set attributes rather than ``return_value``; setting the latter
        # leaves a truthy Mock in place and the assertion passes regardless of state.
        user = Mock()
        user.is_anonymous = False
        user.is_active = False
        mock_get_user.return_value = user

        assert auth_manager_with_appbuilder.is_logged_in() is False

    @mock.patch.object(FabAuthManager, "get_user")
    def test_is_logged_in_with_active_user(self, mock_get_user, auth_manager_with_appbuilder):
        user = Mock()
        user.is_anonymous = False
        user.is_active = True
        mock_get_user.return_value = user

        assert auth_manager_with_appbuilder.is_logged_in() is True

    @mock.patch.object(FabAuthManager, "get_user")
    def test_is_logged_in_with_auth_role_public(self, mock_get_user, flask_app, auth_manager_with_appbuilder):
        """When ``AUTH_ROLE_PUBLIC`` is set on the Flask app, anonymous users are 'logged in'."""
        user = Mock()
        user.is_anonymous.return_value = True
        user.is_active.return_value = False
        mock_get_user.return_value = user

        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = "Admin"
        try:
            assert auth_manager_with_appbuilder.is_logged_in() is True
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

    @pytest.mark.asyncio
    async def test_build_public_user_returns_none_when_not_configured(
        self, flask_app, auth_manager_with_appbuilder
    ):
        """Without ``AUTH_ROLE_PUBLIC`` set on the Flask app, there is no public user."""
        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = None
        try:
            assert await auth_manager_with_appbuilder.build_public_user() is None
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

    @pytest.mark.asyncio
    async def test_build_public_user_returns_anonymous_user(self, flask_app, auth_manager_with_appbuilder):
        """``AUTH_ROLE_PUBLIC`` yields an :class:`AnonymousUser` with the role resolved from the DB."""
        from airflow.providers.fab.auth_manager.models.anonymous_user import AnonymousUser

        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = "Admin"
        try:
            user = await auth_manager_with_appbuilder.build_public_user()
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

        assert isinstance(user, AnonymousUser)
        assert len(user.roles) == 1
        assert user.roles[0].name == "Admin"
        # ``perms`` must be pre-populated so FastAPI can evaluate authorization outside a
        # Flask request/app context.
        assert user._perms, "Expected permissions to be pre-populated on the public user"

    @pytest.mark.asyncio
    async def test_build_public_user_with_unknown_role_returns_user_with_empty_perms(
        self, flask_app, auth_manager_with_appbuilder
    ):
        """A misconfigured role name still yields an :class:`AnonymousUser` with empty perms."""
        from airflow.providers.fab.auth_manager.models.anonymous_user import AnonymousUser

        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = "DoesNotExist"
        try:
            user = await auth_manager_with_appbuilder.build_public_user()
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

        assert isinstance(user, AnonymousUser)
        # Role not found in the DB, so no pre-populated perms.
        assert user._perms == set()

    @pytest.mark.asyncio
    async def test_build_public_user_does_not_use_sync_engine(self, auth_manager_with_appbuilder):
        """The public role lookup must not run on a sync engine (it would block the event loop)."""
        sync_statements = []

        def record_sync_statement(conn, cursor, statement, parameters, context, executemany):
            if not conn.dialect.is_async:
                sync_statements.append(statement)

        event.listen(Engine, "before_cursor_execute", record_sync_statement)
        try:
            with conf_vars({("fab", "auth_role_public"): "Admin"}):
                user = await auth_manager_with_appbuilder.build_public_user()
        finally:
            event.remove(Engine, "before_cursor_execute", record_sync_statement)

        assert sync_statements == []
        assert user._perms

    def test_get_fastapi_middlewares_disabled(self, flask_app, auth_manager_with_appbuilder):
        """No middleware is registered when public access is not configured."""
        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = None
        try:
            assert auth_manager_with_appbuilder.get_fastapi_middlewares() == []
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

    def test_get_fastapi_middlewares_enabled(self, flask_app, auth_manager_with_appbuilder):
        """``FabAuthRolePublicMiddleware`` is registered when public access is configured."""
        from airflow.providers.fab.auth_manager.middleware import FabAuthRolePublicMiddleware

        previous = flask_app.config.get("AUTH_ROLE_PUBLIC")
        flask_app.config["AUTH_ROLE_PUBLIC"] = "Admin"
        try:
            middlewares = auth_manager_with_appbuilder.get_fastapi_middlewares()
        finally:
            flask_app.config["AUTH_ROLE_PUBLIC"] = previous

        assert middlewares == [(FabAuthRolePublicMiddleware, {})]

    @pytest.mark.parametrize(
        ("auth_type", "method"),
        [
            [AUTH_DB, "auth_user_db"],
            [AUTH_LDAP, "auth_user_ldap"],
        ],
    )
    def test_create_token(self, auth_type, method, auth_manager_with_appbuilder):
        user = Mock()
        security_manager = Mock()
        security_manager.auth_type = auth_type
        getattr(security_manager, method).return_value = user

        username = "username"
        password = "password"

        auth_manager_with_appbuilder.security_manager = security_manager

        result = auth_manager_with_appbuilder.create_token(
            headers={}, body={"username": username, "password": password}
        )

        assert result == user
        getattr(security_manager, method).assert_called_once_with(username, password, rotate_session_id=False)

    @pytest.mark.parametrize(
        ("username", "password"),
        [
            ["", ""],
            ["test", ""],
            ["", "test"],
            ["test", "\x00"],
            ["test", "\x00" * 64],
            ["test", 123],
            ["test", ["password"]],
            [123, "test"],
        ],
    )
    def test_create_token_wrong_values(self, username, password, auth_manager_with_appbuilder):
        with pytest.raises(ValueError, match="Username and password must be provided"):
            auth_manager_with_appbuilder.create_token(
                headers={}, body={"username": username, "password": password}
            )

    @pytest.mark.parametrize(
        "auth_type", [pytest.param(AUTH_DB, id="db"), pytest.param(AUTH_LDAP, id="ldap")]
    )
    @pytest.mark.parametrize(
        "password",
        [
            pytest.param("\ud800", id="lone-surrogate"),
            pytest.param("pass\udfff", id="trailing-lone-surrogate"),
        ],
    )
    def test_create_token_invalid_password_format(self, auth_type, password, auth_manager_with_appbuilder):
        security_manager = Mock(spec=FabAirflowSecurityManagerOverride)
        security_manager.auth_type = auth_type
        auth_manager_with_appbuilder.security_manager = security_manager

        with pytest.raises(ValueError, match="Password format is invalid"):
            auth_manager_with_appbuilder.create_token(
                headers={}, body={"username": "test", "password": password}
            )

        security_manager.auth_user_db.assert_not_called()
        security_manager.auth_user_ldap.assert_not_called()

    @pytest.mark.parametrize("auth_type", [AUTH_OAUTH, AUTH_REMOTE_USER])
    def test_create_token_other_auth_types(self, auth_type, auth_manager_with_appbuilder):
        security_manager = Mock(spec=FabAirflowSecurityManagerOverride)
        security_manager.auth_type = auth_type
        auth_manager_with_appbuilder.security_manager = security_manager

        result = auth_manager_with_appbuilder.create_token(
            headers={}, body={"username": "username", "password": "password"}
        )

        assert result is None
        security_manager.auth_user_db.assert_not_called()
        security_manager.auth_user_ldap.assert_not_called()

    def test_create_token_ldap_does_not_fall_back_to_db(self, auth_manager_with_appbuilder):
        security_manager = Mock()
        security_manager.auth_type = AUTH_LDAP
        security_manager.auth_user_ldap.return_value = None
        auth_manager_with_appbuilder.security_manager = security_manager

        result = auth_manager_with_appbuilder.create_token(
            headers={}, body={"username": "username", "password": "password"}
        )

        assert result is None
        security_manager.auth_user_db.assert_not_called()

    @pytest.mark.parametrize(
        ("api_name", "method", "user_permissions", "expected_result"),
        chain(
            *[
                (
                    # With permission
                    (
                        api_name,
                        "POST",
                        [(ACTION_CAN_CREATE, resource_type)],
                        True,
                    ),
                    # With permission
                    (
                        api_name,
                        "GET",
                        [(ACTION_CAN_READ, resource_type)],
                        True,
                    ),
                    # With permission (with several user permissions)
                    (
                        api_name,
                        "DELETE",
                        [(ACTION_CAN_DELETE, resource_type), (ACTION_CAN_CREATE, "resource_test")],
                        True,
                    ),
                    # With permission
                    (
                        api_name,
                        "MENU",
                        [(ACTION_CAN_ACCESS_MENU, resource_type)],
                        True,
                    ),
                    # Without permission
                    (
                        api_name,
                        "POST",
                        [(ACTION_CAN_READ, resource_type), (ACTION_CAN_CREATE, "resource_test")],
                        False,
                    ),
                )
                for api_name, resource_type in IS_AUTHORIZED_METHODS_SIMPLE.items()
            ]
        ),
    )
    def test_is_authorized(self, api_name, method, user_permissions, expected_result, auth_manager):
        user = Mock()
        user.perms = user_permissions

        with ExitStack() as stack:
            if api_name == "is_authorized_backfill":
                stack.enter_context(
                    pytest.warns(
                        AirflowProviderDeprecationWarning,
                        match="Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
                    )
                )
            result = getattr(auth_manager, api_name)(
                method=method,
                user=user,
            )
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "dag_access_entity", "dag_details", "user_permissions", "expected_result"),
        [
            # Scenario 1 #
            # With global permissions on Dags
            (
                "GET",
                None,
                None,
                [(ACTION_CAN_READ, RESOURCE_DAG)],
                True,
            ),
            # Without permission on DAGs
            (
                "GET",
                None,
                None,
                [(ACTION_CAN_READ, "resource_test")],
                False,
            ),
            # With specific DAG permissions but no specific DAG requested
            (
                "GET",
                None,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id")],
                True,
            ),
            # With multiple specific DAG permissions, no specific DAG requested
            (
                "GET",
                None,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, "DAG:test_dag_id2")],
                True,
            ),
            # With specific DAG permissions and wrong method
            (
                "POST",
                None,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id")],
                False,
            ),
            # With correct POST permissions
            (
                "POST",
                None,
                None,
                [(ACTION_CAN_CREATE, RESOURCE_DAG)],
                True,
            ),
            # Mixed permissions - some DAG, some non-DAG
            (
                "GET",
                None,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, "resource_test")],
                True,
            ),
            # DAG sub-entity with specific DAG permissions but no specific DAG requested
            (
                "GET",
                DagAccessEntity.RUN,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, RESOURCE_DAG_RUN)],
                True,
            ),
            # DAG sub-entity access with no DAG permissions, no specific DAG requested
            (
                "GET",
                DagAccessEntity.RUN,
                None,
                [(ACTION_CAN_READ, RESOURCE_DAG_RUN)],
                False,
            ),
            # DAG sub-entity with specific DAG permissions but missing sub-entity permission
            (
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id")],
                False,
            ),
            # Multiple DAG access entities with proper permissions
            (
                "DELETE",
                DagAccessEntity.TASK,
                None,
                [(ACTION_CAN_EDIT, "DAG:test_dag_id"), (ACTION_CAN_DELETE, RESOURCE_TASK_INSTANCE)],
                True,
            ),
            # User with specific DAG permissions but wrong method for sub-entity
            (
                "POST",
                DagAccessEntity.RUN,
                None,
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, RESOURCE_DAG_RUN)],
                False,
            ),
            # Scenario 2 #
            # On specific DAG with global permissions on Dags
            (
                "GET",
                None,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, RESOURCE_DAG)],
                True,
            ),
            # With permission on a specific DAG
            (
                "GET",
                None,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, "DAG:test_dag_id2")],
                True,
            ),
            # Without permission on a specific DAG (wrong method)
            (
                "POST",
                None,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, "DAG:test_dag_id")],
                False,
            ),
            # Without permission on a specific DAG
            (
                "GET",
                None,
                DagDetails(id="test_dag_id2"),
                [(ACTION_CAN_READ, "DAG:test_dag_id")],
                False,
            ),
            # Scenario 3 #
            # With global permissions on DAGs
            (
                "GET",
                DagAccessEntity.RUN,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, RESOURCE_DAG), (ACTION_CAN_READ, RESOURCE_DAG_RUN)],
                True,
            ),
            # Without read permissions on a specific DAG
            (
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, RESOURCE_TASK_INSTANCE)],
                False,
            ),
            # With read permissions on a specific DAG but not on the DAG run
            (
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, RESOURCE_TASK_INSTANCE)],
                False,
            ),
            # With read permissions on a specific DAG and on the DAG run
            (
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                DagDetails(id="test_dag_id"),
                [
                    (ACTION_CAN_READ, "DAG:test_dag_id"),
                    (ACTION_CAN_READ, RESOURCE_TASK_INSTANCE),
                    (ACTION_CAN_READ, RESOURCE_DAG_RUN),
                ],
                True,
            ),
            # With edit permissions on a specific DAG and delete on the DAG access entity
            (
                "DELETE",
                DagAccessEntity.TASK,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_EDIT, "DAG:test_dag_id"), (ACTION_CAN_DELETE, RESOURCE_TASK_INSTANCE)],
                True,
            ),
            # With edit permissions on a specific DAG and create on the DAG access entity
            (
                "POST",
                DagAccessEntity.RUN,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_EDIT, "DAG:test_dag_id"), (ACTION_CAN_CREATE, RESOURCE_DAG_RUN)],
                True,
            ),
            # Without permissions to edit the DAG
            (
                "POST",
                DagAccessEntity.RUN,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_CREATE, RESOURCE_DAG_RUN)],
                False,
            ),
            # Without read permissions on a specific DAG
            (
                "GET",
                DagAccessEntity.TASK_LOGS,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, RESOURCE_TASK_INSTANCE)],
                False,
            ),
            # Use deprecated prefix "DAG Run" to assign permissions specifically on dag runs
            (
                "GET",
                DagAccessEntity.RUN,
                DagDetails(id="test_dag_id"),
                [(ACTION_CAN_READ, "DAG:test_dag_id"), (ACTION_CAN_READ, "DAG Run:test_dag_id")],
                True,
            ),
        ],
    )
    def test_is_authorized_dag(
        self,
        method,
        dag_access_entity,
        dag_details,
        user_permissions,
        expected_result,
        auth_manager_with_appbuilder,
    ):
        user = Mock()
        user.perms = user_permissions
        user.id = 1
        result = auth_manager_with_appbuilder.is_authorized_dag(
            method=method, access_entity=dag_access_entity, details=dag_details, user=user
        )
        assert result == expected_result

    @pytest.mark.skipif(
        AIRFLOW_V_3_1_PLUS is not True, reason="HITL test will be skipped if Airflow version < 3.1.0"
    )
    @pytest.mark.parametrize(
        ("method", "dag_access_entity", "dag_details", "user_permissions", "expected_result"),
        HITL_ENDPOINT_TESTS if AIRFLOW_V_3_1_PLUS else [],
    )
    @mock.patch.object(FabAuthManager, "get_authorized_dag_ids")
    def test_is_authorized_dag_hitl_detail(
        self,
        mock_get_authorized_dag_ids,
        method,
        dag_access_entity,
        dag_details,
        user_permissions,
        expected_result,
        auth_manager_with_appbuilder,
    ):
        dag_permissions = [perm[1] for perm in user_permissions if perm[1].startswith("DAG:")]
        dag_ids = {perm.replace("DAG:", "") for perm in dag_permissions}
        mock_get_authorized_dag_ids.return_value = dag_ids

        user = Mock()
        user.perms = user_permissions
        user.id = 1
        result = auth_manager_with_appbuilder.is_authorized_dag(
            method=method, access_entity=dag_access_entity, details=dag_details, user=user
        )
        assert result == expected_result

    @pytest.mark.parametrize(
        ("access_view", "user_permissions", "expected_result"),
        [
            # With permission (jobs)
            (
                AccessView.JOBS,
                [(ACTION_CAN_READ, RESOURCE_JOB)],
                True,
            ),
            # With permission (plugins)
            (
                AccessView.PLUGINS,
                [(ACTION_CAN_READ, RESOURCE_PLUGIN)],
                True,
            ),
            # With permission (providers)
            (
                AccessView.PROVIDERS,
                [(ACTION_CAN_READ, RESOURCE_PROVIDER)],
                True,
            ),
            # With permission (triggers)
            (
                AccessView.TRIGGERS,
                [(ACTION_CAN_READ, RESOURCE_TRIGGER)],
                True,
            ),
            # With permission (website)
            (
                AccessView.WEBSITE,
                [(ACTION_CAN_READ, RESOURCE_WEBSITE)],
                True,
            ),
            # Without permission
            (
                AccessView.WEBSITE,
                [(ACTION_CAN_READ, "resource_test"), (ACTION_CAN_CREATE, RESOURCE_WEBSITE)],
                False,
            ),
            # Without permission
            (
                AccessView.WEBSITE,
                [(ACTION_CAN_READ, RESOURCE_TRIGGER)],
                False,
            ),
            # Docs (positive)
            (
                AccessView.DOCS,
                [(ACTION_CAN_ACCESS_MENU, RESOURCE_DOCS)],
                True,
            ),
            # Without permission
            (
                AccessView.DOCS,
                [(ACTION_CAN_READ, RESOURCE_DOCS)],
                False,
            ),
            # Dag bundles are their own resource, not a side effect of reading every Dag
            *(
                [
                    (DAG_BUNDLES_ACCESS_VIEW, [(ACTION_CAN_READ, RESOURCE_DAG_BUNDLE)], True),
                    (DAG_BUNDLES_ACCESS_VIEW, [(ACTION_CAN_READ, RESOURCE_DAG)], False),
                ]
                if DAG_BUNDLES_ACCESS_VIEW is not None
                else []
            ),
        ],
    )
    def test_is_authorized_view(self, access_view, user_permissions, expected_result, auth_manager):
        user = Mock()
        user.perms = user_permissions
        result = auth_manager.is_authorized_view(access_view=access_view, user=user)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "resource_name", "user_permissions", "expected_result"),
        [
            (
                "GET",
                "custom_resource",
                [(ACTION_CAN_READ, "custom_resource")],
                True,
            ),
            (
                "GET",
                "custom_resource",
                [(ACTION_CAN_EDIT, "custom_resource")],
                False,
            ),
            (
                "GET",
                "custom_resource",
                [(ACTION_CAN_READ, "custom_resource2")],
                False,
            ),
            (
                "DUMMY",
                "custom_resource",
                [("DUMMY", "custom_resource")],
                True,
            ),
        ],
    )
    def test_is_authorized_custom_view(
        self,
        method: ResourceMethod | str,
        resource_name: str,
        user_permissions,
        expected_result,
        auth_manager,
    ):
        user = Mock()
        user.perms = user_permissions
        result = auth_manager.is_authorized_custom_view(method=method, resource_name=resource_name, user=user)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("menu_items", "user_permissions", "expected_result"),
        [
            (
                [MenuItem.ASSETS, MenuItem.DAGS],
                [(ACTION_CAN_ACCESS_MENU, RESOURCE_ASSET), (ACTION_CAN_ACCESS_MENU, RESOURCE_DAG)],
                [MenuItem.ASSETS, MenuItem.DAGS],
            ),
            (
                [MenuItem.ASSETS, MenuItem.DAGS],
                [(ACTION_CAN_READ, RESOURCE_ASSET), (ACTION_CAN_READ, RESOURCE_DAG)],
                [],
            ),
            (
                [MenuItem.AUDIT_LOG, MenuItem.VARIABLES],
                [(ACTION_CAN_ACCESS_MENU, RESOURCE_AUDIT_LOG), (ACTION_CAN_READ, RESOURCE_VARIABLE)],
                [MenuItem.AUDIT_LOG],
            ),
            *(
                [
                    (
                        [MenuItem.DEADLINES],
                        [(ACTION_CAN_ACCESS_MENU, RESOURCE_DAG_RUN)],
                        [MenuItem.DEADLINES],
                    )
                ]
                if hasattr(MenuItem, "DEADLINES")
                else []
            ),
            *(
                [
                    (
                        [MenuItem.REQUIRED_ACTIONS],
                        [(ACTION_CAN_ACCESS_MENU, RESOURCE_HITL_DETAIL), (ACTION_CAN_READ, RESOURCE_DAG)],
                        [],
                    )
                ]
                if hasattr(MenuItem, "REQUIRED_ACTIONS")
                else []
            ),
            # The menu entry follows the bundle resource where Airflow has the bundles view, and Dag
            # access on Airflow 3.4.0, which has only the menu item.
            *(
                [
                    (
                        [MenuItem.DAG_BUNDLES],
                        [(ACTION_CAN_ACCESS_MENU, RESOURCE_DAG_BUNDLE)],
                        [MenuItem.DAG_BUNDLES] if DAG_BUNDLES_ACCESS_VIEW is not None else [],
                    ),
                    (
                        [MenuItem.DAG_BUNDLES],
                        [(ACTION_CAN_ACCESS_MENU, RESOURCE_DAG)],
                        [] if DAG_BUNDLES_ACCESS_VIEW is not None else [MenuItem.DAG_BUNDLES],
                    ),
                ]
                if hasattr(MenuItem, "DAG_BUNDLES")
                else []
            ),
            (
                [],
                [],
                [],
            ),
        ],
    )
    def test_filter_authorized_menu_items(
        self,
        menu_items: list[MenuItem],
        user_permissions,
        expected_result,
        auth_manager,
    ):
        user = Mock()
        user.perms = user_permissions
        result = auth_manager.filter_authorized_menu_items(menu_items, user=user)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "user_permissions", "expected_result"),
        [
            ("GET", [(ACTION_CAN_READ, RESOURCE_ASSET)], {1, 2}),
            ("GET", [(ACTION_CAN_READ, RESOURCE_DAG)], set()),
            ("PUT", [(ACTION_CAN_EDIT, RESOURCE_ASSET)], {1, 2}),
            ("PUT", [(ACTION_CAN_READ, RESOURCE_ASSET)], set()),
        ],
    )
    def test_get_authorized_assets(self, method, user_permissions, expected_result, auth_manager):
        user = Mock(spec=User)
        user.perms = user_permissions
        session = Mock(spec=Session)
        session.execute.return_value.scalars.return_value.all.return_value = [1, 2]
        result = auth_manager.get_authorized_assets(user=user, method=method, session=session)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "user_permissions", "expected_result"),
        [
            ("GET", [(ACTION_CAN_READ, RESOURCE_CONNECTION)], {"conn1", "conn2"}),
            ("GET", [(ACTION_CAN_READ, RESOURCE_DAG)], set()),
            ("PUT", [(ACTION_CAN_EDIT, RESOURCE_CONNECTION)], {"conn1", "conn2"}),
            ("PUT", [(ACTION_CAN_READ, RESOURCE_CONNECTION)], set()),
        ],
    )
    def test_get_authorized_connections(self, method, user_permissions, expected_result, auth_manager):
        user = Mock(spec=User)
        user.perms = user_permissions
        session = Mock(spec=Session)
        session.execute.return_value.scalars.return_value.all.return_value = ["conn1", "conn2"]
        result = auth_manager.get_authorized_connections(user=user, method=method, session=session)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "user_permissions", "expected_results"),
        [
            # Scenario 1
            # With global read permissions on Dags
            (
                "GET",
                [(ACTION_CAN_READ, RESOURCE_DAG)],
                {"test_dag1", "test_dag2", "Connections"},
            ),
            # Scenario 2
            # With global edit permissions on Dags
            (
                "PUT",
                [(ACTION_CAN_EDIT, RESOURCE_DAG)],
                {"test_dag1", "test_dag2", "Connections"},
            ),
            # Scenario 3
            # With DAG-specific permissions
            (
                "GET",
                [(ACTION_CAN_READ, "DAG:test_dag1")],
                {"test_dag1"},
            ),
            # Scenario 4
            # With no permissions
            (
                "GET",
                [],
                set(),
            ),
            # Scenario 5
            # With read permissions but edit is requested
            (
                "PUT",
                [(ACTION_CAN_READ, RESOURCE_DAG)],
                set(),
            ),
            # Scenario 7
            # With read permissions but edit is requested
            (
                "PUT",
                [(ACTION_CAN_READ, "DAG:test_dag1")],
                set(),
            ),
            # Scenario 8
            # With DAG-specific permissions
            (
                "PUT",
                [(ACTION_CAN_EDIT, "DAG:test_dag1"), (ACTION_CAN_EDIT, "DAG:test_dag2")],
                {"test_dag1", "test_dag2"},
            ),
            # Scenario 9
            # With non-DAG related permissions
            (
                "GET",
                [(ACTION_CAN_READ, "DAG:test_dag1"), (ACTION_CAN_READ, RESOURCE_CONNECTION)],
                {"test_dag1"},
            ),
        ],
    )
    @pytest.mark.parametrize("as_public_user", [False, True], ids=["db-user", "public-user"])
    @pytest.mark.asyncio
    async def test_get_authorized_dag_ids(
        self,
        method,
        user_permissions,
        expected_results,
        as_public_user,
        auth_manager_with_appbuilder,
        flask_app,
        dag_maker,
    ):
        with dag_maker("test_dag1"):
            EmptyOperator(task_id="task1")
        if AIRFLOW_V_3_1_PLUS:
            sync_dag_to_db(dag_maker.dag)
        with dag_maker("test_dag2"):
            EmptyOperator(task_id="task2")
        if AIRFLOW_V_3_1_PLUS:
            sync_dag_to_db(dag_maker.dag)
        with dag_maker("Connections"):
            EmptyOperator(task_id="task3")
        if AIRFLOW_V_3_1_PLUS:
            sync_dag_to_db(dag_maker.dag)
        dag_maker.session.commit()
        dag_maker.session.close()

        auth_manager_with_appbuilder.security_manager.sync_perm_for_dag("test_dag1")
        auth_manager_with_appbuilder.security_manager.sync_perm_for_dag("test_dag2")

        if as_public_user:
            delete_role(flask_app, "test")
            create_role(flask_app, "test", user_permissions)
            with conf_vars({("fab", "auth_role_public"): "test"}):
                user = await auth_manager_with_appbuilder.build_public_user()
        else:
            user = create_user(
                flask_app,
                username="username",
                role_name="test",
                permissions=user_permissions,
            )

        try:
            results = auth_manager_with_appbuilder.get_authorized_dag_ids(user=user, method=method)
        finally:
            delete_user(flask_app, "username")
            delete_role(flask_app, "test")

        assert results == expected_results

    def test_get_authorized_dag_ids_reads_cached_user_permissions(
        self, auth_manager_with_appbuilder, flask_app, dag_maker
    ):
        for dag_id in ("test_dag1", "test_dag2"):
            with dag_maker(dag_id):
                EmptyOperator(task_id="task")
            if AIRFLOW_V_3_1_PLUS:
                sync_dag_to_db(dag_maker.dag)
        dag_maker.session.commit()
        dag_maker.session.close()

        security_manager = auth_manager_with_appbuilder.security_manager
        security_manager.sync_perm_for_dag("test_dag1")
        security_manager.sync_perm_for_dag("test_dag2")
        user = create_user(
            flask_app,
            username="username",
            role_name="test",
            permissions=[(ACTION_CAN_READ, "DAG:test_dag1")],
        )
        try:
            # Load the permissions as deserialize_user's cached user would hold them.
            assert user.perms == {(ACTION_CAN_READ, "DAG:test_dag1")}
            security_manager.add_permission_to_role(
                security_manager.find_role("test"),
                security_manager.get_permission(ACTION_CAN_READ, "DAG:test_dag2"),
            )

            results = auth_manager_with_appbuilder.get_authorized_dag_ids(user=user, method="GET")
        finally:
            delete_user(flask_app, "username")
            delete_role(flask_app, "test")

        assert results == {"test_dag1"}

    @pytest.mark.parametrize(
        ("method", "user_permissions", "expected_result"),
        [
            ("GET", [(ACTION_CAN_READ, RESOURCE_POOL)], {"pool1", "pool2"}),
            ("GET", [(ACTION_CAN_READ, RESOURCE_DAG)], set()),
            ("PUT", [(ACTION_CAN_EDIT, RESOURCE_POOL)], {"pool1", "pool2"}),
            ("PUT", [(ACTION_CAN_READ, RESOURCE_POOL)], set()),
        ],
    )
    def test_get_authorized_pools(self, method, user_permissions, expected_result, auth_manager):
        user = Mock(spec=User)
        user.perms = user_permissions
        session = Mock(spec=Session)
        session.execute.return_value.scalars.return_value.all.return_value = ["pool1", "pool2"]
        result = auth_manager.get_authorized_pools(user=user, method=method, session=session)
        assert result == expected_result

    @pytest.mark.parametrize(
        ("method", "user_permissions", "expected_result"),
        [
            ("GET", [(ACTION_CAN_READ, RESOURCE_VARIABLE)], {"var1", "var2"}),
            ("GET", [(ACTION_CAN_READ, RESOURCE_DAG)], set()),
            ("PUT", [(ACTION_CAN_EDIT, RESOURCE_VARIABLE)], {"var1", "var2"}),
            ("PUT", [(ACTION_CAN_READ, RESOURCE_VARIABLE)], set()),
        ],
    )
    def test_get_authorized_variables(self, method, user_permissions, expected_result, auth_manager):
        user = Mock(spec=User)
        user.perms = user_permissions
        session = Mock(spec=Session)
        session.execute.return_value.scalars.return_value.all.return_value = ["var1", "var2"]
        result = auth_manager.get_authorized_variables(user=user, method=method, session=session)
        assert result == expected_result

    def test_security_manager_return_fab_security_manager_override(self, auth_manager_with_appbuilder):
        assert isinstance(auth_manager_with_appbuilder.security_manager, FabAirflowSecurityManagerOverride)

    def test_security_manager_return_custom_provided(self, flask_app, auth_manager_with_appbuilder):
        class TestSecurityManager(FabAirflowSecurityManagerOverride):
            pass

        flask_app.config["SECURITY_MANAGER_CLASS"] = TestSecurityManager
        # Invalidate the cache
        del auth_manager_with_appbuilder.__dict__["security_manager"]
        assert isinstance(auth_manager_with_appbuilder.security_manager, TestSecurityManager)

    def test_security_manager_wrong_inheritance_raise_exception(
        self, flask_app, auth_manager_with_appbuilder
    ):
        class TestSecurityManager:
            pass

        flask_app.config["SECURITY_MANAGER_CLASS"] = TestSecurityManager
        # Invalidate the cache
        del auth_manager_with_appbuilder.__dict__["security_manager"]
        with pytest.raises(
            AirflowConfigException,
            match="Your CUSTOM_SECURITY_MANAGER must extend FabAirflowSecurityManagerOverride.",
        ):
            auth_manager_with_appbuilder.security_manager

    def test_get_url_login(self, auth_manager):
        result = auth_manager.get_url_login()
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/"

    def test_get_url_login_with_next_url(self, auth_manager):
        next_url = "http://localhost:8080/dags/example_dag/runs/manual__2026-05-20/tasks/example_task"
        result = auth_manager.get_url_login(next_url=next_url)
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/?{urlencode({'next': next_url})}"

    def test_get_url_login_without_next_url_kwarg(self, auth_manager):
        # Callers that don't pass next_url (or pass an empty one) must keep getting the
        # bare login url, matching the pre-existing behavior relied on elsewhere.
        result = auth_manager.get_url_login(next_url=None)
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/"

    def test_get_url_logout(self, auth_manager):
        result = auth_manager.get_url_logout()
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout"

    @mock.patch.object(FabAuthManager, "_is_authorized", return_value=True)
    def test_get_extra_menu_items(self, _, auth_manager_with_appbuilder, flask_app):
        result = auth_manager_with_appbuilder.get_extra_menu_items(user=Mock())
        assert len(result) == 5
        assert all(item.href.startswith(AUTH_MANAGER_FASTAPI_APP_PREFIX) for item in result)

    def test_get_db_manager(self, auth_manager):
        result = auth_manager.get_db_manager()
        assert result == "airflow.providers.fab.auth_manager.models.db.FABDBManager"


@pytest.mark.db_test
@pytest.mark.parametrize("skip_init", [False, True])
@conf_vars(
    {("database", "external_db_managers"): "airflow.providers.fab.auth_manager.models.db.FABDBManager"}
)
@mock.patch("airflow.providers_manager.ProvidersManager")
@mock.patch("airflow.providers.fab.auth_manager.models.db.FABDBManager")
@mock.patch("airflow.utils.db.create_global_lock", new=MagicMock)
@mock.patch("airflow.utils.db.drop_airflow_models")
@mock.patch("airflow.utils.db.drop_airflow_moved_tables")
@mock.patch("airflow.utils.db.initdb")
@mock.patch("airflow.settings.engine")
def test_resetdb(
    mock_engine,
    mock_init,
    mock_drop_moved,
    mock_drop_airflow,
    mock_fabdb_manager,
    mock_pm,
    skip_init,
):
    mock_pm.return_value.db_managers = []
    # Mock as non-MySQL to use the simpler PostgreSQL/SQLite path
    mock_engine.dialect.name = "postgresql"
    mock_connect = mock_engine.connect.return_value

    session_mock = MagicMock()
    resetdb(session=session_mock, skip_init=skip_init)

    # In the non-MySQL path, drop functions are called with the raw connection
    mock_drop_airflow.assert_called_once_with(mock_connect)
    mock_drop_moved.assert_called_once_with(mock_connect)
    if skip_init:
        mock_init.assert_not_called()
    else:
        mock_init.assert_called_once()


@pytest.mark.db_test
class TestTokenGeneration:
    """
    A token carries the ``token_generation`` its user had when it was issued, and is accepted only
    while it still matches. Password changes and resets increment it.
    """

    # Issuing

    @mock.patch.object(
        FabAirflowSecurityManagerOverride,
        "update_user_auth_stat",
        autospec=True,
        side_effect=FabAirflowSecurityManagerOverride.update_user_auth_stat,
    )
    def test_login_racing_password_change_issues_token_for_the_generation_it_read(
        self, mock_update_user_auth_stat, flask_app, auth_manager_with_appbuilder
    ):
        """
        A login that checked the old password issues a token for the generation it read, so a
        password change committed before the token is issued still ends it.
        """
        user_id = create_user(flask_app, "test_login_race").id
        security_manager = auth_manager_with_appbuilder.security_manager
        record_login = mock_update_user_auth_stat.side_effect

        def change_password_then_record_login(sm, user, success=True):
            with settings.engine.begin() as connection:
                connection.execute(
                    update(User).where(User.id == user_id).values(token_generation=User.token_generation + 1)
                )
            record_login(sm, user, success)

        mock_update_user_auth_stat.side_effect = change_password_then_record_login
        user = security_manager.auth_user_db("test_login_race", "test_login_race", rotate_session_id=False)
        token = auth_manager_with_appbuilder.serialize_user(user)
        auth_manager_with_appbuilder.cache.clear()

        assert _get_stored_token_generation(user_id) == 1
        with pytest.raises(ValueError, match=ISSUED_BEFORE_PASSWORD_CHANGE):
            auth_manager_with_appbuilder.deserialize_user(token)

    def test_concurrent_password_updates_both_increment_token_generation(
        self, flask_app, auth_manager_with_appbuilder
    ):
        """
        Two password changes made on copies of the user loaded before either commits both count.

        Otherwise the second change would write the value the first one did, and a token issued
        between the two changes would survive the second.
        """
        user_id = create_user(flask_app, "test_concurrent_password_updates").id
        security_manager = auth_manager_with_appbuilder.security_manager

        with Session(settings.engine) as first, Session(settings.engine) as second:
            first_copy, second_copy = first.get(User, user_id), second.get(User, user_id)
            security_manager.set_user_password(first_copy, "first-password")
            security_manager.set_user_password(second_copy, "second-password")
            first.commit()
            second.commit()

        assert _get_stored_token_generation(user_id) == 2

    # Checking, on both the synchronous and the asynchronous path

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cached", "stored", "token_generation", "accepted", "user_reads"),
        [
            pytest.param(1, 1, 1, True, 0, id="same-as-cached-user"),
            pytest.param(1, 1, 0, False, 0, id="older-than-cached-user"),
            pytest.param(1, 2, 2, True, 1, id="newer-than-cached-user"),
            pytest.param(1, 1, 2, False, 1, id="newer-than-stored-user"),
            pytest.param(0, 0, None, True, 0, id="no-claim-before-any-password-change"),
            pytest.param(1, 1, None, False, 0, id="no-claim-after-a-password-change"),
        ],
    )
    async def test_compares_token_generation(
        self,
        flask_app,
        auth_manager_with_appbuilder,
        deserialize,
        cached,
        stored,
        token_generation,
        accepted,
        user_reads,
    ):
        """
        Tokens are compared with the cached user, which is re-read only when the token is newer.

        ``cached`` and ``stored`` are the user's ``token_generation`` in the cache and in the
        database. A token without the claim was issued before it existed and counts as 0.
        """
        user_id = create_user(flask_app, "test_token_generation").id
        _set_stored_token_generation(user_id, cached)
        auth_manager_with_appbuilder.cache.clear()
        await deserialize({"sub": str(user_id), "token_generation": cached})
        _set_stored_token_generation(user_id, stored)
        token = {"sub": str(user_id)}
        if token_generation is not None:
            token["token_generation"] = token_generation

        outcome = (
            nullcontext() if accepted else pytest.raises(ValueError, match=ISSUED_BEFORE_PASSWORD_CHANGE)
        )
        with assert_queries_count(user_reads * QUERIES_PER_USER_READ), outcome:
            assert (await deserialize(token)).id == user_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize("token_generation", ["0", 0.0, True, None], ids=["str", "float", "bool", "null"])
    async def test_rejects_non_integer_token_generation(self, flask_app, deserialize, token_generation):
        """A claim that is not an integer fails as an invalid token rather than a server error."""
        user_id = create_user(flask_app, "test_invalid_token_generation").id

        with pytest.raises(ValueError, match="has an invalid token_generation claim"):
            await deserialize({"sub": str(user_id), "token_generation": token_generation})

    @pytest.mark.asyncio
    async def test_token_issued_after_password_change_ends_earlier_tokens_at_once(
        self, flask_app, auth_manager_with_appbuilder, deserialize
    ):
        """
        A token issued after a password change works right away, even where the cached user predates
        the change, and from then on earlier tokens fail without waiting for the cache to expire.

        The change is written to the database only: a change made by another process, such as the
        CLI or another API server, leaves this process's cache as it was.
        """
        user_id = create_user(flask_app, "test_stale_cache").id
        old_token = {"sub": str(user_id), "token_generation": 0}
        new_token = {"sub": str(user_id), "token_generation": 1}
        auth_manager_with_appbuilder.cache.clear()
        await deserialize(old_token)
        _set_stored_token_generation(user_id, 1)

        with assert_queries_count(QUERIES_PER_USER_READ):
            assert (await deserialize(new_token)).id == user_id
            with pytest.raises(ValueError, match=ISSUED_BEFORE_PASSWORD_CHANGE):
                await deserialize(old_token)

    @pytest.mark.asyncio
    async def test_failed_reload_does_not_keep_outdated_cached_user(
        self, flask_app, auth_manager_with_appbuilder, deserialize
    ):
        """
        When re-reading the user for a newer token fails, the outdated cached user is dropped too.

        Here the user was deactivated after a password change made by another process, so earlier
        tokens must fail as well instead of matching the user cached before the change.
        """
        user_id = create_user(flask_app, "test_failed_reload").id
        old_token = {"sub": str(user_id), "token_generation": 0}
        auth_manager_with_appbuilder.cache.clear()
        await deserialize(old_token)
        with create_session() as session:
            session.execute(update(User).where(User.id == user_id).values(token_generation=1, active=False))

        with pytest.raises(ValueError, match="is not active"):
            await deserialize({"sub": str(user_id), "token_generation": 1})
        with pytest.raises(ValueError, match="is not active"):
            await deserialize(old_token)

    @mock.patch.object(
        FabAuthManager,
        "cache",
        new_callable=lambda: TTLCache(maxsize=1024, ttl=10, timer=count(step=6).__next__),
    )
    @pytest.mark.asyncio
    async def test_newer_token_accepted_when_cached_user_expires_as_it_is_dropped(
        self, _, flask_app, deserialize
    ):
        """
        A cached user that expires between being read and being dropped as outdated does not turn a
        newer token into a failure.

        Every read of the cache's clock moves it forward by more than half the TTL, so the cached
        user is still valid when it is read and has expired by the time it is dropped.
        """
        user_id = create_user(flask_app, "test_expiring_cached_user").id
        await deserialize({"sub": str(user_id), "token_generation": 0})
        _set_stored_token_generation(user_id, 1)

        user = await deserialize({"sub": str(user_id), "token_generation": 1})

        assert user.token_generation == 1

    # The user cache: updates made by this process, and concurrent requests

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "update_password",
        [pytest.param(_change_password, id="change"), pytest.param(_reset_password, id="reset")],
    )
    async def test_password_update_ends_earlier_tokens_at_once(
        self, flask_app, auth_manager_with_appbuilder, update_password
    ):
        """After a password change or reset, earlier tokens fail at once on the API server that made it."""
        user = create_user(flask_app, "test_password_update")
        old_token = auth_manager_with_appbuilder.serialize_user(user)
        auth_manager_with_appbuilder.cache.clear()
        await auth_manager_with_appbuilder.deserialize_user_async(old_token)

        update_password(auth_manager_with_appbuilder, "test_password_update")

        with pytest.raises(ValueError, match=ISSUED_BEFORE_PASSWORD_CHANGE):
            await auth_manager_with_appbuilder.deserialize_user_async(old_token)

    @pytest.mark.asyncio
    async def test_role_update_applies_at_once(self, flask_app, auth_manager_with_appbuilder):
        """Roles changed through the users API apply to the next request, not after the cache expires."""
        user = create_user(flask_app, "test_role_update", role_name="test_role_update_before")
        create_role(flask_app, "test_role_update_after")
        token = auth_manager_with_appbuilder.serialize_user(user)
        auth_manager_with_appbuilder.cache.clear()
        await auth_manager_with_appbuilder.deserialize_user_async(token)

        FABAuthManagerUsers.update_user(
            "test_role_update",
            UserPatchBody(roles=[RoleRef(name="test_role_update_after")]),
            update_mask="roles",
            caller=Mock(spec=User),
        )

        roles = (await auth_manager_with_appbuilder.deserialize_user_async(token)).roles
        assert [role.name for role in roles] == ["test_role_update_after"]

    @mock.patch.object(FabAuthManager, "cache", new_callable=_LockCheckingCache)
    @pytest.mark.asyncio
    async def test_cache_is_accessed_only_under_cache_lock(
        self, cache, flask_app, auth_manager_with_appbuilder
    ):
        """
        Every read and write of the user cache holds ``cache_lock``: caching a user on either path,
        dropping it for a newer token, and dropping it after a user update.
        """
        user_id = create_user(flask_app, "test_cache_lock").id

        auth_manager_with_appbuilder.deserialize_user({"sub": str(user_id), "token_generation": 0})
        _set_stored_token_generation(user_id, 1)
        await auth_manager_with_appbuilder.deserialize_user_async(
            {"sub": str(user_id), "token_generation": 1}
        )
        assert user_id in cache
        _change_password(auth_manager_with_appbuilder, "test_cache_lock")

        assert user_id not in cache

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_session_async", autospec=True)
    @pytest.mark.asyncio
    async def test_newer_token_waiting_for_outdated_load_reloads(
        self, mock_create_session_async, flask_app, auth_manager_with_appbuilder
    ):
        """
        A token that waits for another request to load its user does not take what that load cached
        when the load read the user from before a password change the token was issued after.
        """
        user_id = create_user(flask_app, "test_outdated_load").id
        auth_manager_with_appbuilder.cache.clear()
        first_load_read = asyncio.Event()
        release_first_load = asyncio.Event()

        @asynccontextmanager
        async def create_session_then_hold_first_load():
            async with create_session_async() as session:
                yield session
            if not first_load_read.is_set():
                first_load_read.set()
                await release_first_load.wait()

        mock_create_session_async.side_effect = create_session_then_hold_first_load
        old_request = asyncio.create_task(
            auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user_id), "token_generation": 0})
        )
        await first_load_read.wait()
        _set_stored_token_generation(user_id, 1)
        new_request = asyncio.create_task(
            auth_manager_with_appbuilder.deserialize_user_async({"sub": str(user_id), "token_generation": 1})
        )
        # Lets the new request run until it waits for the old request's load.
        await asyncio.sleep(0)
        release_first_load.set()
        old_user, new_user = await asyncio.gather(old_request, new_request)

        assert (old_user.token_generation, new_user.token_generation) == (0, 1)

    # Flask sessions

    @conf_vars(
        {
            ("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
            ("fab", "session_backend"): "securecookie",
        }
    )
    def test_session_from_before_password_reset_no_longer_issues_api_tokens(self):
        """
        The login page issues API tokens from a Flask session only while the session matches the
        user's ``token_generation``, so a ``securecookie`` session cannot outlive a password reset.
        """
        app = create_app(enable_plugins=False)
        app.config["WTF_CSRF_ENABLED"] = False
        # Requests run outside this test's app context: a request reuses an active app context,
        # and with it the user Flask-Login cached in ``g`` by an earlier request.
        with app.app_context():
            user_id = create_user(app, "test_session_reset").id
        old_session = client_with_login(app, username="test_session_reset", password="test_session_reset")
        assert _get_issued_api_token(old_session.get("/login/"))

        with app.app_context():
            assert app.appbuilder.sm.reset_password(user_id, "new-password")

        assert _get_issued_api_token(old_session.get("/login/")) is None
        new_session = client_with_login(app, username="test_session_reset", password="new-password")
        assert _get_issued_api_token(new_session.get("/login/"))


@pytest.mark.db_test
@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS,
    reason="Compat matrix against Airflow < 3.1 uses NullPool, which does not track checked-out connections.",
)
class TestDeserializeUserSessionLifecycle:
    def test_no_connection_checked_out_after_deserialize_user(self, flask_app, auth_manager_with_appbuilder):
        user = create_user(flask_app, "session_lifecycle_test_user")
        try:
            settings.engine.dispose()
            auth_manager_with_appbuilder.cache.clear()

            result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})
            assert result.id == user.id

            assert settings.engine.pool.checkedout() == 0, (
                "deserialize_user left a connection checked out — session was not closed"
            )
        finally:
            delete_user(flask_app, "session_lifecycle_test_user")


@pytest.mark.db_test
class TestDeserializeUserSessionCleanup:
    """Test that deserialize_user cleans up the FAB scoped session on database errors.

    Problem:
    When the database connection drops (e.g., PostgreSQL's
    ``idle_in_transaction_session_timeout`` fires), the underlying connection
    becomes invalid. SQLAlchemy raises ``OperationalError`` on the first request
    that hits the dead connection.  The scoped session then enters an invalid
    state.  Any subsequent request that reuses the same thread-local session
    raises ``PendingRollbackError`` — permanently breaking the API server until
    it is restarted.
    """

    @staticmethod
    @contextmanager
    def _patched_session(auth_manager, mock_session):
        """Route both ``self.session`` and ``create_session()`` to *mock_session*."""
        create_session_cm = MagicMock(spec=["__enter__", "__exit__"])
        create_session_cm.__enter__.return_value = mock_session
        create_session_cm.__exit__.return_value = False
        with (
            mock.patch.object(
                type(auth_manager), "session", new_callable=mock.PropertyMock, return_value=mock_session
            ),
            mock.patch(
                "airflow.providers.fab.auth_manager.fab_auth_manager.create_session",
                return_value=create_session_cm,
            ),
        ):
            yield

    @pytest.mark.parametrize(
        "raised_exc",
        [
            OperationalError("server closed the connection unexpectedly", None, Exception()),
            PendingRollbackError(
                "Can't reconnect until invalid transaction is rolled back. "
                "Please rollback() fully before proceeding"
            ),
        ],
        ids=["operational_error", "pending_rollback_error"],
    )
    def test_db_error_calls_session_remove(self, auth_manager_with_appbuilder, raised_exc):
        """session.remove() is called on SQLAlchemy errors before and after retry."""
        mock_session = MagicMock(spec=["scalars", "remove"])
        mock_session.scalars.side_effect = raised_exc
        auth_manager_with_appbuilder.cache.pop(99997, None)

        with self._patched_session(auth_manager_with_appbuilder, mock_session):
            with pytest.raises(type(raised_exc)):
                auth_manager_with_appbuilder.deserialize_user({"sub": "99997"})

        assert mock_session.remove.call_count == 2

    def test_db_error_propagates_when_session_remove_raises(self, auth_manager_with_appbuilder):
        """The original SQLAlchemyError propagates even if session.remove() itself raises."""
        # Arrange — session.scalars raises the original DB error;
        # session.remove raises a secondary error that must be suppressed.
        original_exc = OperationalError("connection dropped", None, Exception())
        mock_session = MagicMock(spec=["scalars", "remove"])
        mock_session.scalars.side_effect = original_exc
        mock_session.remove.side_effect = AttributeError("appbuilder gone")
        auth_manager_with_appbuilder.cache.pop(99997, None)

        with self._patched_session(auth_manager_with_appbuilder, mock_session):
            with pytest.raises(OperationalError):
                auth_manager_with_appbuilder.deserialize_user({"sub": "99997"})

        assert mock_session.remove.call_count == 2

    def test_db_error_retries_once_and_recovers(self, auth_manager_with_appbuilder):
        """A transient DB disconnect is recovered by removing session and retrying once."""
        user = Mock()
        user.id = 99996
        user.token_generation = 0
        original_exc = OperationalError("connection dropped", None, Exception())
        retry_query_result = Mock()
        retry_query_result.one_or_none.return_value = user

        mock_session = MagicMock(spec=["scalars", "remove"])
        mock_session.scalars.side_effect = [original_exc, retry_query_result]
        auth_manager_with_appbuilder.cache.pop(user.id, None)

        with self._patched_session(auth_manager_with_appbuilder, mock_session):
            result = auth_manager_with_appbuilder.deserialize_user({"sub": str(user.id)})

        assert result == user
        assert mock_session.scalars.call_count == 2
        mock_session.remove.assert_called_once()


class TestFabAuthManagerSessionCleanup:
    """Test session cleanup middleware in FAB auth manager FastAPI app.

    Background:
    FAB auth manager's FastAPI app has the following route structure:
    - /token, /logout: FastAPI routes (login_router)
    - /users/*, /roles/*: FastAPI API routes
    - /*: WSGIMiddleware -> Flask App (FAB views like /users/list/, /roles/list/)

    Problem:
    FAB's Flask views (e.g., /users/list/, /roles/list/) use settings.Session
    (SQLAlchemy scoped_session). In a normal Flask app, teardown_appcontext
    automatically calls Session.remove() after each request. However, when Flask
    is mounted via WSGIMiddleware in FastAPI, teardown_appcontext does NOT trigger.

    This leaves database sessions in "idle in transaction" state. When the database
    connection times out (e.g., PostgreSQL's idle_in_transaction_session_timeout),
    subsequent requests reusing the invalidated session raise PendingRollbackError.

    Solution:
    Add a FastAPI middleware that calls Session.remove() in the finally block,
    ensuring session cleanup for ALL requests including those forwarded to Flask via WSGI.
    """

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_app")
    def test_session_cleanup_middleware_on_wsgi_route(self, mock_create_app):
        """Test Session.remove() is called after requests to WSGI-mounted Flask routes.

        This is the critical scenario: requests to Flask AppBuilder views like
        /users/list/ and /roles/list/ go through WSGIMiddleware. Without the
        cleanup middleware, these requests leave sessions in "idle in transaction"
        state, eventually causing PendingRollbackError.
        """
        from unittest.mock import patch

        from fastapi.testclient import TestClient

        # Setup mock Flask app (simulates FAB's Flask app)
        mock_flask_app = MagicMock()
        mock_create_app.return_value = mock_flask_app

        auth_manager = FabAuthManager()
        fastapi_app = auth_manager.get_fastapi_app()

        client = TestClient(fastapi_app, raise_server_exceptions=False)

        with patch("airflow.settings.Session") as mock_session:
            # Request to a path not handled by FastAPI routers goes to WSGIMiddleware -> Flask
            # This simulates accessing /users/list/ or /roles/list/ which caused the original bug
            client.get("/users/list/")

            # Verify Session.remove() was called by the cleanup middleware
            mock_session.remove.assert_called()

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_app")
    def test_session_cleanup_middleware_on_fastapi_route(self, mock_create_app):
        """Test Session.remove() is also called after FastAPI route requests.

        Even though FastAPI routes may not directly use settings.Session,
        the middleware should clean up any session that might have been
        used during request processing (e.g., by dependencies or nested calls).
        """
        from unittest.mock import patch

        from fastapi.testclient import TestClient

        mock_flask_app = MagicMock()
        mock_create_app.return_value = mock_flask_app

        auth_manager = FabAuthManager()
        fastapi_app = auth_manager.get_fastapi_app()

        client = TestClient(fastapi_app, raise_server_exceptions=False)

        with patch("airflow.settings.Session") as mock_session:
            # Request to a FastAPI route (login endpoint)
            client.post("/token", json={"username": "test", "password": "test"})

            # Verify Session.remove() was called
            mock_session.remove.assert_called()


class TestFabAuthManagerSessionCleanupErrorHandling:
    """Test that cleanup_session_middleware handles Session.remove() failures gracefully.

    When the underlying database connection is dead (e.g., MySQL 'Server has gone away',
    PostgreSQL connection timeout), Session.remove() internally attempts a ROLLBACK which
    raises an OperationalError. The middleware should catch and log this error instead of
    propagating it as a 500 Internal Server Error to the client.

    See: https://github.com/apache/airflow/issues/XXXXX
    """

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_app")
    def test_session_remove_db_error_does_not_propagate(self, mock_create_app):
        """When Session.remove() raises OperationalError, request should still succeed.

        Simulates MySQL 'Server has gone away' or similar DB errors during session
        cleanup. The middleware should catch the exception and log a warning.
        """
        from unittest.mock import patch

        from fastapi.testclient import TestClient
        from sqlalchemy.exc import OperationalError

        mock_flask_app = MagicMock()
        mock_create_app.return_value = mock_flask_app

        auth_manager = FabAuthManager()
        fastapi_app = auth_manager.get_fastapi_app()

        client = TestClient(fastapi_app, raise_server_exceptions=False)

        with (
            patch("airflow.settings.Session") as mock_session,
            patch("airflow.providers.fab.auth_manager.fab_auth_manager.log") as mock_log,
        ):
            # Simulate MySQL 'Server has gone away' error on Session.remove()
            mock_session.remove.side_effect = OperationalError(
                "ROLLBACK", {}, Exception("(2006, 'Server has gone away')")
            )

            response = client.get("/users/list/")

            # The request should NOT get a 500 from the middleware error
            # (it may get other status codes from the mock Flask app, but not
            # an unhandled exception from cleanup_session_middleware)
            mock_session.remove.assert_called()
            mock_log.warning.assert_called()
            assert response is not None

    @mock.patch("airflow.providers.fab.auth_manager.fab_auth_manager.create_app")
    def test_session_remove_generic_error_does_not_propagate(self, mock_create_app):
        """Any exception from Session.remove() should be caught during cleanup.

        This covers edge cases beyond OperationalError, such as AttributeError
        when the session registry is in an unexpected state.
        """
        from unittest.mock import patch

        from fastapi.testclient import TestClient

        mock_flask_app = MagicMock()
        mock_create_app.return_value = mock_flask_app

        auth_manager = FabAuthManager()
        fastapi_app = auth_manager.get_fastapi_app()

        client = TestClient(fastapi_app, raise_server_exceptions=False)

        with (
            patch("airflow.settings.Session") as mock_session,
            patch("airflow.providers.fab.auth_manager.fab_auth_manager.log") as mock_log,
        ):
            mock_session.remove.side_effect = RuntimeError("unexpected session error")

            # Should not raise - the middleware catches all exceptions from Session.remove()
            response = client.get("/users/list/")
            mock_session.remove.assert_called()
            mock_log.warning.assert_called()
            assert response is not None
