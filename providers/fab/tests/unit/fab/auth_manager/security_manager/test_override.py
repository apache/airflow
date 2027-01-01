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

from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock, Mock, call, create_autospec

import pytest
import requests
from authlib.jose import JsonWebKey, jwt as authlib_jwt
from authlib.jose.errors import InvalidClaimError
from cachetools import TTLCache
from flask import Flask
from flask_appbuilder import const
from limits import RateLimitItemPerDay, RateLimitItemPerSecond
from sqlalchemy.engine import ScalarResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.providers.common.compat.sdk import AirflowConfigException
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.auth_manager.models import (
    Action,
    Permission,
    Resource,
    Role,
    User,
)
from airflow.providers.fab.auth_manager.security_manager.override import (
    AzureTenantResolutionError,
    FabAirflowSecurityManagerOverride,
    FabException,
)
from airflow.providers.fab.www.extensions.init_appbuilder import AirflowAppBuilder

TENANT_GUID = "72f988bf-86f1-41af-91ab-2d7cd011db47"
OTHER_GUID = "00000000-0000-0000-0000-000000000000"
CLIENT_ID = "app-xyz"


def _create_azure_jwt(
    key,
    iss=f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0",
    aud=CLIENT_ID,
    tid=TENANT_GUID,
    oid="user-oid",
    kid="test-kid",
) -> str:
    token = authlib_jwt.encode(
        {"alg": "RS256", "kid": kid},
        {"iss": iss, "aud": aud, "tid": tid, "oid": oid},
        key,
    )
    return token.decode("utf-8") if isinstance(token, bytes) else token


AUTHENTIK_ISSUER = "https://authentik.example.com/application/o/airflow/"


def _create_authentik_jwt(
    key,
    iss=AUTHENTIK_ISSUER,
    aud=CLIENT_ID,
    sub="user-sub",
    kid="test-kid",
) -> str:
    token = authlib_jwt.encode(
        {"alg": "RS256", "kid": kid},
        {"iss": iss, "aud": aud, "sub": sub},
        key,
    )
    return token.decode("utf-8") if isinstance(token, bytes) else token


def _create_mock_response(*, status_code=200, json_data=None, json_side_effect=None) -> Mock:
    response = Mock(spec=requests.Response)
    response.status_code = status_code
    response.json.return_value = json_data
    response.json.side_effect = json_side_effect
    return response


class EmptySecurityManager(FabAirflowSecurityManagerOverride):
    # noinspection PyMissingConstructor
    # super() not called on purpose to avoid the whole chain of init calls
    def __init__(self):
        self._azure_tenant_guid_cache = {}
        self._azure_tenant_metadata_cache = {}


class TestFabAirflowSecurityManagerOverride:
    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_delete_role_cleans_up_associations_before_delete(self, mock_log):
        """delete_role must remove association rows before the role row itself."""
        sm = EmptySecurityManager()
        role = Mock(spec=Role, id=42, name="TestRole")

        mock_session = Mock(spec=Session)
        mock_scalars = Mock(spec=ScalarResult)
        mock_scalars.first.return_value = role
        mock_session.scalars.return_value = mock_scalars

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            sm.delete_role("TestRole")

        # 4 deletes: permission-role, user-role, group-role, then the role itself
        assert mock_session.execute.call_count == 4
        mock_session.commit.assert_called_once()
        mock_log.info.assert_called_once_with("Deleting role '%s'", "TestRole")

    def test_delete_role_raises_for_missing_role(self):
        """delete_role must raise FabException when the role does not exist."""
        sm = EmptySecurityManager()

        mock_session = Mock(spec=Session)
        mock_scalars = Mock(spec=ScalarResult)
        mock_scalars.first.return_value = None
        mock_session.scalars.return_value = mock_scalars

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            with pytest.raises(FabException, match="Role named 'NoSuchRole' does not exist"):
                sm.delete_role("NoSuchRole")

        mock_session.execute.assert_not_called()
        mock_session.commit.assert_not_called()

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_add_permission_to_role_ignores_duplicate_from_concurrent_worker(self, mock_log):
        sm = EmptySecurityManager()
        role = Mock(spec=Role, id=1, name="test_admin", permissions=[])
        permission = Mock(spec=Permission, id=2)

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))

        sm._is_permission_assigned_to_role = mock.create_autospec(
            sm._is_permission_assigned_to_role, return_value=True
        )

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            sm.add_permission_to_role(role, permission)

        assert mock_session.rollback.mock_calls == [call()]
        assert sm._is_permission_assigned_to_role.mock_calls == [call(role_id=1, permission_view_id=2)]
        assert mock_log.error.mock_calls == []

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_add_permission_to_role_logs_error_when_duplicate_not_persisted(self, mock_log):
        sm = EmptySecurityManager()
        role = Mock(spec=Role, id=1, name="Admin", permissions=[])
        permission = Mock(spec=Permission, id=2)

        mock_session = Mock(spec=Session)
        mock_error = IntegrityError("stmt", {}, Exception("duplicate key"))
        mock_session.commit.side_effect = mock_error

        sm._is_permission_assigned_to_role = mock.create_autospec(
            sm._is_permission_assigned_to_role, return_value=False
        )

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            sm.add_permission_to_role(role, permission)

        mock_session.rollback.assert_called_once_with()
        sm._is_permission_assigned_to_role.assert_called_once_with(role_id=1, permission_view_id=2)
        mock_log.error.assert_called_once_with(
            const.LOGMSG_ERR_SEC_ADD_PERMROLE,
            f"Failed to add '{permission}' permission to the '{role}' role Error: {mock_error}",
        )

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_add_role_returns_existing_on_concurrent_insert(self, mock_log):
        sm = EmptySecurityManager()
        existing_role = Mock(spec=Role, name="Admin")

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))
        sm.find_role = mock.create_autospec(sm.find_role, side_effect=[None, existing_role])

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm.add_role("Admin")

        assert result is existing_role
        assert mock_session.rollback.called
        assert mock_log.error.call_count == 0

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_add_user_returns_none_when_commit_fails(self, mock_log):
        sm = EmptySecurityManager()
        sm._hash_password = mock.create_autospec(sm._hash_password, return_value="hashed")

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm.add_user("alice", "Alice", "Smith", "alice@example.com", password="secret")

        assert result is None
        mock_session.rollback.assert_called_once()
        mock_log.error.assert_called_once()

    @pytest.mark.parametrize(
        ("commit_fails", "found_is_active", "expected", "logs_parallel_login"),
        [
            pytest.param(False, None, "created", False, id="created"),
            pytest.param(True, None, None, False, id="insert-failed"),
            pytest.param(True, True, "found", True, id="parallel-login-active-user"),
            pytest.param(True, False, None, True, id="parallel-login-inactive-user"),
        ],
    )
    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_register_user_on_login(
        self, mock_log, commit_fails, found_is_active, expected, logs_parallel_login
    ):
        found = (
            None if found_is_active is None else Mock(spec=User, username="alice", is_active=found_is_active)
        )
        sm = EmptySecurityManager()
        sm.find_user = mock.create_autospec(sm.find_user, return_value=found)
        sm._hash_password = mock.create_autospec(sm._hash_password, return_value="hashed")

        mock_session = Mock(spec=Session)
        if commit_fails:
            mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm._register_user_on_login(
                username="alice", first_name="Alice", last_name="Smith", email="alice@example.com", role=None
            )

        if expected == "created":
            assert isinstance(result, User)
            assert result.username == "alice"
            sm.find_user.assert_not_called()
        elif expected == "found":
            assert result is found
        else:
            assert result is None
        parallel_login_log = call("User %s was registered by a parallel login, using that user", "alice")
        assert (parallel_login_log in mock_log.info.call_args_list) is logs_parallel_login

    @pytest.mark.parametrize(
        ("username", "ignore_case", "accepted"),
        [
            pytest.param("Alice", False, False, id="case"),
            pytest.param("Alice", True, True, id="case-ignored"),
            pytest.param("alic\u00e9", True, False, id="accent"),
        ],
    )
    def test_register_user_on_login_checks_username_of_parallel_login(self, username, ignore_case, accepted):
        """The insert can also lose to a user the database only considers to have the same username."""
        found = Mock(spec=User, username="alice", is_active=True)
        sm = EmptySecurityManager()
        sm.add_user = create_autospec(sm.add_user, return_value=None)
        sm.find_user = create_autospec(sm.find_user, return_value=found)

        result = sm._register_user_on_login(
            username=username,
            first_name="Alice",
            last_name="Smith",
            email="alice@example.com",
            role=None,
            ignore_case=ignore_case,
        )

        assert result is (found if accepted else None)

    @pytest.mark.parametrize(
        ("username", "oauth_accepted", "other_accepted"),
        [
            pytest.param("alice", True, True, id="same"),
            pytest.param("Alice", False, True, id="case"),
            pytest.param("alic\u00e9", False, False, id="accent"),
            pytest.param("alice ", False, False, id="trailing_space"),
        ],
    )
    @pytest.mark.parametrize("method", ["oauth", "ldap", "remote_user"])
    @mock.patch.object(EmptySecurityManager, "auth_roles_sync_at_login", True)
    @mock.patch.object(EmptySecurityManager, "auth_user_registration", True)
    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_login_refuses_user_found_with_other_username(
        self, mock_log, method, username, oauth_accepted, other_accepted
    ):
        """``find_user`` ignores case, and accents and trailing spaces with some database collations."""
        roles = [Mock(spec=Role)]
        user = Mock(spec=User, username="alice", is_active=True, roles=roles)
        new_roles = [Mock(spec=Role)]
        sm = EmptySecurityManager()
        sm.find_user = create_autospec(sm.find_user, return_value=user)
        sm.add_user = create_autospec(sm.add_user)
        sm._oauth_calculate_user_roles = create_autospec(
            sm._oauth_calculate_user_roles, return_value=new_roles
        )
        sm._rotate_session_id = create_autospec(sm._rotate_session_id)
        sm.update_user_auth_stat = create_autospec(sm.update_user_auth_stat)
        accepted = oauth_accepted if method == "oauth" else other_accepted

        if method == "oauth":
            result = sm.auth_user_oauth({"username": username})
        elif method == "remote_user":
            result = sm.auth_user_remote_user(username)
        else:
            # Without python-ldap the login stops right after the check of the username.
            with mock.patch.dict("sys.modules", {"ldap": None}):
                result = sm.auth_user_ldap(username, "secret")

        refused = any(c.args[0].startswith("Login of %r refused") for c in mock_log.warning.call_args_list)
        assert refused is not accepted
        sm.add_user.assert_not_called()
        if method == "ldap":
            assert mock_log.error.called is accepted
            return
        assert result is (user if accepted else None)
        assert sm.update_user_auth_stat.called is accepted
        assert user.roles is (new_roles if accepted and method == "oauth" else roles)

    @pytest.mark.parametrize("registered", [True, False])
    @mock.patch.object(EmptySecurityManager, "_register_user_on_login", autospec=True)
    @mock.patch.object(
        EmptySecurityManager, "auth_user_registration", new_callable=mock.PropertyMock, return_value=True
    )
    def test_auth_user_oauth_registers_new_user(self, _, mock_register, registered):
        user = Mock(spec=User, is_active=True)
        mock_register.return_value = user if registered else None
        sm = EmptySecurityManager()
        sm.find_user = mock.create_autospec(sm.find_user, return_value=None)
        sm._oauth_calculate_user_roles = mock.create_autospec(sm._oauth_calculate_user_roles, return_value=[])
        sm._rotate_session_id = mock.create_autospec(sm._rotate_session_id)
        sm.update_user_auth_stat = mock.create_autospec(sm.update_user_auth_stat)

        result = sm.auth_user_oauth({"username": "alice", "email": "alice@example.com"})

        mock_register.assert_called_once_with(
            sm, username="alice", first_name="", last_name="", email="alice@example.com", role=[]
        )
        assert result is (user if registered else None)
        assert sm.update_user_auth_stat.called is registered

    @pytest.mark.parametrize("registered", [True, False])
    @mock.patch.object(EmptySecurityManager, "_register_user_on_login", autospec=True)
    @mock.patch.object(
        EmptySecurityManager,
        "auth_user_registration_role",
        new_callable=mock.PropertyMock,
        return_value="User",
    )
    @mock.patch.object(
        EmptySecurityManager, "auth_user_registration", new_callable=mock.PropertyMock, return_value=True
    )
    def test_auth_user_remote_user_registers_new_user(self, _, __, mock_register, registered):
        user = Mock(spec=User, is_active=True)
        mock_register.return_value = user if registered else None
        sm = EmptySecurityManager()
        sm.find_user = mock.create_autospec(sm.find_user, return_value=None)
        sm.find_role = mock.create_autospec(sm.find_role, return_value=None)
        sm._rotate_session_id = mock.create_autospec(sm._rotate_session_id)
        sm.update_user_auth_stat = mock.create_autospec(sm.update_user_auth_stat)

        result = sm.auth_user_remote_user("alice")

        mock_register.assert_called_once_with(
            sm,
            username="alice",
            first_name="alice",
            last_name="-",
            email="alice@email.notfound",
            role=None,
            ignore_case=True,
        )
        assert result is (user if registered else None)
        assert sm.update_user_auth_stat.called is registered

    @pytest.mark.parametrize("registered", [True, False])
    @mock.patch.object(EmptySecurityManager, "_register_user_on_login", autospec=True)
    def test_auth_user_ldap_registers_new_user(self, mock_register, registered):
        user = Mock(spec=User, is_active=True)
        mock_register.return_value = user if registered else None
        sm = EmptySecurityManager()
        sm.find_user = mock.create_autospec(sm.find_user, return_value=None)
        sm._ldap_bind = mock.create_autospec(sm._ldap_bind, return_value=True)
        sm._search_ldap = mock.create_autospec(
            sm._search_ldap,
            return_value=(
                "uid=alice,dc=example,dc=org",
                {"givenName": [b"Alice"], "sn": [b"Smith"], "mail": [b"alice@example.org"]},
            ),
        )
        sm._ldap_calculate_user_roles = mock.create_autospec(sm._ldap_calculate_user_roles, return_value=[])
        sm._rotate_session_id = mock.create_autospec(sm._rotate_session_id)
        sm.update_user_auth_stat = mock.create_autospec(sm.update_user_auth_stat)
        sm._reset_user_permissions_cache = mock.create_autospec(sm._reset_user_permissions_cache)

        # python-ldap is an optional dependency, so stub the module auth_user_ldap imports
        mock_ldap = SimpleNamespace(
            LDAPError=type("LDAPError", (Exception,), {}),
            OPT_REFERRALS=0,
            initialize=lambda server: SimpleNamespace(set_option=lambda option, value: None),
            filter=SimpleNamespace(),
        )

        app = Flask(__name__)
        app.config.update(
            AUTH_LDAP_TLS_CACERTDIR=None,
            AUTH_LDAP_TLS_CACERTFILE=None,
            AUTH_LDAP_TLS_CERTFILE=None,
            AUTH_LDAP_TLS_KEYFILE=None,
            AUTH_LDAP_ALLOW_SELF_SIGNED=False,
            AUTH_LDAP_TLS_DEMAND=False,
            AUTH_LDAP_SERVER="ldap://localhost",
            AUTH_LDAP_USE_TLS=False,
            AUTH_LDAP_BIND_USER=None,
            AUTH_LDAP_SEARCH="dc=example,dc=org",
            AUTH_LDAP_APPEND_DOMAIN=None,
            AUTH_LDAP_USERNAME_FORMAT=None,
            AUTH_LDAP_FIRSTNAME_FIELD="givenName",
            AUTH_LDAP_LASTNAME_FIELD="sn",
            AUTH_LDAP_EMAIL_FIELD="mail",
            AUTH_USER_REGISTRATION=True,
            AUTH_ROLES_SYNC_AT_LOGIN=False,
        )

        with (
            app.app_context(),
            mock.patch.dict("sys.modules", {"ldap": mock_ldap, "ldap.filter": mock_ldap.filter}),
            mock.patch.object(EmptySecurityManager, "session", Mock(spec=Session)),
        ):
            result = sm.auth_user_ldap("alice", "secret")

        mock_register.assert_called_once_with(
            sm,
            username="alice",
            first_name="Alice",
            last_name="Smith",
            email="alice@example.org",
            role=[],
            ignore_case=True,
        )
        assert result is (user if registered else None)
        assert sm.update_user_auth_stat.called is registered

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_create_action_returns_existing_on_concurrent_insert(self, mock_log):
        sm = EmptySecurityManager()
        existing_action = Mock(spec=Action, name="can_read")

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))
        sm.get_action = mock.create_autospec(sm.get_action, side_effect=[None, existing_action])

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm.create_action("can_read")

        assert result is existing_action
        assert mock_session.rollback.called
        assert mock_log.error.call_count == 0

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_create_resource_returns_existing_on_concurrent_insert(self, mock_log):
        sm = EmptySecurityManager()
        existing_resource = Mock(spec=Resource, name="Connections")

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))
        sm.get_resource = mock.create_autospec(sm.get_resource, side_effect=[None, existing_resource])

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm.create_resource("Connections")

        assert result is existing_resource
        assert mock_session.rollback.called
        assert mock_log.error.call_count == 0

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_create_permission_returns_existing_on_concurrent_insert(self, mock_log):
        sm = EmptySecurityManager()
        existing_perm = Mock(spec=Permission)
        existing_resource = Mock(spec=Resource, id=10)
        existing_action = Mock(spec=Action, id=20)

        mock_session = Mock(spec=Session)
        mock_session.commit.side_effect = IntegrityError("stmt", {}, Exception("Duplicate entry"))

        sm.get_permission = mock.create_autospec(sm.get_permission, side_effect=[None, existing_perm])
        sm.create_resource = mock.create_autospec(sm.create_resource, return_value=existing_resource)
        sm.create_action = mock.create_autospec(sm.create_action, return_value=existing_action)

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            result = sm.create_permission("can_read", "Connections")

        assert result is existing_perm
        assert mock_session.rollback.called
        assert mock_log.error.call_count == 0

    def test_load_user(self):
        sm = EmptySecurityManager()
        sm.get_user_by_id = mock.create_autospec(sm.get_user_by_id)

        sm.load_user("123")

        sm.get_user_by_id.assert_called_once_with(123)

    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.g", spec={})
    def test_load_user_jwt(self, mock_g):
        sm = EmptySecurityManager()
        mock_user = User(active=True)
        sm.load_user = mock.create_autospec(sm.load_user, return_value=mock_user)

        actual_user = sm.load_user_jwt(None, {"sub": "test_identity"})

        sm.load_user.assert_called_once_with("test_identity")
        assert actual_user is mock_user
        assert mock_g.user is mock_user

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.check_password_hash", autospec=True
    )
    def test_check_password(self, check_password):
        sm = EmptySecurityManager()
        mock_user = User(password="hashed")
        sm.find_user = mock.create_autospec(sm.find_user, return_value=mock_user)
        check_password.return_value = True
        assert sm.check_password("test_user", "test_password")

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.check_password_hash", autospec=True
    )
    def test_check_password_user_not_found(self, check_password):
        sm = EmptySecurityManager()
        sm.find_user = mock.create_autospec(sm.find_user, return_value=None)
        check_password.return_value = False
        assert not sm.check_password("test_user", "test_password")

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.check_password_hash", autospec=True
    )
    def test_check_password_not_match(self, check_password):
        sm = EmptySecurityManager()
        mock_user = User(password="hashed")
        sm.find_user = mock.create_autospec(sm.find_user, return_value=mock_user)
        check_password.return_value = False
        assert not sm.check_password("test_user", "test_password")

    @pytest.mark.parametrize(
        ("rate_limit", "expected"),
        [
            ("5 per 40 second", [RateLimitItemPerSecond(5, 40)]),
            ("5 per 40 second; 100 per day", [RateLimitItemPerSecond(5, 40), RateLimitItemPerDay(100)]),
        ],
    )
    def test_parse_auth_rate_limit(self, rate_limit, expected):
        sm = EmptySecurityManager()
        app = Flask(__name__)
        app.config.update(AUTH_RATE_LIMITED=True, AUTH_RATE_LIMIT=rate_limit)

        with app.app_context():
            assert sm._parse_auth_rate_limit() == expected

    def test_parse_auth_rate_limit_rejects_an_invalid_limit(self):
        sm = EmptySecurityManager()
        app = Flask(__name__)
        app.config.update(AUTH_RATE_LIMITED=True, AUTH_RATE_LIMIT="5 per 40 secs")

        with (
            app.app_context(),
            pytest.raises(AirflowConfigException, match=r"\[fab\] auth_rate_limit '5 per 40 secs'"),
        ):
            sm._parse_auth_rate_limit()

    def test_parse_auth_rate_limit_ignores_the_limit_when_rate_limiting_is_off(self):
        sm = EmptySecurityManager()
        app = Flask(__name__)
        app.config.update(AUTH_RATE_LIMITED=False, AUTH_RATE_LIMIT="5 per 40 secs")

        with app.app_context():
            assert sm._parse_auth_rate_limit() == []

    @mock.patch.object(EmptySecurityManager, "update_user_auth_stat", autospec=True)
    @mock.patch.object(EmptySecurityManager, "find_user", autospec=True)
    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.check_password_hash", autospec=True
    )
    def test_auth_user_db_fails_user_without_password_without_counting_a_failed_login(
        self, mock_check_password_hash, mock_find_user, mock_update_user_auth_stat
    ):
        sm = EmptySecurityManager()
        user = Mock(spec=User, password=None, is_active=True)
        mock_find_user.return_value = user
        app = Flask(__name__)
        app.config["AUTH_DB_FAKE_PASSWORD_HASH_CHECK"] = "fake-hash"

        with app.app_context():
            assert sm.auth_user_db("test_user", "test_password") is None

        mock_check_password_hash.assert_called_once_with("fake-hash", "password")
        mock_update_user_auth_stat.assert_not_called()

    def test_update_user_clears_cached_permissions(self):
        sm = EmptySecurityManager()
        user = User(id=1)
        user._perms = {("can_read", "DAG")}
        merged_user = User(id=1)
        merged_user._perms = {("can_edit", "DAG")}
        mock_session = MagicMock(spec=Session)
        mock_session.merge.return_value = merged_user

        with mock.patch.object(EmptySecurityManager, "session", mock_session):
            assert sm.update_user(user)

        assert user._perms == {("can_read", "DAG")}
        assert merged_user._perms is None
        mock_session.commit.assert_called_once_with()

    @mock.patch("airflow.providers.fab.www.utils.get_auth_manager", autospec=True)
    @mock.patch.object(FabAuthManager, "cache", new_callable=lambda: TTLCache(maxsize=1, ttl=60))
    @mock.patch.object(EmptySecurityManager, "session", new_callable=lambda: MagicMock(spec=Session))
    def test_update_user_drops_cached_user_without_needing_fab_auth_manager(
        self, mock_session, cache, mock_get_auth_manager
    ):
        """
        ``update_user`` drops the user from ``FabAuthManager.cache`` even when the configured auth
        manager is not a ``FabAuthManager``, instead of failing after the change is committed.
        """
        mock_get_auth_manager.return_value = Mock(spec=BaseAuthManager)
        user = User(id=1)
        mock_session.merge.return_value = user
        cache[user.id] = Mock(spec=User)

        assert EmptySecurityManager().update_user(user)

        assert user.id not in cache

    @pytest.mark.parametrize(
        ("provider", "resp", "user_info"),
        [
            ("github", {"login": "test"}, {"username": "github_test"}),
            ("githublocal", {"login": "test"}, {"username": "github_test"}),
            ("twitter", {"screen_name": "test"}, {"username": "twitter_test"}),
            (
                "linkedin",
                {"id": "test", "firstName": "John", "lastName": "Doe", "email-address": "test@example.com"},
                {
                    "username": "linkedin_test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                },
            ),
            (
                "google",
                {"id": "test", "given_name": "John", "family_name": "Doe", "email": "test@example.com"},
                {
                    "username": "google_test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                },
            ),
            (
                "azure",
                {
                    "oid": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "roles": ["admin"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "azure",
                {
                    "oid": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "upn": "test@example.com",
                    "roles": ["admin"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "azure",
                {
                    "oid": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "groups": ["group1", "group2"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": [],
                },
            ),
            ("openshift", {"metadata": {"name": "test"}}, {"username": "openshift_test"}),
            (
                "okta",
                {
                    "sub": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "groups": ["admin"],
                },
                {
                    "username": "okta_test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            ("okta", {"error": "access_denied", "error_description": "Invalid bearer token."}, {}),
            (
                "auth0",
                {
                    "sub": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "groups": ["admin"],
                },
                {
                    "username": "auth0_test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "keycloak",
                {
                    "preferred_username": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "groups": ["admin"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "keycloak_before_17",
                {
                    "preferred_username": "test",
                    "given_name": "John",
                    "family_name": "Doe",
                    "email": "test@example.com",
                    "groups": ["admin"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "last_name": "Doe",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "authentik",
                {
                    "nickname": "test",
                    "given_name": "John",
                    "preferred_username": "test@example.com",
                    "groups": ["admin"],
                },
                {
                    "username": "test",
                    "first_name": "John",
                    "email": "test@example.com",
                    "role_keys": ["admin"],
                },
            ),
            (
                "other",
                {"preferred_username": "test", "email": "test@example.com"},
                {
                    "username": "test",
                    "first_name": "",
                    "last_name": "",
                    "email": "test@example.com",
                    "role_keys": [],
                },
            ),
        ],
    )
    def test_get_oauth_user_info(self, provider, resp, user_info):
        from flask import Flask

        app = Flask(__name__)
        with app.app_context():
            sm = EmptySecurityManager()
            sm.appbuilder = Mock(spec=AirflowAppBuilder, sm=sm)
            sm.oauth_remotes = {}
            remote = Mock(spec=["get", "userinfo"])
            remote.get.return_value = _create_mock_response(json_data=resp)
            remote.userinfo.return_value = resp
            sm.oauth_remotes[provider] = remote
            sm._decode_and_validate_azure_jwt = mock.create_autospec(
                sm._decode_and_validate_azure_jwt, return_value=resp
            )
            sm._get_authentik_token_info = mock.create_autospec(
                sm._get_authentik_token_info, return_value=resp
            )
            assert sm.get_oauth_user_info(provider, {"id_token": None}) == user_info

    def test_get_oauth_user_info_azure_with_groups_config(self):
        from flask import Flask

        app = Flask(__name__)
        app.config["AUTH_OAUTH_ROLE_KEYS"] = {"azure": "groups"}

        azure_response = {
            "oid": "user-123",
            "given_name": "Jane",
            "family_name": "Smith",
            "email": "jane.smith@example.com",
            "groups": ["admin-group", "viewer-group"],
        }

        with app.app_context():
            sm = EmptySecurityManager()
            sm.appbuilder = Mock(spec=AirflowAppBuilder, sm=sm)
            sm.oauth_remotes = {}
            sm._decode_and_validate_azure_jwt = mock.create_autospec(
                sm._decode_and_validate_azure_jwt, return_value=azure_response
            )

            user_info = sm.get_oauth_user_info("azure", {"id_token": "test-token"})

            assert user_info["username"] == "user-123"
            assert user_info["email"] == "jane.smith@example.com"
            assert user_info["role_keys"] == ["admin-group", "viewer-group"]

    def test_decode_and_validate_azure_jwt_verifies_signature_by_default(self):
        """Azure AD id_token signatures are verified by default (verify_signature defaults to True)."""
        sm = EmptySecurityManager()
        # client_kwargs does not set verify_signature -> it must default to verifying.
        # A resolvable tenant is required before the key set is fetched, so the mock
        # carries the tenant-specific endpoint the documented configuration uses.
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={},
                client_id="app-xyz",
                api_base_url=f"https://login.microsoftonline.com/{TENANT_GUID}/oauth2/v2.0/",
            )
        }

        with mock.patch.object(
            EmptySecurityManager,
            "_get_microsoft_jwks",
            autospec=True,
            side_effect=RuntimeError("verify-branch-reached"),
        ) as mock_jwks:
            with pytest.raises(RuntimeError, match="verify-branch-reached"):
                sm._decode_and_validate_azure_jwt("header.payload.signature")

        # entering the verifying branch means the Microsoft JWKS were fetched
        mock_jwks.assert_called_once()

    def test_decode_and_validate_azure_jwt_skips_verification_when_opted_out(self):
        """With verify_signature explicitly False, the token is decoded without signature verification."""
        import base64
        import json as _json

        payload = base64.urlsafe_b64encode(_json.dumps({"oid": "user-1"}).encode()).decode().rstrip("=")
        id_token = f"header.{payload}.signature"

        sm = EmptySecurityManager()
        sm.oauth_remotes = {"azure": SimpleNamespace(client_kwargs={"verify_signature": False})}

        with mock.patch.object(EmptySecurityManager, "_get_microsoft_jwks", autospec=True) as mock_jwks:
            result = sm._decode_and_validate_azure_jwt(id_token)

        mock_jwks.assert_not_called()
        assert result == {"oid": "user-1"}

    @pytest.mark.parametrize(
        ("remote_kwargs", "expected"),
        [
            pytest.param(
                {"client_kwargs": {"tenant_id": "explicit-tenant"}}, "explicit-tenant", id="explicit"
            ),
            pytest.param(
                {
                    "client_kwargs": {},
                    "api_base_url": "https://login.microsoftonline.com/tenant-from-url/oauth2/v2.0/",
                },
                "tenant-from-url",
                id="from-api-base-url",
            ),
            pytest.param(
                {
                    "client_kwargs": {},
                    "api_base_url": None,
                    "access_token_url": "https://login.microsoftonline.com/tenant-from-token-url/oauth2/v2.0/token",
                },
                "tenant-from-token-url",
                id="from-access-token-url",
            ),
            pytest.param(
                {
                    "client_kwargs": {},
                    "api_base_url": "https://login.microsoftonline.com/common/oauth2/v2.0/",
                    "access_token_url": "https://login.microsoftonline.com/tenant-from-token-url/oauth2/v2.0/token",
                },
                "tenant-from-token-url",
                id="skips-tenant-agnostic-endpoint",
            ),
            pytest.param(
                {
                    "client_kwargs": {},
                    "api_base_url": None,
                    "access_token_url": None,
                    "authorize_url": "https://login.microsoftonline.com/tenant-from-auth-url/oauth2/v2.0/authorize",
                },
                "tenant-from-auth-url",
                id="from-authorize-url",
            ),
        ],
    )
    def test_get_azure_tenant_identifier_resolves_configured_tenant(self, remote_kwargs, expected):
        """The tenant identifier is taken from client_kwargs when set, otherwise from configured endpoints."""
        sm = EmptySecurityManager()
        sm.oauth_remotes = {"azure": SimpleNamespace(**remote_kwargs)}

        assert sm._get_azure_tenant_identifier() == expected

    @pytest.mark.parametrize(
        "multi_tenant_segment",
        [
            pytest.param("common", id="common"),
            pytest.param("organizations", id="organizations"),
            pytest.param("consumers", id="consumers"),
            pytest.param("CONSUMERS", id="case-insensitive"),
        ],
    )
    @pytest.mark.parametrize("configuration_source", ["client-kwargs", "endpoint"])
    def test_get_azure_tenant_identifier_returns_none_for_tenant_agnostic_authorities(
        self, multi_tenant_segment, configuration_source
    ):
        """Shared authorities identify no deployment-specific tenant, so no issuer can be pinned."""
        sm = EmptySecurityManager()
        client_kwargs = {"tenant_id": multi_tenant_segment} if configuration_source == "client-kwargs" else {}
        api_base_url = (
            None
            if configuration_source == "client-kwargs"
            else f"https://login.microsoftonline.com/{multi_tenant_segment}/oauth2/v2.0/"
        )
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs=client_kwargs,
                api_base_url=api_base_url,
                access_token_url=None,
                authorize_url=None,
            )
        }

        assert sm._get_azure_tenant_identifier() is None

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            pytest.param(
                "https://LOGIN.MICROSOFTONLINE.COM/tenant-uppercase-host/oauth2/v2.0/",
                "tenant-uppercase-host",
                id="case-insensitive-hostname",
            ),
            pytest.param(
                "http://login.microsoftonline.com/tenant-http/oauth2/v2.0/",
                None,
                id="reject-non-https",
            ),
            pytest.param(
                "https://evil.com/login.microsoftonline.com/tenant-abc",
                None,
                id="reject-microsoft-in-path",
            ),
            pytest.param(
                "https://login.microsoftonline.com@evil.com/tenant-abc",
                None,
                id="reject-microsoft-in-userinfo",
            ),
            pytest.param(
                "https://other.microsoftonline.com/tenant-abc",
                None,
                id="reject-wrong-subdomain",
            ),
            pytest.param(
                "https://login.microsoftonline.com/",
                None,
                id="reject-empty-path",
            ),
        ],
    )
    def test_get_azure_tenant_identifier_endpoint_validation(self, url, expected):
        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={},
                api_base_url=url,
                access_token_url=None,
                authorize_url=None,
            )
        }
        assert sm._get_azure_tenant_identifier() == expected

    @pytest.mark.parametrize(
        "remote_kwargs",
        [
            pytest.param(
                {
                    "client_kwargs": {},
                    "api_base_url": "https://login.microsoftonline.com/common/oauth2/v2.0/",
                    "access_token_url": None,
                    "authorize_url": None,
                },
                id="common-endpoint",
            ),
            pytest.param({"client_kwargs": {"tenant_id": "common"}}, id="common-client-kwargs"),
            pytest.param({"client_kwargs": {"tenant_id": "organizations"}}, id="organizations-client-kwargs"),
            pytest.param({"client_kwargs": {"tenant_id": "consumers"}}, id="consumers-client-kwargs"),
        ],
    )
    def test_decode_and_validate_azure_jwt_requires_a_resolvable_tenant(self, remote_kwargs):
        """Without a tenant there is no issuer to check, so the token is not accepted."""
        sm = EmptySecurityManager()
        sm.oauth_remotes = {"azure": SimpleNamespace(**remote_kwargs)}

        with mock.patch("requests.get", autospec=True) as mock_requests_get:
            with pytest.raises(AzureTenantResolutionError, match="tenant could not be determined"):
                sm._decode_and_validate_azure_jwt("header.payload.signature")

        mock_requests_get.assert_not_called()

    @pytest.mark.parametrize(
        "configured_tenant",
        [
            pytest.param(TENANT_GUID, id="lowercase-guid"),
            pytest.param(TENANT_GUID.upper(), id="uppercase-guid"),
        ],
    )
    def test_decode_and_validate_azure_jwt_guid_does_not_call_metadata(self, configured_tenant):
        """GUID tenant identifiers (lowercase and uppercase) canonicalize without metadata HTTP calls."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_azure_jwt(key=key)

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={"tenant_id": configured_tenant},
                client_id=CLIENT_ID,
            )
        }

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ),
            mock.patch("requests.get", autospec=True) as mock_requests_get,
        ):
            claims = sm._decode_and_validate_azure_jwt(id_token)

        mock_requests_get.assert_not_called()
        assert claims["iss"] == f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"
        assert claims["aud"] == CLIENT_ID

    @pytest.mark.parametrize(
        "domain",
        [
            pytest.param("microsoft.onmicrosoft.com", id="onmicrosoft-domain"),
            pytest.param("custom.company.org", id="custom-domain"),
        ],
    )
    @pytest.mark.parametrize("configuration_source", ["client-kwargs", "endpoint"])
    def test_decode_and_validate_azure_jwt_domain_resolves_via_metadata(self, domain, configuration_source):
        """Domain tenant identifiers resolve canonical GUID via OIDC metadata and validate token."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_azure_jwt(key=key)

        sm = EmptySecurityManager()
        client_kwargs = {"tenant_id": domain} if configuration_source == "client-kwargs" else {}
        api_base_url = (
            None
            if configuration_source == "client-kwargs"
            else f"https://login.microsoftonline.com/{domain}/oauth2/v2.0/"
        )
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs=client_kwargs,
                client_id=CLIENT_ID,
                api_base_url=api_base_url,
                access_token_url=None,
                authorize_url=None,
            )
        }

        mock_resp = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ),
            mock.patch("requests.get", autospec=True, return_value=mock_resp) as mock_requests_get,
        ):
            claims = sm._decode_and_validate_azure_jwt(id_token)

        mock_requests_get.assert_called_once_with(
            f"https://login.microsoftonline.com/{domain}/v2.0/.well-known/openid-configuration",
            timeout=5,
            allow_redirects=False,
        )
        assert claims["iss"] == f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"

    def test_decode_and_validate_azure_jwt_v1_issuer_supported_with_domain(self):
        """v1 STS issuer is accepted when domain is configured and resolves to canonical GUID."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_azure_jwt(key=key, iss=f"https://sts.windows.net/{TENANT_GUID}/")

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={"tenant_id": "microsoft.onmicrosoft.com"},
                client_id=CLIENT_ID,
            )
        }

        mock_resp = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ),
            mock.patch("requests.get", autospec=True, return_value=mock_resp),
        ):
            claims = sm._decode_and_validate_azure_jwt(id_token)

        assert claims["iss"] == f"https://sts.windows.net/{TENANT_GUID}/"

    @pytest.mark.parametrize(
        "authority_host",
        [
            pytest.param("login.microsoftonline.us", id="us-government"),
            pytest.param("login.partner.microsoftonline.cn", id="china-21vianet"),
        ],
    )
    def test_decode_and_validate_azure_jwt_national_cloud_uses_tenant_metadata(self, authority_host):
        """National clouds pin the issuer and key set that their own metadata advertises."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        issuer = f"https://{authority_host}/{TENANT_GUID}/v2.0"
        jwks_uri = f"https://{authority_host}/{TENANT_GUID}/discovery/v2.0/keys"
        id_token = _create_azure_jwt(key=key, iss=issuer)

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={},
                client_id=CLIENT_ID,
                api_base_url=f"https://{authority_host}/{TENANT_GUID}/oauth2/v2.0/",
                access_token_url=None,
                authorize_url=None,
            )
        }

        v2 = _create_mock_response(json_data={"issuer": issuer, "jwks_uri": jwks_uri})
        v1 = _create_mock_response(json_data={"issuer": f"https://sts.{authority_host}/{TENANT_GUID}/"})

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ) as mock_jwks,
            mock.patch("requests.get", autospec=True, side_effect=[v2, v1]),
        ):
            claims = sm._decode_and_validate_azure_jwt(id_token)

        assert claims["iss"] == issuer
        # the key set comes from the tenant's own metadata, not the commercial cloud
        assert mock_jwks.call_args.args[1] == jwks_uri

    def test_decode_and_validate_azure_jwt_national_cloud_rejects_commercial_issuer(self):
        """A token minted by the commercial cloud is not accepted for a national cloud tenant."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        authority_host = "login.microsoftonline.us"
        id_token = _create_azure_jwt(key=key, iss=f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0")

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={},
                client_id=CLIENT_ID,
                api_base_url=f"https://{authority_host}/{TENANT_GUID}/oauth2/v2.0/",
                access_token_url=None,
                authorize_url=None,
            )
        }

        v2 = _create_mock_response(
            json_data={
                "issuer": f"https://{authority_host}/{TENANT_GUID}/v2.0",
                "jwks_uri": f"https://{authority_host}/{TENANT_GUID}/discovery/v2.0/keys",
            }
        )
        v1 = _create_mock_response(json_data={"issuer": f"https://sts.{authority_host}/{TENANT_GUID}/"})

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ),
            mock.patch("requests.get", autospec=True, side_effect=[v2, v1]),
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'iss'"):
                sm._decode_and_validate_azure_jwt(id_token)

    @pytest.mark.parametrize(
        ("metadata", "expected_message"),
        [
            pytest.param(
                {
                    "issuer": f"https://evil.example.com/{TENANT_GUID}/v2.0",
                    "jwks_uri": f"https://login.microsoftonline.us/{TENANT_GUID}/discovery/v2.0/keys",
                },
                "outside the configured authority",
                id="issuer-off-authority",
            ),
            pytest.param(
                {
                    "issuer": f"https://login.microsoftonline.us/{TENANT_GUID}/v2.0",
                    "jwks_uri": f"https://evil.example.com/{TENANT_GUID}/discovery/v2.0/keys",
                },
                "outside the configured authority",
                id="jwks-off-authority",
            ),
            pytest.param(
                {"issuer": f"https://login.microsoftonline.us/{TENANT_GUID}/v2.0"},
                "missing 'issuer' or 'jwks_uri'",
                id="missing-jwks-uri",
            ),
        ],
    )
    def test_resolve_azure_tenant_metadata_fails_closed(self, metadata, expected_message):
        """Metadata that points verification off the configured authority is refused."""
        sm = EmptySecurityManager()
        with mock.patch(
            "requests.get", autospec=True, return_value=_create_mock_response(json_data=metadata)
        ):
            with pytest.raises(AzureTenantResolutionError, match=expected_message):
                sm._resolve_azure_tenant_metadata(TENANT_GUID, "login.microsoftonline.us")

    def test_resolve_azure_tenant_metadata_tolerates_missing_v1_document(self):
        """A v1.0 document that cannot be read narrows the accepted issuers rather than widening them."""
        authority_host = "login.microsoftonline.us"
        issuer = f"https://{authority_host}/{TENANT_GUID}/v2.0"
        jwks_uri = f"https://{authority_host}/{TENANT_GUID}/discovery/v2.0/keys"

        sm = EmptySecurityManager()
        v2 = _create_mock_response(json_data={"issuer": issuer, "jwks_uri": jwks_uri})
        v1 = _create_mock_response(status_code=500)

        with mock.patch("requests.get", autospec=True, side_effect=[v2, v1]):
            issuers, resolved_jwks = sm._resolve_azure_tenant_metadata(TENANT_GUID, authority_host)

        assert issuers == (issuer,)
        assert resolved_jwks == jwks_uri

    def test_resolve_azure_tenant_metadata_caches_success(self):
        """A resolved tenant is not re-fetched on the next login."""
        authority_host = "login.microsoftonline.us"
        issuer = f"https://{authority_host}/{TENANT_GUID}/v2.0"
        jwks_uri = f"https://{authority_host}/{TENANT_GUID}/discovery/v2.0/keys"

        sm = EmptySecurityManager()
        v2 = _create_mock_response(json_data={"issuer": issuer, "jwks_uri": jwks_uri})
        v1 = _create_mock_response(json_data={"issuer": f"https://sts.{authority_host}/{TENANT_GUID}/"})

        with mock.patch("requests.get", autospec=True, side_effect=[v2, v1]) as mock_get:
            first = sm._resolve_azure_tenant_metadata(TENANT_GUID, authority_host)
            second = sm._resolve_azure_tenant_metadata(TENANT_GUID, authority_host)

        assert first == second
        assert mock_get.call_count == 2

    @pytest.mark.parametrize(
        ("api_base_url", "expected"),
        [
            pytest.param(None, "login.microsoftonline.com", id="defaults-to-commercial"),
            pytest.param(
                f"https://login.microsoftonline.us/{TENANT_GUID}/oauth2/v2.0/",
                "login.microsoftonline.us",
                id="us-government",
            ),
            pytest.param(
                f"https://login.microsoftonline.de/{TENANT_GUID}/oauth2/v2.0/",
                "login.microsoftonline.com",
                id="unknown-host-falls-back-to-commercial",
            ),
        ],
    )
    def test_get_azure_authority_host(self, api_base_url, expected):
        """The authority host is taken from the configured endpoints, defaulting to commercial."""
        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={},
                client_id=CLIENT_ID,
                api_base_url=api_base_url,
                access_token_url=None,
                authorize_url=None,
            )
        }
        assert sm._get_azure_authority_host() == expected

    def test_decode_and_validate_azure_jwt_rejects_issuer_mismatch(self):
        """Tokens issued for a different tenant are rejected with InvalidClaimError."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_azure_jwt(key=key, iss=f"https://login.microsoftonline.com/{OTHER_GUID}/v2.0")

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={"tenant_id": "microsoft.onmicrosoft.com"},
                client_id=CLIENT_ID,
            )
        }

        mock_resp = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with (
            mock.patch.object(
                EmptySecurityManager,
                "_get_microsoft_jwks",
                autospec=True,
                return_value={"keys": [public_key]},
            ),
            mock.patch("requests.get", autospec=True, return_value=mock_resp),
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'iss'"):
                sm._decode_and_validate_azure_jwt(id_token)

    def test_decode_and_validate_azure_jwt_rejects_audience_mismatch(self):
        """Tokens minted for another client/application are rejected."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_azure_jwt(key=key, aud="wrong-audience")

        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "azure": SimpleNamespace(
                client_kwargs={"tenant_id": TENANT_GUID},
                client_id=CLIENT_ID,
            )
        }

        with mock.patch.object(
            EmptySecurityManager,
            "_get_microsoft_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'aud'"):
                sm._decode_and_validate_azure_jwt(id_token)

    def _authentik_security_manager(self):
        sm = EmptySecurityManager()
        sm.oauth_remotes = {
            "authentik": SimpleNamespace(
                client_kwargs={},
                client_id=CLIENT_ID,
                server_metadata={
                    "jwks_uri": "https://authentik.example.com/application/o/airflow/jwks/",
                    "issuer": AUTHENTIK_ISSUER,
                },
            )
        }
        return sm

    def test_get_authentik_token_info_accepts_a_token_for_this_application(self):
        """A correctly-addressed token still authenticates."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key)

        sm = self._authentik_security_manager()
        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            claims = sm._get_authentik_token_info(id_token)

        assert claims["aud"] == CLIENT_ID
        assert claims["iss"] == AUTHENTIK_ISSUER

    def test_get_authentik_token_info_rejects_audience_mismatch(self):
        """A token the same provider minted for another application is rejected.

        The provider signs every application's tokens with one key set, so a valid
        signature does not establish that the token was addressed to Airflow.
        """
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key, aud="some-other-application")

        sm = self._authentik_security_manager()
        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'aud'"):
                sm._get_authentik_token_info(id_token)

    def test_get_authentik_token_info_rejects_issuer_mismatch(self):
        """A token from a different provider is rejected even if its signature verifies."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key, iss="https://evil.example.com/application/o/x/")

        sm = self._authentik_security_manager()
        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'iss'"):
                sm._get_authentik_token_info(id_token)

    def test_get_authentik_token_info_fails_closed_without_an_issuer(self):
        """No discoverable issuer is refused outright rather than downgraded.

        Falling back to an audience-only check would still accept a token minted by an
        untrusted issuer whenever the configured key set signs for more than one, so the
        token this asserts on carries the *correct* audience and a *wrong* issuer -- the
        exact shape an audience-only fallback would let through.
        """
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key, iss="https://evil.example.com/application/o/x/")

        sm = self._authentik_security_manager()
        sm.oauth_remotes["authentik"].server_metadata.pop("issuer")

        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            with pytest.raises(FabException, match="no issuer is available"):
                sm._get_authentik_token_info(id_token)

    def test_get_authentik_token_info_accepts_a_configured_issuer_override(self):
        """A manually configured issuer restores verification when metadata lacks one."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key)

        sm = self._authentik_security_manager()
        sm.oauth_remotes["authentik"].server_metadata.pop("issuer")
        sm.oauth_remotes["authentik"].client_kwargs["issuer"] = AUTHENTIK_ISSUER

        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            claims = sm._get_authentik_token_info(id_token)

        assert claims["iss"] == AUTHENTIK_ISSUER

    def test_get_authentik_token_info_override_still_rejects_a_foreign_issuer(self):
        """The override pins the issuer; it does not merely satisfy the presence check."""
        key = JsonWebKey.generate_key("RSA", 2048, options={"kid": "test-kid"}, is_private=True)
        public_key = key.as_dict(is_private=False, kid="test-kid")
        id_token = _create_authentik_jwt(key=key, iss="https://evil.example.com/application/o/x/")

        sm = self._authentik_security_manager()
        sm.oauth_remotes["authentik"].server_metadata.pop("issuer")
        sm.oauth_remotes["authentik"].client_kwargs["issuer"] = AUTHENTIK_ISSUER

        with mock.patch.object(
            EmptySecurityManager,
            "_get_authentik_jwks",
            autospec=True,
            return_value={"keys": [public_key]},
        ):
            with pytest.raises(InvalidClaimError, match="invalid_claim: Invalid claim 'iss'"):
                sm._get_authentik_token_info(id_token)

    @pytest.mark.parametrize(
        ("response_kwargs", "request_side_effect", "error_match"),
        [
            pytest.param({"status_code": 404}, None, "HTTP 404", id="http-404"),
            pytest.param({"status_code": 500}, None, "HTTP 500", id="http-500"),
            pytest.param({"status_code": 302}, None, "HTTP 302", id="http-302-redirect"),
            pytest.param(
                {},
                requests.exceptions.Timeout("network timeout"),
                "via OpenID discovery",
                id="network-timeout",
            ),
            pytest.param(
                {"json_side_effect": ValueError("bad json")},
                None,
                "via OpenID discovery",
                id="malformed-json",
            ),
            pytest.param(
                {"json_data": ["not", "dict"]},
                None,
                "not a JSON object",
                id="json-not-dict",
            ),
            pytest.param({"json_data": {}}, None, "missing 'issuer'", id="missing-issuer"),
            pytest.param(
                {
                    "json_data": {"issuer": f"http://login.microsoftonline.com/{TENANT_GUID}/v2.0"},
                },
                None,
                "unexpected issuer",
                id="non-https-issuer",
            ),
            pytest.param(
                {
                    "json_data": {"issuer": f"https://evil.com/{TENANT_GUID}/v2.0"},
                },
                None,
                "unexpected issuer",
                id="wrong-issuer-host",
            ),
            pytest.param(
                {
                    "json_data": {"issuer": "https://login.microsoftonline.com/not-a-uuid/v2.0"},
                },
                None,
                "does not contain a valid tenant GUID",
                id="non-uuid-issuer",
            ),
            pytest.param(
                {
                    "json_data": {"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v3.0"},
                },
                None,
                "unexpected issuer",
                id="wrong-issuer-path",
            ),
        ],
    )
    def test_resolve_azure_tenant_guid_metadata_failures(
        self, response_kwargs, request_side_effect, error_match
    ):
        """All metadata discovery failures fail closed with AzureTenantResolutionError."""
        sm = EmptySecurityManager()

        if request_side_effect:
            mock_get = mock.patch("requests.get", autospec=True, side_effect=request_side_effect)
        else:
            mock_resp = _create_mock_response(**response_kwargs)
            mock_get = mock.patch("requests.get", autospec=True, return_value=mock_resp)

        with mock_get:
            with pytest.raises(AzureTenantResolutionError, match=error_match):
                sm._resolve_azure_tenant_guid("contoso.onmicrosoft.com")

    def test_resolve_azure_tenant_guid_encodes_identifier_as_one_path_segment(self):
        sm = EmptySecurityManager()
        mock_resp = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with mock.patch("requests.get", autospec=True, return_value=mock_resp) as mock_requests_get:
            result = sm._resolve_azure_tenant_guid("tenant/name?query#fragment")

        assert result == TENANT_GUID
        mock_requests_get.assert_called_once_with(
            "https://login.microsoftonline.com/tenant%2Fname%3Fquery%23fragment/"
            "v2.0/.well-known/openid-configuration",
            timeout=5,
            allow_redirects=False,
        )

    def test_resolve_azure_tenant_guid_caches_successful_result(self):
        """Successful domain resolution is cached and does not make repeated HTTP requests."""
        sm = EmptySecurityManager()
        mock_resp = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with mock.patch("requests.get", autospec=True, return_value=mock_resp) as mock_requests_get:
            res1 = sm._resolve_azure_tenant_guid("contoso.onmicrosoft.com")
            res2 = sm._resolve_azure_tenant_guid("contoso.onmicrosoft.com")

        assert res1 == TENANT_GUID
        assert res2 == TENANT_GUID
        mock_requests_get.assert_called_once()

    def test_resolve_azure_tenant_guid_does_not_cache_transient_failures(self):
        """Transient discovery failures are not cached; subsequent calls retry HTTP request."""
        sm = EmptySecurityManager()
        mock_resp_success = _create_mock_response(
            json_data={"issuer": f"https://login.microsoftonline.com/{TENANT_GUID}/v2.0"}
        )

        with mock.patch(
            "requests.get",
            autospec=True,
            side_effect=[requests.exceptions.Timeout("temporary connection failure"), mock_resp_success],
        ) as mock_requests_get:
            with pytest.raises(AzureTenantResolutionError, match="via OpenID discovery"):
                sm._resolve_azure_tenant_guid("contoso.onmicrosoft.com")

            res = sm._resolve_azure_tenant_guid("contoso.onmicrosoft.com")

        assert res == TENANT_GUID
        assert mock_requests_get.call_count == 2


def test_ldap_search_escapes_username_and_validates_filter():
    """Test that LDAP search properly escapes username and validates search filter."""

    def escape_chars(text):
        # Escape backslash first, then special chars
        result = text.replace("\\", "\\5c")
        result = result.replace("*", "\\2a")
        result = result.replace("(", "\\28")
        result = result.replace(")", "\\29")
        return result

    mock_ldap = SimpleNamespace(SCOPE_SUBTREE=2, filter=SimpleNamespace(escape_filter_chars=escape_chars))
    mock_con = Mock(spec=["search_s"])
    mock_con.search_s.return_value = [("cn=test,dc=example,dc=com", {})]

    sm = EmptySecurityManager()
    with (
        mock.patch.object(
            type(sm), "auth_ldap_search", new_callable=mock.PropertyMock, return_value="dc=example,dc=com"
        ),
        mock.patch.object(
            type(sm),
            "auth_ldap_search_filter",
            new_callable=mock.PropertyMock,
            return_value="(objectClass=person)",
        ),
        mock.patch.object(
            type(sm), "auth_ldap_uid_field", new_callable=mock.PropertyMock, return_value="uid"
        ),
        mock.patch.object(
            type(sm), "auth_ldap_firstname_field", new_callable=mock.PropertyMock, return_value="givenName"
        ),
        mock.patch.object(
            type(sm), "auth_ldap_lastname_field", new_callable=mock.PropertyMock, return_value="sn"
        ),
        mock.patch.object(
            type(sm), "auth_ldap_email_field", new_callable=mock.PropertyMock, return_value="mail"
        ),
        mock.patch.object(type(sm), "auth_roles_mapping", new_callable=mock.PropertyMock, return_value=None),
        mock.patch.object(
            type(sm),
            "auth_ldap_use_nested_groups_for_roles",
            new_callable=mock.PropertyMock,
            return_value=False,
        ),
    ):
        # Test with special characters in username - should be escaped
        sm._search_ldap(mock_ldap, mock_con, "test*user")

        # Verify the filter was constructed with escaped username
        call_args = mock_con.search_s.call_args
        actual_filter = call_args[0][2]
        assert "test\\2auser" in actual_filter  # * should be escaped

        # Test that invalid filter raises ValueError
        with mock.patch.object(
            type(sm), "auth_ldap_search_filter", new_callable=mock.PropertyMock, return_value="invalid"
        ):
            with pytest.raises(ValueError, match="AUTH_LDAP_SEARCH_FILTER"):
                sm._search_ldap(mock_ldap, mock_con, "testuser")
