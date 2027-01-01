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

from unittest.mock import Mock, create_autospec, patch

import pytest
from flask import Response
from flask_appbuilder.const import AUTH_LDAP
from werkzeug.datastructures import Authorization

from airflow.providers.fab.auth_manager.api.auth.backend.basic_auth import requires_authentication
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.auth_manager.models import User
from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
from airflow.providers.fab.www import app as application


@pytest.fixture
def app():
    return application.create_app(enable_plugins=False)


@pytest.fixture
def mock_sm():
    return Mock(spec=FabAirflowSecurityManagerOverride)


@pytest.fixture
def mock_auth_manager(mock_sm):
    auth_manager = Mock(spec=FabAuthManager)
    auth_manager.security_manager = mock_sm
    return auth_manager


@pytest.fixture
def mock_authorization():
    return Authorization("basic", {"username": "username", "password": "password"})


@pytest.fixture
def protected_function():
    def handler():
        return "authenticated"

    handler_mock = create_autospec(handler, side_effect=handler)
    return requires_authentication(handler_mock), handler_mock


@pytest.mark.db_test
class TestBasicAuth:
    def test_requires_authentication_with_no_header(self, app, protected_function):
        function_decorated, handler = protected_function
        with app.test_request_context() as mock_context:
            mock_context.request.authorization = None
            result = function_decorated()

        assert type(result) is Response
        assert result.status_code == 401
        handler.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api.auth.backend.basic_auth.get_auth_manager", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api.auth.backend.basic_auth.login_user", autospec=True)
    def test_requires_authentication_with_ldap(
        self,
        mock_login_user,
        mock_get_auth_manager,
        app,
        mock_sm,
        mock_auth_manager,
        mock_authorization,
        protected_function,
    ):
        function_decorated, handler = protected_function
        mock_sm.auth_type = AUTH_LDAP
        mock_get_auth_manager.return_value = mock_auth_manager
        user = User()
        mock_sm.auth_user_ldap.return_value = user

        with app.test_request_context() as mock_context:
            mock_context.request.authorization = mock_authorization
            result = function_decorated()

        mock_sm.auth_user_ldap.assert_called_once_with(
            mock_authorization.username, mock_authorization.password
        )
        mock_login_user.assert_called_once_with(user, remember=False)
        assert result == "authenticated"
        handler.assert_called_once_with()

    @patch("airflow.providers.fab.auth_manager.api.auth.backend.basic_auth.get_auth_manager", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api.auth.backend.basic_auth.login_user", autospec=True)
    def test_requires_authentication_with_db(
        self,
        mock_login_user,
        mock_get_auth_manager,
        app,
        mock_sm,
        mock_auth_manager,
        mock_authorization,
        protected_function,
    ):
        function_decorated, handler = protected_function
        mock_get_auth_manager.return_value = mock_auth_manager
        user = User()
        mock_sm.auth_user_db.return_value = user

        with app.test_request_context() as mock_context:
            mock_context.request.authorization = mock_authorization
            result = function_decorated()

        mock_sm.auth_user_db.assert_called_once_with(mock_authorization.username, mock_authorization.password)
        mock_login_user.assert_called_once_with(user, remember=False)
        assert result == "authenticated"
        handler.assert_called_once_with()
