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

import airflow.providers.fab.www.auth as auth
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.models import Connection, DagRun, Pool, TaskInstance, Variable
from airflow.models.xcom import XComModel
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.www import app as application

from tests_common.test_utils.config import conf_vars


@pytest.fixture
def handler_no_details():
    def handler():
        return True

    return create_autospec(handler, side_effect=handler)


@pytest.fixture
def handler_with_details():
    def handler(view, items):
        return True

    return create_autospec(handler, side_effect=handler)


@pytest.fixture
def app():
    with conf_vars(
        {
            (
                "core",
                "auth_manager",
            ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        }
    ):
        flask_app = application.create_app(enable_plugins=False)
        try:
            yield flask_app
        finally:
            # flask_sqlalchemy creates a per-app engine in init_app(); a
            # function-scoped app fixture without disposal would leak that
            # engine's connection pool every test.
            with flask_app.app_context():
                for fab_engine in flask_app.extensions["sqlalchemy"].engines.values():
                    fab_engine.dispose()


@pytest.mark.parametrize(
    ("decorator_name", "is_authorized_method_name"),
    [
        ("has_access_configuration", "is_authorized_configuration"),
        ("has_access_asset", "is_authorized_asset"),
        ("has_access_view", "is_authorized_view"),
    ],
)
class TestHasAccessNoDetails:
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    @patch("airflow.providers.fab.www.auth.get_fab_auth_manager", autospec=True)
    def test_has_access_no_details_when_authorized(
        self, _, mock_get_auth_manager, decorator_name, is_authorized_method_name, handler_no_details
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        getattr(auth_manager, is_authorized_method_name).return_value = True
        mock_get_auth_manager.return_value = auth_manager

        result = getattr(auth, decorator_name)("GET")(handler_no_details)()

        handler_no_details.assert_called_once_with()
        assert result is True

    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    @patch("airflow.providers.fab.www.auth.get_fab_auth_manager", autospec=True)
    @patch("airflow.providers.fab.www.auth.render_template", autospec=True)
    def test_has_access_no_details_when_no_permission(
        self,
        mock_render_template,
        _,
        mock_get_auth_manager,
        decorator_name,
        is_authorized_method_name,
        handler_no_details,
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        getattr(auth_manager, is_authorized_method_name).return_value = False
        auth_manager.is_logged_in.return_value = True
        auth_manager.is_authorized_view.return_value = False
        mock_get_auth_manager.return_value = auth_manager

        getattr(auth, decorator_name)("GET")(handler_no_details)()

        handler_no_details.assert_not_called()
        mock_render_template.assert_called_once()

    @pytest.mark.db_test
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    def test_has_access_no_details_when_not_logged_in(
        self, mock_get_auth_manager, app, decorator_name, is_authorized_method_name, handler_no_details
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        getattr(auth_manager, is_authorized_method_name).return_value = False
        auth_manager.is_logged_in.return_value = False
        auth_manager.get_url_login.return_value = "login_url"
        mock_get_auth_manager.return_value = auth_manager

        with app.test_request_context():
            result = getattr(auth, decorator_name)("GET")(handler_no_details)()

        handler_no_details.assert_not_called()
        assert result.status_code == 302


@pytest.fixture
def get_connection():
    return [Connection("conn_1"), Connection("conn_2")]


@pytest.fixture
def get_pool():
    return [Pool(pool="pool_1"), Pool(pool="pool_2")]


@pytest.fixture
def get_variable():
    return [Variable("var_1"), Variable("var_2")]


@pytest.mark.parametrize(
    ("decorator_name", "is_authorized_method_name", "items"),
    [
        (
            "has_access_connection",
            "is_authorized_connection",
            "get_connection",
        ),
        ("has_access_pool", "is_authorized_pool", "get_pool"),
        ("has_access_variable", "is_authorized_variable", "get_variable"),
    ],
)
class TestHasAccessWithDetails:
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    def test_has_access_with_details_when_authorized(
        self,
        mock_get_auth_manager,
        decorator_name,
        is_authorized_method_name,
        items,
        request,
        handler_with_details,
    ):
        items = request.getfixturevalue(items)
        auth_manager = create_autospec(FabAuthManager, instance=True)
        getattr(auth_manager, is_authorized_method_name).return_value = True
        mock_get_auth_manager.return_value = auth_manager

        result = getattr(auth, decorator_name)("GET")(handler_with_details)(None, items)

        handler_with_details.assert_called_once_with(None, items)
        assert result is True

    @pytest.mark.db_test
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    def test_has_access_with_details_when_unauthorized(
        self,
        mock_get_auth_manager,
        app,
        decorator_name,
        is_authorized_method_name,
        items,
        request,
        handler_with_details,
    ):
        items = request.getfixturevalue(items)
        auth_manager = create_autospec(FabAuthManager, instance=True)
        getattr(auth_manager, is_authorized_method_name).return_value = False
        mock_get_auth_manager.return_value = auth_manager

        with app.test_request_context():
            result = getattr(auth, decorator_name)("GET")(handler_with_details)(None, items)

        handler_with_details.assert_not_called()
        assert result.status_code == 302


@pytest.mark.parametrize(
    "dag_access_entity",
    [
        DagAccessEntity.XCOM,
        DagAccessEntity.RUN,
        DagAccessEntity.TASK_INSTANCE,
    ],
)
class TestHasAccessDagEntities:
    @pytest.fixture
    def items(self, dag_access_entity):
        model = {
            DagAccessEntity.XCOM: XComModel,
            DagAccessEntity.RUN: DagRun,
            DagAccessEntity.TASK_INSTANCE: TaskInstance,
        }[dag_access_entity]
        return [Mock(spec=model, dag_id="dag_1"), Mock(spec=model, dag_id="dag_2")]

    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    def test_has_access_dag_entities_when_authorized(
        self, mock_get_auth_manager, dag_access_entity, items, handler_with_details
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        auth_manager.batch_is_authorized_dag.return_value = True
        mock_get_auth_manager.return_value = auth_manager
        result = auth.has_access_dag_entities("GET", dag_access_entity)(handler_with_details)(None, items)

        handler_with_details.assert_called_once_with(None, items)
        assert result is True

    @pytest.mark.db_test
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    @patch("airflow.providers.fab.www.auth.get_fab_auth_manager", autospec=True)
    def test_has_access_dag_entities_when_unauthorized(
        self, _, mock_get_auth_manager, app, dag_access_entity, items, handler_with_details
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        auth_manager.batch_is_authorized_dag.return_value = False
        mock_get_auth_manager.return_value = auth_manager
        with app.test_request_context():
            result = auth.has_access_dag_entities("GET", dag_access_entity)(handler_with_details)(None, items)

        handler_with_details.assert_not_called()
        assert result.headers["Location"] == "/"

    @pytest.mark.db_test
    @patch("airflow.providers.fab.www.auth.get_auth_manager", autospec=True)
    def test_has_access_dag_entities_when_logged_out(
        self, mock_get_auth_manager, app, dag_access_entity, items, handler_with_details
    ):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        auth_manager.batch_is_authorized_dag.return_value = False
        auth_manager.is_logged_in.return_value = False
        auth_manager.get_url_login.return_value = "login_url"
        mock_get_auth_manager.return_value = auth_manager
        with app.test_request_context():
            result = auth.has_access_dag_entities("GET", dag_access_entity)(handler_with_details)(None, items)

        handler_with_details.assert_not_called()
        assert result.headers["Location"] == "login_url"
