#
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

import contextlib
import datetime
import importlib.metadata
import json
import logging
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import patch

import pytest
import time_machine
from flask_appbuilder import expose, has_access
from flask_appbuilder.models.sqla.interface import SQLAInterface
from flask_appbuilder.views import BaseView, ModelView
from packaging.version import Version
from sqlalchemy import Date, Float, Integer, String, delete, inspect, select
from werkzeug.security import generate_password_hash

try:
    from sqlalchemy.orm import DeclarativeBase, Mapped

    class _TestBase(DeclarativeBase):
        pass

except ImportError:
    # SQLAlchemy < 2.0 (e.g. 1.4): declarative_base() returns the base class directly.
    from typing import Any

    from sqlalchemy.orm import declarative_base

    _TestBase = declarative_base()  # type: ignore[assignment,misc]
    Mapped = Any  # type: ignore[assignment,misc]

from airflow.api_fastapi.app import get_auth_manager
from airflow.models import DagModel
from airflow.models.dag import DAG
from airflow.models.dagbundle import DagBundleModel
from airflow.providers.common.compat.sqlalchemy.orm import mapped_column
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.auth_manager.models import Group, User
from airflow.providers.fab.auth_manager.models.anonymous_user import AnonymousUser
from airflow.providers.fab.auth_manager.security_manager.override import (
    DagAccessControlValidationError,
    FabAirflowSecurityManagerOverride,
    FabException,
)
from airflow.providers.fab.www import app as application
from airflow.providers.fab.www.security import permissions
from airflow.providers.fab.www.security.permissions import ACTION_CAN_READ

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_dags, clear_db_runs
from tests_common.test_utils.permissions import _resource_name
from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS
from unit.fab.auth_manager.test_utils import (
    create_user,
    create_user_scope,
    delete_role,
    delete_user,
    set_user_single_role,
)

if TYPE_CHECKING:
    from airflow.providers.fab.www.security.permissions import (
        RESOURCE_ASSET,
        RESOURCE_ASSET_ALIAS,
        RESOURCE_BACKFILL,
    )
else:
    from airflow.providers.common.compat.security.permissions import (
        RESOURCE_ASSET,
        RESOURCE_ASSET_ALIAS,
        RESOURCE_BACKFILL,
    )


pytestmark = pytest.mark.db_test

READ_WRITE = {permissions.RESOURCE_DAG: {permissions.ACTION_CAN_READ, permissions.ACTION_CAN_EDIT}}
READ_ONLY = {permissions.RESOURCE_DAG: {permissions.ACTION_CAN_READ}}

logging.basicConfig(format="%(asctime)s:%(levelname)s:%(name)s:%(message)s")
logging.getLogger().setLevel(logging.DEBUG)
log = logging.getLogger(__name__)


class MockSecurityManager(FabAirflowSecurityManagerOverride):
    """Mock Security Manager for testing purposes."""

    VIEWER_VMS = {
        "Airflow",
    }


class SomeModel(_TestBase):
    __tablename__ = "some_model"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    field_string: Mapped[str] = mapped_column(String(50), unique=True, nullable=False)
    field_integer: Mapped[int | None] = mapped_column(Integer())
    field_float: Mapped[float | None] = mapped_column(Float())
    field_date: Mapped[datetime.date | None] = mapped_column(Date())

    def __repr__(self):
        return str(self.field_string)


class SomeModelView(ModelView):
    datamodel = SQLAInterface(SomeModel)
    base_permissions = [
        "can_list",
        "can_show",
        "can_add",
        permissions.ACTION_CAN_EDIT,
        permissions.ACTION_CAN_DELETE,
    ]
    list_columns = ["field_string", "field_integer", "field_float", "field_date"]


class SomeBaseView(BaseView):
    route_base = ""

    @expose("/some_action")
    @has_access
    def some_action(self):
        return "action!"


def _clear_db_dag_and_runs():
    clear_db_runs()
    clear_db_dags()
    clear_db_dag_bundles()


def _delete_dag_permissions(dag_id, security_manager):
    dag_resource_name = _resource_name(dag_id, permissions.RESOURCE_DAG)
    for dag_action_name in security_manager.DAG_ACTIONS:
        security_manager.delete_permission(dag_action_name, dag_resource_name)


def _create_dag_bundle(bundle_name, session):
    bundle = DagBundleModel(name=bundle_name)
    session.add(bundle)
    session.commit()
    return bundle


def _delete_dag_bundle(bundle_name, session):
    session.execute(delete(DagBundleModel).where(DagBundleModel.name == bundle_name))
    session.commit()


def _create_dag_model(dag_id, bundle_name, session, security_manager):
    dag_model = DagModel(dag_id=dag_id, bundle_name=bundle_name)
    session.add(dag_model)
    session.commit()
    security_manager.sync_perm_for_dag(dag_id, access_control=None)
    return dag_model


def _delete_dag_model(dag_model, session, security_manager):
    session.delete(dag_model)
    session.commit()
    _delete_dag_permissions(dag_model.dag_id, security_manager)


def _can_read_dag(dag_id: str, user) -> bool:
    from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails

    return get_auth_manager().is_authorized_dag(method="GET", details=DagDetails(id=dag_id), user=user)


def _can_edit_dag(dag_id: str, user) -> bool:
    from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails

    return get_auth_manager().is_authorized_dag(method="PUT", details=DagDetails(id=dag_id), user=user)


def _can_delete_dag(dag_id: str, user) -> bool:
    from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails

    return get_auth_manager().is_authorized_dag(method="DELETE", details=DagDetails(id=dag_id), user=user)


def _has_all_dags_access(user) -> bool:
    return get_auth_manager().is_authorized_dag(
        method="GET", user=user
    ) or get_auth_manager().is_authorized_dag(method="PUT", user=user)


@contextlib.contextmanager
def _create_dag_model_context(dag_id, session, security_manager):
    bundle_name = "testing"
    _create_dag_bundle(bundle_name, session)
    dag = _create_dag_model(dag_id, bundle_name, session, security_manager)
    yield dag
    _delete_dag_model(dag, session, security_manager)
    _delete_dag_bundle(bundle_name, session)


@pytest.fixture(scope="module", autouse=True)
def clear_db_after_suite():
    yield None
    _clear_db_dag_and_runs()


@pytest.fixture(autouse=True)
def clear_db_before_test():
    _clear_db_dag_and_runs()


@pytest.fixture(scope="module")
def app():
    with conf_vars(
        {
            (
                "core",
                "auth_manager",
            ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        }
    ):
        _app = application.create_app(enable_plugins=False)
        _app.config["WTF_CSRF_ENABLED"] = False
        try:
            with _app.app_context():
                yield _app
        finally:
            # Dispose the flask_sqlalchemy per-app engine so its pooled
            # connections don't survive the module in long CI runs.
            with _app.app_context():
                for fab_engine in _app.extensions["sqlalchemy"].engines.values():
                    fab_engine.dispose()


@pytest.fixture(scope="module")
def app_builder(app):
    app_builder = app.appbuilder
    app_builder.add_view(SomeBaseView, "SomeBaseView", category="BaseViews")
    app_builder.add_view(SomeModelView, "SomeModelView", category="ModelViews")
    return app.appbuilder


@pytest.fixture(scope="module")
def security_manager(app_builder):
    return app_builder.sm


@pytest.fixture(scope="module")
def session(app_builder):
    return app_builder.session


class TestDeclarativeCustomRoles:
    @pytest.fixture(autouse=True)
    def cleanup_configured_role(self, security_manager):
        yield
        security_manager.session.rollback()
        if security_manager.find_role("ConfigAnalyst") is not None:
            security_manager.delete_role("ConfigAnalyst")

    @pytest.mark.parametrize("update_permissions", [True, False])
    def test_startup_creates_role_only_when_permission_updates_enabled(
        self, security_manager, update_permissions
    ):
        auth_manager = FabAuthManager()
        auth_manager.security_manager = security_manager
        with conf_vars(
            {
                ("fab", "update_fab_perms"): str(update_permissions),
                ("fab", "custom_roles"): json.dumps(
                    {"ConfigAnalyst": [{"action": "can_read", "resource": "DAGs"}]}
                ),
            }
        ):
            auth_manager._sync_appbuilder_roles()
        role = security_manager.find_role("ConfigAnalyst")
        if update_permissions:
            assert {(perm.action.name, perm.resource.name) for perm in role.permissions} == {
                ("can_read", "DAGs"),
                ("can_read", "Website"),
            }
        else:
            assert role is None

    @conf_vars({("fab", "update_fab_perms"): "False", ("fab", "custom_roles"): '{"ConfigAnalyst": []}'})
    def test_explicit_sync_creates_role_and_adds_homepage_permission(self, security_manager):
        security_manager.sync_roles()
        role = security_manager.find_role("ConfigAnalyst")
        assert {(perm.action.name, perm.resource.name) for perm in role.permissions} == {
            ("can_read", "Website")
        }

    @conf_vars({("fab", "custom_roles"): '{"ConfigAnalyst": [{"action": "can_read", "resource": "DAGs"}]}'})
    def test_sync_preserves_existing_role_without_adding_configured_permissions(self, security_manager):
        role = security_manager.add_role("ConfigAnalyst")
        permission = security_manager.create_permission("can_edit", "DAGs")
        security_manager.add_permission_to_role(role, permission)
        security_manager.sync_roles()
        role = security_manager.find_role("ConfigAnalyst")
        assert {(perm.action.name, perm.resource.name) for perm in role.permissions} == {
            ("can_edit", "DAGs"),
            ("can_read", "Website"),
        }


@pytest.fixture
def role(request, app, security_manager):
    params = request.param
    _role = None
    params["mock_roles"] = [{"role": params["name"], "perms": params["permissions"]}]
    if params.get("create", True):
        security_manager.bulk_sync_roles(params["mock_roles"])
        _role = security_manager.find_role(params["name"])
    yield _role, params
    delete_role(app, params["name"])


@pytest.fixture
def mock_dag_models(request, session, security_manager):
    dags_ids = request.param
    bundle_name = "testing"
    _create_dag_bundle(bundle_name, session)
    dags = [_create_dag_model(dag_id, bundle_name, session, security_manager) for dag_id in dags_ids]

    yield dags_ids

    for dag in dags:
        _delete_dag_model(dag, session, security_manager)
    _delete_dag_bundle(bundle_name, session)


@pytest.fixture
def sample_dags(security_manager):
    dags = [
        DAG("has_access_control", schedule=None, access_control={"Public": {permissions.ACTION_CAN_READ}}),
        DAG("no_access_control", schedule=None),
    ]

    yield dags

    for dag in dags:
        _delete_dag_permissions(dag.dag_id, security_manager)


@pytest.fixture(scope="module")
def has_dag_perm(security_manager):
    def _has_dag_perm(perm, dag_id, user):
        from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails

        return get_auth_manager().is_authorized_dag(method=perm, details=DagDetails(id=dag_id), user=user)

    return _has_dag_perm


@pytest.fixture(scope="module")
def assert_user_has_dag_perms(has_dag_perm):
    def _assert_user_has_dag_perms(perms, dag_id, user=None):
        for perm in perms:
            assert has_dag_perm(perm, dag_id, user), f"User should have '{perm}' on DAG '{dag_id}'"

    return _assert_user_has_dag_perms


@pytest.fixture(scope="module")
def assert_user_does_not_have_dag_perms(has_dag_perm):
    def _assert_user_does_not_have_dag_perms(dag_id, perms, user=None):
        for perm in perms:
            assert not has_dag_perm(perm, dag_id, user), f"User should not have '{perm}' on DAG '{dag_id}'"

    return _assert_user_does_not_have_dag_perms


@pytest.mark.parametrize(
    "role",
    [{"name": "MyRole3", "permissions": [("can_some_action", "SomeBaseView")]}],
    indirect=True,
)
def test_bulk_sync_roles_baseview(app, security_manager, role):
    _role, params = role
    assert _role is not None
    assert len(_role.permissions) == len(params["permissions"])


@pytest.mark.parametrize(
    "role",
    [
        {
            "name": "MyRole2",
            "permissions": [
                ("can_list", "SomeModelView"),
                ("can_show", "SomeModelView"),
                ("can_add", "SomeModelView"),
                (permissions.ACTION_CAN_EDIT, "SomeModelView"),
                (permissions.ACTION_CAN_DELETE, "SomeModelView"),
            ],
        }
    ],
    indirect=True,
)
def test_bulk_sync_roles_modelview(app, security_manager, role):
    _role, params = role
    assert role is not None
    assert len(_role.permissions) == len(params["permissions"])

    # Check short circuit works
    with assert_queries_count(2):  # One for Permission, one for roles
        security_manager.bulk_sync_roles(params["mock_roles"])


@pytest.mark.parametrize(
    "role",
    [{"name": "Test_Role", "permissions": []}],
    indirect=True,
)
def test_update_and_verify_permission_role(app, security_manager, role):
    _role, params = role
    perm = security_manager.get_permission(permissions.ACTION_CAN_EDIT, permissions.RESOURCE_ROLE)
    security_manager.add_permission_to_role(_role, perm)
    role_perms_len = len(_role.permissions)

    security_manager.bulk_sync_roles(params["mock_roles"])
    new_role_perms_len = len(_role.permissions)

    assert role_perms_len == new_role_perms_len
    assert new_role_perms_len == 1


def test_verify_public_role_has_no_permissions(security_manager):
    public = security_manager.find_role("Public")
    assert public.permissions == []


@patch.object(FabAuthManager, "is_logged_in", autospec=True)
def test_verify_default_anon_user_has_no_accessible_dag_ids(
    mock_is_logged_in, app, session, security_manager
):
    with app.app_context():
        mock_is_logged_in.return_value = False
        user = AnonymousUser()
        app.config["AUTH_ROLE_PUBLIC"] = "Public"
        assert security_manager.get_user_roles(user) == [security_manager.get_public_role()]

        with _create_dag_model_context("test_dag_id", session, security_manager):
            security_manager.sync_roles()

            assert get_auth_manager().get_authorized_dag_ids(user=user) == set()


def test_verify_default_anon_user_has_no_access_to_specific_dag(app, session, security_manager, has_dag_perm):
    with app.app_context():
        user = AnonymousUser()
        app.config["AUTH_ROLE_PUBLIC"] = "Public"
        assert security_manager.get_user_roles(user) == [security_manager.get_public_role()]

        dag_id = "test_dag_id"
        with _create_dag_model_context(dag_id, session, security_manager):
            security_manager.sync_roles()

            assert _can_read_dag(dag_id, user) is False
            assert _can_edit_dag(dag_id, user) is False
            assert has_dag_perm("GET", dag_id, user) is False
            assert has_dag_perm("PUT", dag_id, user) is False


@patch.object(FabAuthManager, "is_logged_in", autospec=True)
@pytest.mark.parametrize(
    "mock_dag_models",
    [["test_dag_id_1", "test_dag_id_2", "test_dag_id_3"]],
    indirect=True,
)
def test_verify_anon_user_with_admin_role_has_all_dag_access(
    mock_is_logged_in, app, security_manager, mock_dag_models
):
    test_dag_ids = mock_dag_models
    with app.app_context():
        app.config["AUTH_ROLE_PUBLIC"] = "Admin"
        mock_is_logged_in.return_value = False
        user = AnonymousUser()

        assert security_manager.get_user_roles(user) == [security_manager.get_public_role()]

        security_manager.sync_roles()

        assert get_auth_manager().get_authorized_dag_ids(user=user) == set(test_dag_ids)


def test_verify_anon_user_with_admin_role_has_access_to_each_dag(
    app, session, security_manager, has_dag_perm
):
    with app.app_context():
        user = AnonymousUser()
        app.config["AUTH_ROLE_PUBLIC"] = "Admin"

        # Call `.get_user_roles` bc `user` is a mock and the `user.roles` prop needs to be set.
        user.roles = security_manager.get_user_roles(user)
        assert user.roles == [security_manager.get_public_role()]

        test_dag_ids = ["test_dag_id_1", "test_dag_id_2", "test_dag_id_3", "test_dag_id_4.with_dot"]

        for dag_id in test_dag_ids:
            with _create_dag_model_context(dag_id, session, security_manager):
                security_manager.sync_roles()

                assert _can_read_dag(dag_id, user) is True
                assert _can_edit_dag(dag_id, user) is True
                assert has_dag_perm("GET", dag_id, user) is True
                assert has_dag_perm("PUT", dag_id, user) is True


def test_get_user_roles(app_builder, security_manager):
    user = User()
    roles = app_builder.sm.find_role("Admin")
    user.roles = [roles]
    assert security_manager.get_user_roles(user) == [roles]


def test_get_user_roles_for_anonymous_user(app, security_manager):
    viewer_role_perms = {
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG_DEPENDENCIES),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG_CODE),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG_RUN),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG_VERSION),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG_WARNING),
        (permissions.ACTION_CAN_READ, RESOURCE_ASSET),
        (permissions.ACTION_CAN_READ, RESOURCE_ASSET_ALIAS),
        (permissions.ACTION_CAN_READ, RESOURCE_BACKFILL),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_CLUSTER_ACTIVITY),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_IMPORT_ERROR),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_JOB),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_POOL),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_SLA_MISS),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_TASK_INSTANCE),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_TASK_LOG),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_XCOM),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_HITL_DETAIL),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_MY_PASSWORD),
        (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_MY_PASSWORD),
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_MY_PROFILE),
        (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_MY_PROFILE),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_BROWSE_MENU),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_DAG),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_DAG_DEPENDENCIES),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_DAG_RUN),
        (permissions.ACTION_CAN_ACCESS_MENU, RESOURCE_ASSET),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_CLUSTER_ACTIVITY),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_JOB),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_SLA_MISS),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_TASK_INSTANCE),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_DOCS_MENU),
        (permissions.ACTION_CAN_ACCESS_MENU, permissions.RESOURCE_DOCS),
    }
    app.config["AUTH_ROLE_PUBLIC"] = "Viewer"

    with app.app_context():
        user = AnonymousUser()

        perms_views = set()
        for role in security_manager.get_user_roles(user):
            perms_views.update({(perm.action.name, perm.resource.name) for perm in role.permissions})
        assert perms_views == viewer_role_perms


def test_get_current_user_permissions(app):
    action = "can_some_action"
    resource = "SomeBaseView"

    with app.app_context():
        with create_user_scope(
            app,
            username="get_current_user_permissions",
            role_name="MyRole5",
            permissions=[
                (action, resource),
            ],
        ) as user:
            assert user.perms == {(action, resource)}

        with create_user_scope(
            app,
            username="no_perms",
        ) as user:
            assert len(user.perms) == 0


@patch.object(FabAuthManager, "is_logged_in", autospec=True)
def test_get_accessible_dag_ids(mock_is_logged_in, app, security_manager, session, testing_dag_bundle):
    role_name = "MyRole1"
    permission_action = [permissions.ACTION_CAN_READ]
    dag_id = "dag_id"
    username = "ElUser"
    with app.app_context():
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG),
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG),
            ],
        ) as user:
            mock_is_logged_in.return_value = True
            if hasattr(DagModel, "schedule_interval"):  # Airflow 2 compat.
                dag_model = DagModel(
                    dag_id=dag_id,
                    bundle_name="testing",
                    fileloc="/tmp/dag_.py",
                    schedule_interval="2 2 * * *",
                )
            else:  # Airflow 3.
                dag_model = DagModel(
                    dag_id=dag_id,
                    bundle_name="testing",
                    fileloc="/tmp/dag_.py",
                    timetable_summary="2 2 * * *",
                )
            session.add(dag_model)
            session.commit()

            security_manager.sync_perm_for_dag(dag_id, access_control={role_name: permission_action})

            assert get_auth_manager().get_authorized_dag_ids(user=user) == {"dag_id"}


@patch.object(FabAuthManager, "is_logged_in", autospec=True)
def test_dont_get_inaccessible_dag_ids_for_dag_resource_permission(
    mock_is_logged_in, app, security_manager, session, testing_dag_bundle
):
    # In this test case,
    # get_authorized_dag_ids() don't return DAGs to which the user has CAN_EDIT action
    username = "Monsieur User"
    role_name = "MyRole1"
    permission_action = [permissions.ACTION_CAN_EDIT]
    dag_id = "dag_id"
    with app.app_context():
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
            permissions=[
                (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_DAG),
            ],
        ) as user:
            mock_is_logged_in.return_value = True
            if hasattr(DagModel, "schedule_interval"):  # Airflow 2 compat.
                dag_model = DagModel(
                    dag_id=dag_id,
                    bundle_name="testing",
                    fileloc="/tmp/dag_.py",
                    schedule_interval="2 2 * * *",
                )
            else:  # Airflow 3.
                dag_model = DagModel(
                    dag_id=dag_id,
                    bundle_name="testing",
                    fileloc="/tmp/dag_.py",
                    timetable_summary="2 2 * * *",
                )
            session.add(dag_model)
            session.commit()

            security_manager.sync_perm_for_dag(dag_id, access_control={role_name: permission_action})

            assert get_auth_manager().get_authorized_dag_ids(user=user) == set()


def test_has_access(security_manager):
    user = mock.MagicMock(spec=User)
    action_name = ACTION_CAN_READ
    resource_name = "resource"
    user.perms = [(action_name, resource_name)]
    assert security_manager.has_access(action_name, resource_name, user)


def test_sync_perm_for_dag_creates_permissions_on_resources(security_manager):
    test_dag_id = "TEST_DAG"
    prefixed_test_dag_id = f"DAG:{test_dag_id}"
    security_manager.sync_perm_for_dag(test_dag_id, access_control=None)
    assert security_manager.get_permission(permissions.ACTION_CAN_READ, prefixed_test_dag_id) is not None
    assert security_manager.get_permission(permissions.ACTION_CAN_EDIT, prefixed_test_dag_id) is not None


@pytest.mark.parametrize(
    ("missing_permissions", "expected_query_count"),
    [
        pytest.param(set(), 1, id="all-exist"),
        pytest.param({(permissions.ACTION_CAN_EDIT, "DAG:TEST_DAG_RESYNC")}, 7, id="one-missing"),
    ],
)
def test_sync_perm_for_dag_only_creates_missing_permissions(
    security_manager, missing_permissions, expected_query_count
):
    test_dag_id = "TEST_DAG_RESYNC"
    security_manager.sync_perm_for_dag(test_dag_id, access_control=None)
    for action_name, resource_name in missing_permissions:
        security_manager.delete_permission(action_name, resource_name)
        assert security_manager.get_permission(action_name, resource_name) is None

    with assert_queries_count(expected_query_count):
        security_manager.sync_perm_for_dag(test_dag_id, access_control=None)

    for action_name, resource_name in missing_permissions:
        assert security_manager.get_permission(action_name, resource_name) is not None


def test_sync_perm_for_dag_creates_permissions_for_specified_roles(app, security_manager):
    test_dag_id = "TEST_DAG"
    test_role = "limited-role"
    security_manager.bulk_sync_roles([{"role": test_role, "perms": []}])
    with app.app_context():
        with create_user_scope(
            app,
            username="test_user",
            role_name=test_role,
            permissions=[],
        ) as user:
            security_manager.sync_perm_for_dag(
                test_dag_id, access_control={test_role: {"can_read", "can_edit"}}
            )
            assert _can_read_dag(test_dag_id, user)
            assert _can_edit_dag(test_dag_id, user)
            assert not _can_delete_dag(test_dag_id, user)


def test_sync_perm_for_dag_removes_existing_permissions_if_empty(app, security_manager):
    test_dag_id = "TEST_DAG"
    test_role = "limited-role"

    with app.app_context():
        with create_user_scope(
            app,
            username="test_user",
            role_name=test_role,
            permissions=[],
        ) as user:
            security_manager.bulk_sync_roles(
                [
                    {
                        "role": test_role,
                        "perms": [
                            (permissions.ACTION_CAN_READ, f"DAG:{test_dag_id}"),
                            (permissions.ACTION_CAN_EDIT, f"DAG:{test_dag_id}"),
                            (permissions.ACTION_CAN_DELETE, f"DAG:{test_dag_id}"),
                        ],
                    }
                ]
            )

            assert _can_read_dag(test_dag_id, user)
            assert _can_edit_dag(test_dag_id, user)
            assert _can_delete_dag(test_dag_id, user)

            # Need to clear cache on user perms
            user._perms = None

            security_manager.sync_perm_for_dag(test_dag_id, access_control={test_role: {}})

            assert not _can_read_dag(test_dag_id, user)
            assert not _can_edit_dag(test_dag_id, user)
            assert not _can_delete_dag(test_dag_id, user)


def test_sync_perm_for_dag_removes_permissions_from_other_roles(app, security_manager):
    test_dag_id = "TEST_DAG"
    test_role = "limited-role"

    with app.app_context():
        with create_user_scope(
            app,
            username="test_user",
            role_name=test_role,
            permissions=[],
        ) as user:
            security_manager.bulk_sync_roles(
                [
                    {
                        "role": test_role,
                        "perms": [
                            (permissions.ACTION_CAN_READ, f"DAG:{test_dag_id}"),
                            (permissions.ACTION_CAN_EDIT, f"DAG:{test_dag_id}"),
                            (permissions.ACTION_CAN_DELETE, f"DAG:{test_dag_id}"),
                        ],
                    },
                    {"role": "other_role", "perms": []},
                ]
            )

            assert _can_read_dag(test_dag_id, user)
            assert _can_edit_dag(test_dag_id, user)
            assert _can_delete_dag(test_dag_id, user)

            # Need to clear cache on user perms
            user._perms = None

            security_manager.sync_perm_for_dag(test_dag_id, access_control={"other_role": {"can_read"}})

            assert not _can_read_dag(test_dag_id, user)
            assert not _can_edit_dag(test_dag_id, user)
            assert not _can_delete_dag(test_dag_id, user)


def test_sync_perm_for_dag_does_not_prune_roles_when_access_control_unset(app, security_manager):
    test_dag_id = "TEST_DAG"
    test_role = "limited-role"

    with app.app_context():
        with create_user_scope(
            app,
            username="test_user",
            role_name=test_role,
            permissions=[],
        ) as user:
            security_manager.bulk_sync_roles(
                [
                    {
                        "role": test_role,
                        "perms": [
                            (permissions.ACTION_CAN_READ, f"DAG:{test_dag_id}"),
                            (permissions.ACTION_CAN_EDIT, f"DAG:{test_dag_id}"),
                        ],
                    },
                ]
            )

            assert _can_read_dag(test_dag_id, user)
            assert _can_edit_dag(test_dag_id, user)

            # Need to clear cache on user perms
            user._perms = None

            security_manager.sync_perm_for_dag(test_dag_id, access_control=None)

            assert _can_read_dag(test_dag_id, user)
            assert _can_edit_dag(test_dag_id, user)


def test_has_all_dag_access(app, security_manager):
    for role_name in ["Admin", "Viewer", "Op", "User"]:
        with app.app_context():
            with create_user_scope(
                app,
                username="user",
                role_name=role_name,
            ) as user:
                assert _has_all_dags_access(user)

    with app.app_context():
        with create_user_scope(
            app,
            username="user",
            role_name="read_all",
            permissions=[(permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG)],
        ) as user:
            assert _has_all_dags_access(user)

    with app.app_context():
        with create_user_scope(
            app,
            username="user",
            role_name="edit_all",
            permissions=[(permissions.ACTION_CAN_EDIT, permissions.RESOURCE_DAG)],
        ) as user:
            assert _has_all_dags_access(user)

    with app.app_context():
        with create_user_scope(
            app,
            username="user",
            role_name="nada",
            permissions=[],
        ) as user:
            assert not _has_all_dags_access(user)


def test_access_control_with_non_existent_role(security_manager):
    with pytest.raises(DagAccessControlValidationError) as ctx:
        security_manager._sync_dag_view_permissions(
            dag_id="access-control-test",
            access_control={
                "this-role-does-not-exist": [permissions.ACTION_CAN_EDIT, permissions.ACTION_CAN_READ]
            },
        )
    assert "role does not exist" in str(ctx.value)
    assert isinstance(ctx.value, FabException)
    assert isinstance(ctx.value, ValueError)


def test_access_control_with_non_allowed_resource(security_manager):
    with pytest.raises(DagAccessControlValidationError) as ctx:
        security_manager._sync_dag_view_permissions(
            dag_id="access-control-test",
            access_control={
                "Public": {
                    permissions.RESOURCE_POOL: {permissions.ACTION_CAN_EDIT, permissions.ACTION_CAN_READ}
                }
            },
        )
    assert "invalid resource name" in str(ctx.value)


def test_all_dag_access_doesnt_give_non_dag_access(app, security_manager):
    username = "dag_access_user"
    role_name = "dag_access_role"
    with app.app_context():
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG),
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG),
            ],
        ) as user:
            assert security_manager.has_access(permissions.ACTION_CAN_READ, permissions.RESOURCE_DAG, user)
            assert not security_manager.has_access(
                permissions.ACTION_CAN_READ, permissions.RESOURCE_TASK_INSTANCE, user
            )


@pytest.mark.parametrize(
    "action",
    [
        "can_varimport",  # a real action, but not a member of DAG_ACTIONS
        "can_eat_pudding",  # clearly not a real action
    ],
)
def test_access_control_with_invalid_permission(app, security_manager, action):
    username = "LaUser"
    rolename = "team-a"
    with create_user_scope(
        app,
        username=username,
        role_name=rolename,
    ):
        with pytest.raises(DagAccessControlValidationError) as ctx:
            security_manager._sync_dag_view_permissions(
                "access_control_test",
                access_control={rolename: {action}},
            )
        assert "invalid permissions" in str(ctx.value)
        if hasattr(permissions, "resource_name"):
            assert "invalid permission" in str(ctx.value)
        else:
            # Test with old airflow running new FAB
            assert "invalid resource name" in str(ctx.value)


def test_access_control_is_set_on_init(
    app,
    security_manager,
    assert_user_has_dag_perms,
    assert_user_does_not_have_dag_perms,
):
    username = "access_control_is_set_on_init"
    role_name = "team-a"
    negated_role = "NOT-team-a"
    with app.app_context():
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
            permissions=[],
        ) as user:
            security_manager._sync_dag_view_permissions(
                "access_control_test",
                access_control={role_name: [permissions.ACTION_CAN_EDIT, permissions.ACTION_CAN_READ]},
            )
            assert_user_has_dag_perms(
                perms=["PUT", "GET"],
                dag_id="access_control_test",
                user=user,
            )

            security_manager.bulk_sync_roles([{"role": negated_role, "perms": []}])
            set_user_single_role(app, user, role_name=negated_role)
            assert_user_does_not_have_dag_perms(
                perms=["PUT", "GET"],
                dag_id="access_control_test",
                user=user,
            )


@pytest.mark.parametrize(
    ("access_control_before", "access_control_after"),
    [
        (READ_WRITE, READ_ONLY),
        # old access control format
        ({permissions.ACTION_CAN_READ, permissions.ACTION_CAN_EDIT}, {permissions.ACTION_CAN_READ}),
    ],
    ids=["new_access_control_format", "old_access_control_format"],
)
def test_access_control_stale_perms_are_revoked(
    app,
    security_manager,
    assert_user_has_dag_perms,
    assert_user_does_not_have_dag_perms,
    access_control_before,
    access_control_after,
):
    username = "access_control_stale_perms_are_revoked"
    role_name = "team-a"
    with app.app_context():
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
            permissions=[],
        ) as user:
            set_user_single_role(app, user, role_name="team-a")
            security_manager._sync_dag_view_permissions(
                "access_control_test", access_control={"team-a": access_control_before}
            )
            assert_user_has_dag_perms(perms=["GET", "PUT"], dag_id="access_control_test", user=user)

            security_manager._sync_dag_view_permissions(
                "access_control_test", access_control={"team-a": access_control_after}
            )
            # Clear the cache, to make it pick up new rol perms
            user._perms = None
            assert_user_has_dag_perms(perms=["GET"], dag_id="access_control_test", user=user)
            assert_user_does_not_have_dag_perms(perms=["PUT"], dag_id="access_control_test", user=user)


def test_override_role_vm(app_builder):
    test_security_manager = MockSecurityManager(appbuilder=app_builder)
    assert len(test_security_manager.VIEWER_VMS) == 1
    assert {"Airflow"} == test_security_manager.VIEWER_VMS


@pytest.mark.skipif(AIRFLOW_V_3_1_PLUS, reason="Different dag bag setup")
def test_create_dag_specific_permissions_airflow2(security_manager, monkeypatch, sample_dags):
    access_control = (
        {"Public": {"DAGs": {permissions.ACTION_CAN_READ}}}
        if hasattr(permissions, "resource_name")
        else {"Public": {permissions.ACTION_CAN_READ}}
    )

    import airflow.providers.fab.auth_manager.security_manager

    dagbag_class = airflow.providers.fab.auth_manager.security_manager.override.DagBag
    dagbag_mock = mock.create_autospec(dagbag_class, instance=True)
    collect_dags_from_db_mock = dagbag_mock.collect_dags_from_db
    dagbag_mock.dags = {dag.dag_id: dag for dag in sample_dags}
    dagbag_mock.collect_dags_from_db = collect_dags_from_db_mock
    dagbag_class_mock = mock.create_autospec(dagbag_class)
    dagbag_class_mock.return_value = dagbag_mock
    monkeypatch.setitem(
        airflow.providers.fab.auth_manager.security_manager.override.__dict__, "DagBag", dagbag_class_mock
    )
    monkeypatch.setattr(
        security_manager,
        "_sync_dag_view_permissions",
        mock.create_autospec(security_manager._sync_dag_view_permissions),
    )

    for dag in sample_dags:
        dag_resource_name = _resource_name(dag.dag_id, permissions.RESOURCE_DAG)
        all_perms = security_manager.get_all_permissions()
        assert ("can_read", dag_resource_name) not in all_perms
        assert ("can_edit", dag_resource_name) not in all_perms

    security_manager.create_dag_specific_permissions()

    dagbag_class_mock.assert_called_once_with(read_dags_from_db=True)
    collect_dags_from_db_mock.assert_called_once_with()

    for dag in sample_dags:
        dag_resource_name = _resource_name(dag.dag_id, permissions.RESOURCE_DAG)
        all_perms = security_manager.get_all_permissions()
        assert ("can_read", dag_resource_name) in all_perms
        assert ("can_edit", dag_resource_name) in all_perms

    security_manager._sync_dag_view_permissions.assert_called_once_with(
        "has_access_control",
        access_control,
    )

    del dagbag_mock.dags["has_access_control"]
    with assert_queries_count(2):  # two query to get all perms; dagbag is mocked
        # The extra query happens at permission check
        security_manager.create_dag_specific_permissions()


@pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Different dag bag setup")
def test_create_dag_specific_permissions_airflow3(session, security_manager, monkeypatch, sample_dags):
    access_control = (
        {"Public": {"DAGs": {permissions.ACTION_CAN_READ}}}
        if hasattr(permissions, "resource_name")
        else {"Public": {permissions.ACTION_CAN_READ}}
    )

    import airflow.providers.fab.auth_manager.security_manager

    _iter_dags_mock = mock.create_autospec(
        airflow.providers.fab.auth_manager.security_manager.override._iter_dags, return_value=sample_dags
    )
    monkeypatch.setitem(
        airflow.providers.fab.auth_manager.security_manager.override.__dict__, "_iter_dags", _iter_dags_mock
    )
    monkeypatch.setattr(
        security_manager,
        "_sync_dag_view_permissions",
        mock.create_autospec(security_manager._sync_dag_view_permissions),
    )

    for dag in sample_dags:
        dag_resource_name = _resource_name(dag.dag_id, permissions.RESOURCE_DAG)
        all_perms = security_manager.get_all_permissions()
        assert ("can_read", dag_resource_name) not in all_perms
        assert ("can_edit", dag_resource_name) not in all_perms

    security_manager.create_dag_specific_permissions()

    assert _iter_dags_mock.mock_calls == [mock.call()]

    for dag in sample_dags:
        dag_resource_name = _resource_name(dag.dag_id, permissions.RESOURCE_DAG)
        all_perms = security_manager.get_all_permissions()
        assert ("can_read", dag_resource_name) in all_perms
        assert ("can_edit", dag_resource_name) in all_perms

    security_manager._sync_dag_view_permissions.assert_called_once_with(
        "has_access_control",
        access_control,
    )

    _iter_dags_mock.reset_mock()
    _iter_dags_mock.return_value = (d for d in sample_dags if d.dag_id != "has_access_control")
    with assert_queries_count(2):  # two query to get all perms; dagbag is mocked
        # The extra query happens at permission check
        security_manager.create_dag_specific_permissions()


def test_create_dag_specific_permissions_skips_dag_with_bad_access_control(security_manager, monkeypatch):
    """A single DAG with an invalid access_control must not abort syncing the remaining DAGs."""
    bad_dag = DAG("bad_access_control", schedule=None, access_control={"NonExistentRole": {ACTION_CAN_READ}})
    good_dag = DAG("good_access_control", schedule=None, access_control={"Public": {ACTION_CAN_READ}})

    import airflow.providers.fab.auth_manager.security_manager

    _iter_dags_mock = mock.create_autospec(
        airflow.providers.fab.auth_manager.security_manager.override._iter_dags,
        return_value=[bad_dag, good_dag],
    )
    monkeypatch.setitem(
        airflow.providers.fab.auth_manager.security_manager.override.__dict__, "_iter_dags", _iter_dags_mock
    )

    try:
        security_manager.create_dag_specific_permissions()

        good_perms = security_manager.get_all_permissions()
        good_resource_name = _resource_name(good_dag.dag_id, permissions.RESOURCE_DAG)
        assert (ACTION_CAN_READ, good_resource_name) in good_perms
    finally:
        _delete_dag_permissions(bad_dag.dag_id, security_manager)
        _delete_dag_permissions(good_dag.dag_id, security_manager)


def test_get_all_permissions(security_manager):
    with assert_queries_count(1):
        perms = security_manager.get_all_permissions()

    assert isinstance(perms, set)
    for perm in perms:
        assert len(perm) == 2
    assert ("can_read", "Connections") in perms


def test_get_all_non_dag_permissions(security_manager):
    with assert_queries_count(1):
        pvs = security_manager._get_all_non_dag_permissions()

    assert isinstance(pvs, dict)
    for (perm_name, viewmodel_name), perm in pvs.items():
        assert isinstance(perm_name, str)
        assert isinstance(viewmodel_name, str)
        assert isinstance(perm, security_manager.permission_model)

    assert ("can_read", "Connections") in pvs


def test_get_all_roles_with_permissions(security_manager):
    with assert_queries_count(1):
        roles = security_manager._get_all_roles_with_permissions()

    assert isinstance(roles, dict)
    for role_name, role in roles.items():
        assert isinstance(role_name, str)
        assert isinstance(role, security_manager.role_model)

    assert "Admin" in roles


def test_permissions_work_for_dags_with_dot_in_dagname(
    app,
    security_manager,
    assert_user_has_dag_perms,
    assert_user_does_not_have_dag_perms,
    session,
    testing_dag_bundle,
):
    username = "dag_permission_user"
    role_name = "dag_permission_role"
    dag_id = "dag_id_1"
    dag_id_2 = "dag_id_1.with_dot"
    bundle_name = "testing"
    with app.app_context():
        mock_roles = [
            {
                "role": role_name,
                "perms": [
                    (permissions.ACTION_CAN_READ, f"DAG:{dag_id}"),
                    (permissions.ACTION_CAN_EDIT, f"DAG:{dag_id}"),
                ],
            }
        ]
        with create_user_scope(
            app,
            username=username,
            role_name=role_name,
        ) as user:
            dag1 = DagModel(dag_id=dag_id, bundle_name=bundle_name)
            dag2 = DagModel(dag_id=dag_id_2, bundle_name=bundle_name)
            session.add_all([dag1, dag2])
            session.commit()
            security_manager.bulk_sync_roles(mock_roles)
            security_manager.sync_perm_for_dag(dag1.dag_id, access_control={role_name: READ_WRITE})
            security_manager.sync_perm_for_dag(dag2.dag_id, access_control=None)
            assert_user_has_dag_perms(perms=["GET", "PUT"], dag_id=dag_id, user=user)
            assert_user_does_not_have_dag_perms(perms=["GET", "PUT"], dag_id=dag_id_2, user=user)
            # Clean up DAG models and bundle
            session.execute(delete(DagModel))
            session.execute(delete(DagBundleModel).where(DagBundleModel.name == bundle_name))
            session.commit()


@pytest.fixture
def mock_security_manager(app_builder):
    mocked_security_manager = MockSecurityManager(appbuilder=app_builder)
    mocked_security_manager.update_user = mock.create_autospec(mocked_security_manager.update_user)
    return mocked_security_manager


@pytest.fixture
def new_user():
    user = User()
    user.login_count = None
    user.fail_login_count = None
    user.last_login = None
    return user


@pytest.fixture
def old_user():
    user = User()
    user.login_count = 42
    user.fail_login_count = 9
    user.last_login = datetime.datetime(1984, 12, 1, 0, 0, 0)
    return user


@time_machine.travel(datetime.datetime(1985, 11, 5, 1, 24, 0), tick=False)
def test_update_user_auth_stat_first_successful_auth(mock_security_manager, new_user):
    mock_security_manager.update_user_auth_stat(new_user, success=True)

    assert new_user.login_count == 1
    assert new_user.fail_login_count == 0
    mock_security_manager.update_user.assert_called_once_with(new_user)


@time_machine.travel(datetime.datetime(1985, 11, 5, 1, 24, 0), tick=False)
def test_update_user_auth_stat_subsequent_successful_auth(mock_security_manager, old_user):
    mock_security_manager.update_user_auth_stat(old_user, success=True)

    assert old_user.login_count == 43
    assert old_user.fail_login_count == 0
    mock_security_manager.update_user.assert_called_once_with(old_user)


@time_machine.travel(datetime.datetime(1985, 11, 5, 1, 24, 0), tick=False)
def test_update_user_auth_stat_first_unsuccessful_auth(mock_security_manager, new_user):
    mock_security_manager.update_user_auth_stat(new_user, success=False)

    assert new_user.login_count == 0
    assert new_user.fail_login_count == 1
    assert new_user.last_login is None
    mock_security_manager.update_user.assert_called_once_with(new_user)


@time_machine.travel(datetime.datetime(1985, 11, 5, 1, 24, 0), tick=False)
def test_update_user_auth_stat_subsequent_unsuccessful_auth(mock_security_manager, old_user):
    mock_security_manager.update_user_auth_stat(old_user, success=False)

    assert old_user.login_count == 42
    assert old_user.fail_login_count == 10
    assert old_user.last_login == datetime.datetime(1984, 12, 1, 0, 0, 0)
    mock_security_manager.update_user.assert_called_once_with(old_user)


def test_users_can_be_found(app, security_manager, session, caplog):
    """Test that usernames are case insensitive"""
    # Check no user before test
    users = security_manager.get_all_users()
    prior_user_count = len(users)

    create_user(app, "Test_cbf")  # cbf ==can be found

    assert create_user(app, "test_cbf") is None
    assert create_user(app, "TEST_CBF") is None
    assert create_user(app, "TeSt_cbf") is None
    assert security_manager.find_user("Test_cbf")
    users = security_manager.get_all_users()
    assert len(users) == 1 + prior_user_count
    delete_user(app, "Test_cbf")
    assert "Error adding new user to database" in caplog.text


OVERRIDE_STRING = "airflow.providers.fab.auth_manager.security_manager.override.{}"


@mock.patch(OVERRIDE_STRING.format("generate_password_hash"), autospec=True)
def test_hash_password_uses_fab_password_hash_method(mock_hash, app, security_manager):
    """_hash_password must forward FAB_PASSWORD_HASH_METHOD from app config to generate_password_hash."""
    with app.test_request_context():
        with mock.patch.dict(app.config, {"FAB_PASSWORD_HASH_METHOD": "pbkdf2:sha256"}):
            security_manager._hash_password("mypassword")
            mock_hash.assert_called_once_with("mypassword", method="pbkdf2:sha256")


@mock.patch(OVERRIDE_STRING.format("generate_password_hash"), autospec=True)
def test_hash_password_defaults_to_scrypt_when_config_absent(mock_hash, app, security_manager):
    """_hash_password falls back to scrypt when FAB_PASSWORD_HASH_METHOD is not in config."""
    with app.test_request_context():
        with mock.patch.dict(app.config, {}, clear=False) as cfg:
            cfg.pop("FAB_PASSWORD_HASH_METHOD", None)
            security_manager._hash_password("mypassword")
            mock_hash.assert_called_once_with("mypassword", method="scrypt")


def test_reset_password_uses_configured_hash_method(app, security_manager):
    """reset_password must use FAB_PASSWORD_HASH_METHOD, not werkzeug's default."""
    try:
        user = create_user(app, "hash_method_reset_test")
        with app.test_request_context():
            with mock.patch.dict(app.config, {"FAB_PASSWORD_HASH_METHOD": "pbkdf2:sha256"}):
                with mock.patch(
                    OVERRIDE_STRING.format("generate_password_hash"), autospec=True, return_value="hashed_pw"
                ) as mock_hash:
                    security_manager.reset_password(user.id, "newpassword")
                mock_hash.assert_called_with("newpassword", method="pbkdf2:sha256")
    finally:
        delete_user(app, "hash_method_reset_test")


@mock.patch(OVERRIDE_STRING.format("generate_password_hash"), autospec=True)
def test_add_user_uses_configured_hash_method(mock_hash, app, security_manager):
    """add_user must use FAB_PASSWORD_HASH_METHOD, not werkzeug's default."""
    mock_hash.return_value = "hashed_pw"
    with app.test_request_context():
        with mock.patch.dict(app.config, {"FAB_PASSWORD_HASH_METHOD": "pbkdf2:sha256"}):
            role = security_manager.find_role("Admin")
            try:
                security_manager.add_user(
                    username="hash_method_add_test",
                    first_name="Hash",
                    last_name="Test",
                    email="hash_method_add_test@example.com",
                    role=role,
                    password="plaintext",
                )
                mock_hash.assert_called_with("plaintext", method="pbkdf2:sha256")
            finally:
                delete_user(app, "hash_method_add_test")


USERNAME_WITHOUT_PASSWORD = "user_without_password"


@pytest.mark.parametrize("password", ["", "\x00"])
def test_reset_password_to_blank_stores_no_password_hash(password, app, security_manager):
    try:
        user = create_user(app, USERNAME_WITHOUT_PASSWORD)
        with app.test_request_context():
            assert security_manager.reset_password(user.id, password)
            assert security_manager.find_user(username=USERNAME_WITHOUT_PASSWORD).password is None
    finally:
        delete_user(app, USERNAME_WITHOUT_PASSWORD)


@pytest.mark.parametrize(
    "hash_method",
    [
        pytest.param(
            "scrypt",
            marks=pytest.mark.skipif(
                Version(importlib.metadata.version("werkzeug")) < Version("3.0.0"),
                reason="werkzeug < 3 has no scrypt",
            ),
        ),
        "pbkdf2:sha256",
    ],
)
@pytest.mark.parametrize("password", ["", "\x00", "\x00" * 8])
def test_blank_password_does_not_match_hash_of_empty_password(password, hash_method, app, security_manager):
    email = f"{USERNAME_WITHOUT_PASSWORD}@example.org"
    with app.test_request_context():
        delete_user(app, USERNAME_WITHOUT_PASSWORD)
        security_manager.add_user(
            username=USERNAME_WITHOUT_PASSWORD,
            first_name="No",
            last_name="Password",
            email=email,
            hashed_password=generate_password_hash("", method=hash_method),
        )
        try:
            assert security_manager.auth_user_db(USERNAME_WITHOUT_PASSWORD, password) is None
            assert security_manager.auth_user_db(email, password) is None
            assert not security_manager.check_password(USERNAME_WITHOUT_PASSWORD, password)
        finally:
            delete_user(app, USERNAME_WITHOUT_PASSWORD)


@pytest.mark.parametrize("password", ["", "\x00"])
def test_add_user_without_password_stores_no_password_hash(password, app, security_manager):
    with app.test_request_context():
        delete_user(app, USERNAME_WITHOUT_PASSWORD)
        try:
            user = security_manager.add_user(
                username=USERNAME_WITHOUT_PASSWORD,
                first_name="No",
                last_name="Password",
                email=f"{USERNAME_WITHOUT_PASSWORD}@example.org",
                password=password,
            )
            assert user.password is None
        finally:
            delete_user(app, USERNAME_WITHOUT_PASSWORD)


@pytest.mark.parametrize("password", ["", "\x00"])
def test_add_register_user_without_password_stores_no_password_hash(password, app, security_manager):
    with app.test_request_context():
        register_user = security_manager.add_register_user(
            USERNAME_WITHOUT_PASSWORD,
            "No",
            "Password",
            f"{USERNAME_WITHOUT_PASSWORD}@example.org",
            password=password,
        )
        try:
            assert register_user.password is None
        finally:
            security_manager.del_register_user(register_user)


def test_resource_name_does_not_collide_with_reserved_resource_names():
    # Regression: a Dag literally named "DAGs" (the global resource name, and a valid
    # dag_id) must resolve to its own per-DAG resource, never the global one.
    assert permissions.resource_name(permissions.RESOURCE_DAG, permissions.RESOURCE_DAG) == "DAG:DAGs"


def test_update_user_detached_instance(app, security_manager):
    """update_user must succeed when passed a detached User with unloaded lazy relationships."""
    try:
        created_user = create_user(app, "detached_user_before")
        user_id = created_user.id

        security_manager.session.expunge_all()
        detached_user = security_manager.session.scalar(select(User).where(User.id == user_id))
        assert detached_user is not None
        security_manager.session.expunge(detached_user)

        detached_state = inspect(detached_user)
        assert detached_state.detached
        assert "groups" in detached_state.unloaded

        detached_user.username = "detached_user_after"
        assert security_manager.update_user(detached_user) is True

        security_manager.update_user_auth_stat(detached_user)

        updated_user = security_manager.find_user("detached_user_after")
        assert updated_user is not None
        assert updated_user.id == user_id
        assert updated_user.login_count == 1
        assert security_manager.find_user("detached_user_before") is None
    finally:
        delete_user(app, "detached_user_before")
        delete_user(app, "detached_user_after")


def test_update_user_expired_detached_instance(app, security_manager):
    """update_user must succeed when passed an expired detached User."""
    try:
        created_user = create_user(app, "expired_detached_user")
        user_id = created_user.id

        security_manager.session.expire(created_user)
        security_manager.session.expunge(created_user)

        detached_state = inspect(created_user)
        assert detached_state.detached
        assert "id" in detached_state.unloaded
        assert "roles" in detached_state.unloaded
        assert "groups" in detached_state.unloaded

        assert security_manager.update_user(created_user) is True
        assert security_manager.find_user("expired_detached_user").id == user_id
    finally:
        delete_user(app, "expired_detached_user")


def test_update_user_changed_on(app, security_manager):
    """update_user must update changed_on only when roles or groups change."""
    group = None
    try:
        user = create_user(app, "attached_role_user", role_name="Public")
        original_changed_on = user.changed_on

        user.first_name = "Updated"
        with time_machine.travel(datetime.datetime(2029, 1, 1, tzinfo=datetime.UTC), tick=False):
            assert security_manager.update_user(user) is True

        refreshed_user = security_manager.find_user("attached_role_user")
        assert refreshed_user is not None
        assert refreshed_user.changed_on == original_changed_on

        viewer_role = security_manager.find_role("Viewer")
        assert viewer_role is not None
        refreshed_user.roles = [viewer_role]
        with time_machine.travel(datetime.datetime(2030, 1, 1, tzinfo=datetime.UTC), tick=False):
            assert security_manager.update_user(refreshed_user) is True

        refreshed_user = security_manager.find_user("attached_role_user")
        assert refreshed_user is not None
        assert refreshed_user.changed_on != original_changed_on
        assert refreshed_user.changed_on.replace(tzinfo=datetime.UTC) == datetime.datetime(
            2030, 1, 1, tzinfo=datetime.UTC
        )

        group = Group(name="changed_on_test_group")
        security_manager.session.add(group)
        security_manager.session.commit()

        refreshed_user = security_manager.find_user("attached_role_user")
        assert refreshed_user is not None
        refreshed_user.groups = [group]
        with time_machine.travel(datetime.datetime(2030, 1, 2, tzinfo=datetime.UTC), tick=False):
            assert security_manager.update_user(refreshed_user) is True

        refreshed_user = security_manager.find_user("attached_role_user")
        assert refreshed_user is not None
        assert refreshed_user.changed_on.replace(tzinfo=datetime.UTC) == datetime.datetime(
            2030, 1, 2, tzinfo=datetime.UTC
        )
    finally:
        delete_user(app, "attached_role_user")
        if group is not None:
            security_manager.session.execute(delete(Group).where(Group.name == "changed_on_test_group"))
            security_manager.session.commit()
