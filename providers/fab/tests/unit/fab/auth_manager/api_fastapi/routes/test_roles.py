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

from unittest.mock import ANY, MagicMock, patch

import pytest
from fastapi import HTTPException, status

from airflow.providers.fab.auth_manager.api_fastapi.datamodels.roles import (
    Action,
    ActionResource,
    PermissionCollectionResponse,
    Resource,
    RoleCollectionResponse,
    RoleResponse,
)
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.www.extensions.init_appbuilder import AirflowAppBuilder


@pytest.mark.db_test
class TestRoles:
    # POST /roles

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_create_role(self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy_out = RoleResponse(name="my_new_role", permissions=[])
        mock_roles.create_role.return_value = dummy_out

        with as_user():
            resp = test_client.post("/fab/v1/roles", json={"name": "my_new_role", "actions": []})
            assert resp.status_code == 200
            assert resp.json() == dummy_out.model_dump(by_alias=True)
            mock_roles.create_role.assert_called_once()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_create_role_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.post("/fab/v1/roles", json={"name": "r", "actions": []})
            assert resp.status_code == 403
            mock_roles.create_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_create_role_validation_422_empty_name(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.post("/fab/v1/roles", json={"name": "", "actions": []})
            assert resp.status_code == 422
            mock_roles.create_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_create_role_validation_422_missing_name(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.post("/fab/v1/roles", json={"actions": []})
            assert resp.status_code == 422
            mock_roles.create_role.assert_not_called()

    # GET /roles

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.parameters.conf", autospec=True)
    def test_get_roles_success_defaults(
        self,
        conf_mock,
        mock_get_flask_app,
        mock_get_auth_manager,
        mock_roles,
        test_client,
        as_user,
    ):
        conf_mock.getint.side_effect = lambda section, option: {
            "maximum_page_limit": 500,
            "fallback_page_limit": 25,
        }[option]

        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = RoleCollectionResponse(
            roles=[RoleResponse(name="viewer", permissions=[])],
            total_entries=1,
            limit=100,
            offset=0,
        )
        mock_roles.get_roles.return_value = dummy

        with as_user():
            resp = test_client.get("/fab/v1/roles")
            assert resp.status_code == 200
            assert resp.json() == dummy.model_dump(by_alias=True)
            mock_roles.get_roles.assert_called_once_with(order_by="name", limit=100, offset=0)
        mock_get_flask_app.return_value.app_context.assert_called_once()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.parameters.conf", autospec=True)
    def test_get_roles_passes_params_and_clamps_limit(
        self,
        conf_mock,
        mock_get_flask_app,
        mock_get_auth_manager,
        mock_roles,
        test_client,
        as_user,
    ):
        conf_mock.getint.side_effect = lambda section, option: {
            "maximum_page_limit": 50,
            "fallback_page_limit": 20,
        }[option]

        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = RoleCollectionResponse(roles=[], total_entries=0, limit=50, offset=7)
        mock_roles.get_roles.return_value = dummy

        with as_user():
            resp = test_client.get("/fab/v1/roles", params={"order_by": "-name", "limit": 1000, "offset": 7})
            assert resp.status_code == 200
            assert resp.json() == dummy.model_dump(by_alias=True)
            mock_roles.get_roles.assert_called_once_with(order_by="-name", limit=50, offset=7)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.parameters.conf", autospec=True)
    def test_get_roles_uses_fallback_when_limit_zero(
        self,
        conf_mock,
        mock_get_flask_app,
        mock_get_auth_manager,
        mock_roles,
        test_client,
        as_user,
    ):
        conf_mock.getint.side_effect = lambda section, option: {
            "maximum_page_limit": 100,
            "fallback_page_limit": 33,
        }[option]

        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = RoleCollectionResponse(roles=[], total_entries=0, limit=33, offset=0)
        mock_roles.get_roles.return_value = dummy

        with as_user():
            resp = test_client.get("/fab/v1/roles", params={"limit": 0})
            assert resp.status_code == 200
            assert resp.json() == dummy.model_dump(by_alias=True)
            mock_roles.get_roles.assert_called_once_with(order_by="name", limit=33, offset=0)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_roles_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.get("/fab/v1/roles")
            assert resp.status_code == 403
            mock_roles.get_roles.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_roles_validation_422_negative_offset(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.get("/fab/v1/roles", params={"offset": -1})
            assert resp.status_code == 422
            mock_roles.get_roles.assert_not_called()

    # DELETE /roles/{name}

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_delete_role(self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_roles.delete_role.return_value = None
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.delete("/fab/v1/roles/roleA")
            assert resp.status_code == 200
            mock_roles.delete_role.assert_called_once_with(name="roleA")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_delete_role_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.delete("/fab/v1/roles/roleA")
            assert resp.status_code == 403
            mock_roles.delete_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_delete_role_validation_404_not_found(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr
        mock_roles.delete_role.side_effect = HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Role with name 'non_existent_role' does not exist.",
        )

        with as_user():
            resp = test_client.delete("/fab/v1/roles/non_existent_role")
            assert resp.status_code == 404
            mock_roles.delete_role.assert_called_once_with(name="non_existent_role")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_delete_role_validation_404_empty_name(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.delete("/fab/v1/roles/")
            assert resp.status_code == 404
            mock_roles.delete_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_role(self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy_out = RoleResponse(name="roleA", permissions=[])
        mock_roles.get_role.return_value = dummy_out

        with as_user():
            resp = test_client.get("/fab/v1/roles/roleA")
            assert resp.status_code == 200
            assert resp.json() == dummy_out.model_dump(by_alias=True)
            mock_roles.get_role.assert_called_once_with(name="roleA")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_role_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.get("/fab/v1/roles/roleA")
            assert resp.status_code == 403
            mock_roles.get_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_role_validation_404_not_found(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr
        mock_roles.get_role.side_effect = HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Role with name 'non_existent_role' does not exist.",
        )

        with as_user():
            resp = test_client.get("/fab/v1/roles/non_existent_role")
            assert resp.status_code == 404
            mock_roles.get_role.assert_called_once_with(name="non_existent_role")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_role_validation_404_empty_name(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.get("/fab/v1/roles/")
            assert resp.status_code == 404
            mock_roles.get_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_patch_role(self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy_out = RoleResponse(name="roleA", permissions=[])
        mock_roles.patch_role.return_value = dummy_out

        with as_user():
            resp = test_client.patch("/fab/v1/roles/roleA", json={"name": "roleA", "actions": []})
            assert resp.status_code == 200
            assert resp.json() == dummy_out.model_dump(by_alias=True)
            mock_roles.patch_role.assert_called_once_with(name="roleA", body=ANY, update_mask=None)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_patch_role_with_update_mask(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy_out = RoleResponse(name="roleA", permissions=[])
        mock_roles.patch_role.return_value = dummy_out

        with as_user():
            resp = test_client.patch(
                "/fab/v1/roles/roleA",
                json={"name": "roleA", "actions": []},
                params={"update_mask": "name,actions"},
            )
            assert resp.status_code == 200
            assert resp.json() == dummy_out.model_dump(by_alias=True)
            mock_roles.patch_role.assert_called_once_with(name="roleA", body=ANY, update_mask="name,actions")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_path_role_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.patch("/fab/v1/roles/roleA", json={"name": "roleA", "actions": []})
            assert resp.status_code == 403
            mock_roles.patch_role.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_patch_role_validation_404_not_found(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr
        mock_roles.patch_role.side_effect = HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Role with name 'non_existent_role' does not exist.",
        )

        with as_user():
            resp = test_client.patch(
                "/fab/v1/roles/non_existent_role", json={"name": "non_existent_role", "actions": []}
            )
            assert resp.status_code == 404
            mock_roles.patch_role.assert_called_once_with(
                name="non_existent_role", body=ANY, update_mask=None
            )

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_patch_role_validation_404_empty_name(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr
        mock_roles.patch_role.side_effect = HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Role with name 'non_existent_role' does not exist.",
        )

        with as_user():
            resp = test_client.patch("/fab/v1/roles/", json={"name": "non_existent_role", "actions": []})
            assert resp.status_code == 404

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_path_role_unknown_update_mask(
        self, mock_get_flask_app, mock_get_auth_manager, mock_roles, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        mock_roles.patch_role.side_effect = HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="unknown_field in update_mask is unknown",
        )

        with as_user():
            resp = test_client.patch(
                "/fab/v1/roles/roleA",
                json={"name": "roleA", "actions": []},
                params={"update_mask": "unknown_field"},
            )
            assert resp.status_code == 400
            mock_roles.patch_role.assert_called_once_with(name="roleA", body=ANY, update_mask="unknown_field")

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_permissions_success(
        self, mock_get_flask_app, mock_get_auth_manager, mock_permissions, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = PermissionCollectionResponse(
            permissions=[ActionResource(action=Action(name="can_read"), resource=Resource(name="DAG"))],
            total_entries=1,
        )
        mock_permissions.get_permissions.return_value = dummy

        with as_user():
            resp = test_client.get("/fab/v1/permissions")
            assert resp.status_code == 200
            assert resp.json() == dummy.model_dump(by_alias=True)
            mock_permissions.get_permissions.assert_called_once_with(order_by="id", limit=100, offset=0)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    def test_get_permissions_forbidden(
        self, mock_get_flask_app, mock_get_auth_manager, mock_permissions, test_client, as_user
    ):
        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = False
        mock_get_auth_manager.return_value = mgr

        with as_user():
            resp = test_client.get("/fab/v1/permissions")
            assert resp.status_code == 403
            mock_permissions.get_permissions.assert_not_called()

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.parameters.conf", autospec=True)
    def test_get_permissions_passes_params_and_clamps_limit(
        self,
        conf_mock,
        mock_get_flask_app,
        mock_get_auth_manager,
        mock_permissions,
        test_client,
        as_user,
    ):
        conf_mock.getint.side_effect = lambda section, option: {
            "maximum_page_limit": 50,
            "fallback_page_limit": 20,
        }[option]

        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = PermissionCollectionResponse(permissions=[], total_entries=0)
        mock_permissions.get_permissions.return_value = dummy

        with as_user():
            resp = test_client.get(
                "/fab/v1/permissions", params={"order_by": "-id", "limit": 1000, "offset": 5}
            )
            assert resp.status_code == 200
            assert resp.json() == dummy.model_dump(by_alias=True)
            mock_permissions.get_permissions.assert_called_once_with(order_by="-id", limit=50, offset=5)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.roles.FABAuthManagerRoles", autospec=True)
    @patch("airflow.providers.fab.auth_manager.api_fastapi.security.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.roles._get_flask_app",
        autospec=True,
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.parameters.conf", autospec=True)
    def test_get_permissions_uses_fallback_when_limit_zero(
        self,
        conf_mock,
        mock_get_flask_app,
        mock_get_auth_manager,
        mock_permissions,
        test_client,
        as_user,
    ):
        conf_mock.getint.side_effect = lambda section, option: {
            "maximum_page_limit": 100,
            "fallback_page_limit": 33,
        }[option]

        mgr = MagicMock(spec=FabAuthManager)
        mgr.is_authorized_custom_view.return_value = True
        mock_get_auth_manager.return_value = mgr

        dummy = PermissionCollectionResponse(permissions=[], total_entries=0)
        mock_permissions.get_permissions.return_value = dummy

        with as_user():
            resp = test_client.get("/fab/v1/permissions", params={"limit": 0})
            assert resp.status_code == 200
            mock_permissions.get_permissions.assert_called_once_with(order_by="id", limit=33, offset=0)

    def test_requests_reuse_the_auth_manager_flask_app(self, real_app_client):
        auth_manager, client = real_app_client
        flask_app, appbuilder = auth_manager.flask_app, auth_manager.appbuilder

        with patch.object(
            AirflowAppBuilder, "init_app", autospec=True, side_effect=AirflowAppBuilder.init_app
        ) as init_app:
            responses = [client.get("/fab/v1/roles") for _ in range(2)]

        init_app.assert_not_called()
        assert auth_manager.flask_app is flask_app
        assert auth_manager.appbuilder is appbuilder
        assert [response.status_code for response in responses] == [200, 200]
        assert "Admin" in {role["name"] for role in responses[1].json()["roles"]}
