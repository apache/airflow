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

import importlib
import json
import re
from unittest.mock import DEFAULT, Mock, call, patch

import pytest
import requests
from keycloak import KeycloakAdmin
from keycloak.connection import ConnectionManager
from keycloak.exceptions import KeycloakGetError

from airflow.api_fastapi.auth.managers.models.resource_details import AccessView
from airflow.api_fastapi.common.types import MenuItem
from airflow.cli import cli_parser
from airflow.providers.keycloak.auth_manager.cli.commands import (
    LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING,
    LEGACY_READ_ONLY_UNCHANGED_WARNING,
    SUPER_ADMIN_ROLE_NAME,
    TEAM_ROLE_NAMES,
    TEAM_SCOPED_RESOURCE_NAMES,
    _attach_default_role_permissions,
    _attach_policy_to_resource_permission,
    _attach_policy_to_scope_permission,
    _attach_superadmin_permissions,
    _attach_team_menu_permissions,
    _attach_team_permissions,
    _create_permissions,
    _ensure_resource_server_decision_strategy,
    _ensure_role_policy,
    _get_default_permission_configs,
    _get_permission_configs,
    _get_resource_methods,
    _get_resource_names_to_create,
    _get_scopes_to_create,
    _get_standard_resource_scope_names,
    _preview_permission_update,
    _preview_resources,
    _update_admin_permission_resources,
    _update_read_only_permission_resources,
    _validate_permission_prerequisites,
    add_user_to_team_command,
    create_all_command,
    create_permissions_command,
    create_resources_command,
    create_roles_command,
    create_scopes_command,
    create_team_command,
)
from airflow.providers.keycloak.auth_manager.resources import KeycloakResource

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS

# Every team role keeps "Dag Bundles" on Airflow 3.4.0, which has the menu item but not its view.
DAG_BUNDLES_MENU = (
    ["Dag Bundles"] if hasattr(MenuItem, "DAG_BUNDLES") and not hasattr(AccessView, "DAG_BUNDLES") else []
)
EXISTING_ROLES = [{"name": role_name} for role_name in (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME)]
# From Airflow 3.4.1, the Dag bundles view is checked against ``OpView``.
OP_MENU = {"Config", "Connections", "Variables"} | (
    {"Dag Bundles"} if hasattr(MenuItem, "DAG_BUNDLES") and hasattr(AccessView, "DAG_BUNDLES") else set()
)
EXPECTED_DEFAULT_MENU_PERMISSIONS = [
    (
        "DefaultMenuAccess",
        [item.value for item in MenuItem if item.value not in OP_MENU],
        ["Viewer", "User", "Op", "Admin", "SuperAdmin"],
    ),
    (
        "OpMenuAccess",
        [item.value for item in MenuItem if item.value in OP_MENU],
        ["Op", "Admin", "SuperAdmin"],
    ),
]
EXPECTED_TEAM_MENU_RESOURCES = sorted(["Assets", "Dags", "Docs", *DAG_BUNDLES_MENU])
EXPECTED_TEAM_ADMIN_MENU_RESOURCES = sorted(
    ["Assets", "Connections", "Dags", "Docs", "Pools", "Variables", "XComs", *DAG_BUNDLES_MENU]
)
EXPECTED_TEAM_OP_MENU_RESOURCES = sorted(OP_MENU & {"Dag Bundles"})


@pytest.mark.parametrize(
    ("permission_name", "resources", "scopes", "roles"),
    [
        (
            "PoolRead",
            ["Pool"],
            ["GET", "LIST"],
            ["Viewer", "User", "Op", "Admin", "SuperAdmin"],
        ),
        (
            "ConnectionRead",
            ["Connection"],
            ["GET", "LIST"],
            ["Op", "Admin", "SuperAdmin"],
        ),
        (
            "VariableRead",
            ["Variable"],
            ["GET", "LIST"],
            ["Op", "Admin", "SuperAdmin"],
        ),
        (
            "ConfigurationRead",
            ["Configuration"],
            ["GET", "LIST"],
            ["Op", "Admin", "SuperAdmin"],
        ),
        (
            "AdminViewRead",
            ["AdminView"],
            ["GET", "LIST"],
            ["Admin", "SuperAdmin"],
        ),
        (
            "OpViewRead",
            ["OpView"],
            ["GET", "LIST"],
            ["Op", "Admin", "SuperAdmin"],
        ),
        (
            "PoolWrite",
            ["Pool"],
            ["POST", "PUT", "DELETE"],
            ["Op", "Admin", "SuperAdmin"],
        ),
        (
            "DagWrite",
            ["Dag"],
            ["POST", "PUT", "DELETE"],
            ["User", "Op", "Admin", "SuperAdmin"],
        ),
        (
            "ConfigurationWrite",
            ["Configuration"],
            ["POST", "PUT", "DELETE"],
            ["Admin", "SuperAdmin"],
        ),
        *(
            (name, menu_items, ["MENU"], roles)
            for name, menu_items, roles in EXPECTED_DEFAULT_MENU_PERMISSIONS
        ),
    ],
)
def test_get_default_permission_configs(permission_name, resources, scopes, roles):
    matches = [
        permission
        for permission in _get_default_permission_configs()
        if permission["name"] == permission_name
    ]

    assert matches == [
        {
            "name": permission_name,
            "type": "scope-based",
            "resources": resources,
            "scope_names": scopes,
            "role_names": roles,
        }
    ]


@pytest.mark.parametrize(
    ("teams", "missing_resource", "missing_scope"),
    [
        ([], "Pool", None),
        ([], None, "POST"),
        ([], "Pool", "POST"),
        (["team-a"], "Pool:team-a", None),
        (["team-a"], None, "POST"),
        (["team-a"], "Pool:team-a", "POST"),
    ],
)
def test_default_permissions_reject_missing_resources_or_scopes(teams, missing_resource, missing_scope):
    client = Mock(
        spec=[
            "get_client_authz_resources",
            "get_client_authz_scopes",
        ]
    )
    resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]

    resource_names.extend(f"{name}:{team}" for team in teams for name in TEAM_SCOPED_RESOURCE_NAMES)
    resource_names.extend(f"AdminView:{team}" for team in teams)
    client.get_client_authz_resources.return_value = [
        {"_id": f"resource-{name}", "name": name} for name in resource_names if name != missing_resource
    ]
    client.get_client_authz_scopes.return_value = [
        {"id": name.lower(), "name": name}
        for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        if name != missing_scope
    ]

    with pytest.raises(ValueError, match="Cannot create permissions:") as exc_info:
        _validate_permission_prerequisites(client, "test-id", teams=teams)

    expected_resources = [missing_resource] if missing_resource else []
    expected_scopes = [missing_scope] if missing_scope else []
    expected_hint = (
        "Run create-scopes and create-resources --teams team-a first."
        if teams
        else "Run create-scopes and create-resources first."
    )

    assert str(exc_info.value) == (
        "Cannot create permissions: "
        f"missing resources={expected_resources}, "
        f"missing scopes={expected_scopes}. " + expected_hint
    )


def test_default_permission_preview_without_existing_resources(capsys):
    client = Mock(spec=["get_client_authz_permissions"])
    client.get_client_authz_permissions.return_value = []

    _create_permissions(
        client,
        "test-id",
        teams=[],
        _dry_run=True,
    )

    output = capsys.readouterr().out

    assert "PoolRead (type: scope-based, scopes: GET, LIST, resources: Pool)" in output
    assert "PoolWrite (type: scope-based, scopes: POST, PUT, DELETE, resources: Pool)" in output
    assert client.mock_calls == [
        call.get_client_authz_permissions("test-id"),
    ]


@pytest.mark.parametrize(("teams", "expected"), [([], {"OpView"}), (["team-a"], set())])
def test_op_view_resources_to_create(teams, expected):
    standard_names, _ = _get_resource_names_to_create(teams)

    assert {name for name in standard_names if name.startswith("OpView")} == expected


def test_default_permissions_exclude_generic_menu_resource():
    permissions = _get_default_permission_configs()

    assert all(KeycloakResource.MENU.value not in permission["resources"] for permission in permissions)


def test_standard_resource_scope_names_exclude_menu():
    assert _get_standard_resource_scope_names() == ["GET", "POST", "PUT", "DELETE", "LIST"]


def test_team_permission_configs_only_grant_menu_scope_to_menu_resources():
    configs = {config["name"]: config for config in _get_permission_configs(["team-a"])}

    assert {name for name, config in configs.items() if "MENU" in config.get("scope_names", [])} == {
        "MenuAccess"
    }
    assert configs["MenuAccess"]["resources"] == [item.value for item in MenuItem]
    assert "MENU" not in configs["Admin-team-a"]["scope_names"]
    assert "MENU" not in configs["Admin"]["scope_names"]


@pytest.mark.parametrize(
    ("strategy", "dry_run", "should_update"),
    [
        ("UNANIMOUS", False, True),
        ("UNANIMOUS", True, False),
        ("AFFIRMATIVE", False, False),
        ("AFFIRMATIVE", True, False),
    ],
)
@patch(
    "airflow.providers.keycloak.auth_manager.cli.commands.raise_error_from_response",
    autospec=True,
)
def test_ensure_resource_server_decision_strategy(
    mock_check_response, strategy, dry_run, should_update, capsys
):
    client = Mock(spec=["connection"])
    client.connection = Mock(spec=["realm_name", "raw_get", "raw_put"])
    client.connection.realm_name = "test-realm"

    settings = {
        "decisionStrategy": strategy,
        "policyEnforcementMode": "ENFORCING",
        "allowRemoteResourceManagement": False,
    }
    mock_check_response.return_value = settings

    _ensure_resource_server_decision_strategy(
        client,
        "test-id",
        _dry_run=dry_run,
    )

    url = "admin/realms/test-realm/clients/test-id/authz/resource-server"
    client.connection.raw_get.assert_called_once_with(url)

    if should_update:
        client.connection.raw_put.assert_called_once()
        args, kwargs = client.connection.raw_put.call_args
        assert args == (url,)
        assert json.loads(kwargs["data"]) == {
            **settings,
            "decisionStrategy": "AFFIRMATIVE",
        }
        assert mock_check_response.call_count == 2
    else:
        client.connection.raw_put.assert_not_called()
        assert mock_check_response.call_count == 1

    assert settings["decisionStrategy"] == strategy

    output = capsys.readouterr().out
    if strategy != "AFFIRMATIVE":
        action = "Would set" if dry_run else "Set"
        assert output == (
            f"{action} resource-server decision strategy to AFFIRMATIVE. "
            "This client-wide setting affects all permissions, including custom permissions. "
            "A permitting permission can override another permission's denial; "
            "review existing custom authorization rules.\n"
        )
    else:
        assert output == ""


@pytest.mark.parametrize("include_global_admin", [True, False])
def test_team_permission_preview_without_existing_objects(include_global_admin, capsys):
    client = Mock(spec=["get_client_authz_permissions"])
    client.get_client_authz_permissions.return_value = []

    _create_permissions(
        client,
        "test-id",
        teams=["team-a"],
        include_global_admin=include_global_admin,
        _dry_run=True,
    )

    output = capsys.readouterr().out

    assert "ReadOnly-team-a (type: scope-based, scopes: GET, LIST," in output
    assert "User-team-a (type: resource-based, resources: Dag:team-a)" in output
    assert ("  - Admin (type: scope-based," in output) is include_global_admin
    assert client.mock_calls == [
        call.get_client_authz_permissions("test-id"),
    ]


@pytest.mark.parametrize("teams", [[], ["team-a"]])
def test_resource_preview_uses_planned_scopes_without_keycloak_objects(teams, capsys):
    client = Mock(spec=[])
    planned_scopes = [{"name": name} for name in ["GET", "POST", "PUT", "DELETE", "MENU", "LIST"]]

    _preview_resources(
        client,
        "test-id",
        teams=teams,
        planned_scopes=planned_scopes,
    )

    output = capsys.readouterr().out

    assert "Pool (scopes: GET, POST, PUT, DELETE, LIST)" in output
    assert "Pools (scopes: MENU)" in output
    if teams:
        assert "Pool:team-a (scopes: GET, POST, PUT, DELETE, LIST)" in output
    assert client.mock_calls == []


@pytest.mark.parametrize("all_exist", [False, True])
def test_permission_preview_separates_existing_permissions(all_exist, capsys):
    client = Mock(spec=["get_client_authz_permissions"])

    if all_exist:
        existing_names = {permission["name"] for permission in _get_default_permission_configs()}
    else:
        existing_names = {"PoolRead"}

    client.get_client_authz_permissions.return_value = [{"name": name} for name in sorted(existing_names)]

    _create_permissions(
        client,
        "test-id",
        teams=[],
        _dry_run=True,
    )

    output = capsys.readouterr().out
    creation_output, existing_output = output.split(
        "Existing permissions (creation skipped):",
        1,
    )

    assert "PoolRead (type:" not in creation_output
    assert "\n  - PoolRead\n" in existing_output

    if all_exist:
        assert "  None." in creation_output
        assert "PoolWrite (type:" not in creation_output
    else:
        assert "PoolWrite (type:" in creation_output

    assert client.mock_calls == [
        call.get_client_authz_permissions("test-id"),
    ]


@pytest.mark.parametrize(
    ("changes", "config_changes", "expected_output"),
    [
        ({}, {}, ""),
        ({}, {"applyPolicies": '["Allow-Viewer", "CustomPolicy"]'}, ""),
        ({}, {"scopes": '["LIST", "GET"]'}, ""),
        ({}, {"applyPolicies": "[]"}, "Would attach policy 'Allow-Viewer' to permission 'PoolRead'.\n"),
        (
            {"decisionStrategy": "UNANIMOUS"},
            {},
            "Would configure permission 'PoolRead': decisionStrategy=AFFIRMATIVE.\n",
        ),
        ({"logic": "NEGATIVE"}, {}, "Would configure permission 'PoolRead': logic=POSITIVE.\n"),
        ({"type": "resource"}, {}, "Would configure permission 'PoolRead': type=scope.\n"),
        ({}, {"scopes": '["GET"]'}, "Would configure permission 'PoolRead': scopes=['GET', 'LIST'].\n"),
        ({}, {"resources": "[]"}, "Would configure permission 'PoolRead': resources=['Pool'].\n"),
        (
            {},
            {"resources": '["Pool", "Dag"]'},
            "Would configure permission 'PoolRead': resources=['Pool'].\n",
        ),
        (
            {"decisionStrategy": "UNANIMOUS"},
            {"applyPolicies": "[]"},
            "Would configure permission 'PoolRead': decisionStrategy=AFFIRMATIVE.\n"
            "Would attach policy 'Allow-Viewer' to permission 'PoolRead'.\n",
        ),
    ],
)
def test_permission_update_preview_reports_only_changes(changes, config_changes, expected_output, capsys):
    permission = {
        "name": "PoolRead",
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": "AFFIRMATIVE",
        "config": {
            "applyPolicies": '["Allow-Viewer"]',
            "scopes": '["GET", "LIST"]',
            "resources": '["Pool"]',
            **config_changes,
        },
        **changes,
    }

    _preview_permission_update(
        {"policies": [permission]},
        permission_name="PoolRead",
        permission_type="scope",
        policy_names=["Allow-Viewer"],
        scope_names=["GET", "LIST"],
        resource_names=["Pool"],
        decision_strategy="AFFIRMATIVE",
    )

    assert capsys.readouterr().out == expected_output


def test_permission_update_preview_records_planned_state(capsys):
    settings = {"policies": []}

    for policy_name in ["Allow-Viewer", "Allow-User", "Allow-Viewer"]:
        _preview_permission_update(
            settings,
            permission_name="PoolRead",
            permission_type="scope",
            policy_names=[policy_name],
            scope_names=["LIST", "GET"],
            resource_names=["Pool"],
            decision_strategy="AFFIRMATIVE",
        )

    assert capsys.readouterr().out == (
        "Would configure permission 'PoolRead': type=scope, logic=POSITIVE, "
        "decisionStrategy=AFFIRMATIVE, scopes=['GET', 'LIST'], resources=['Pool'].\n"
        "Would attach policy 'Allow-Viewer' to permission 'PoolRead'.\n"
        "Would attach policy 'Allow-User' to permission 'PoolRead'.\n"
    )


def test_team_attachment_dry_run_reports_each_permission_once(capsys):
    client = Mock(spec=[])
    settings = {"policies": []}

    _attach_team_permissions(client, "test-id", "team-a", _dry_run=True, authz_settings=settings)

    configure_lines = [
        line for line in capsys.readouterr().out.splitlines() if line.startswith("Would configure permission")
    ]
    configured_permissions = [line.split("'")[1] for line in configure_lines]
    assert sorted(configured_permissions) == sorted(set(configured_permissions))
    assert {"ReadOnly-team-a", "GlobalList"} <= set(configured_permissions)
    assert client.mock_calls == []


@pytest.mark.parametrize("permission_type", ["scope", "resource"])
@pytest.mark.parametrize("exists", [False, True])
@pytest.mark.parametrize("provided_snapshot", [False, True])
def test_attachment_dry_run_uses_export_without_writes(permission_type, exists, provided_snapshot, capsys):
    client = Mock(spec=["get_client_authz_settings"])
    scope_names = ["GET", "LIST"] if permission_type == "scope" else []
    permission = {
        "name": "TestPermission",
        "type": permission_type,
        "logic": "POSITIVE",
        "decisionStrategy": "AFFIRMATIVE",
        "config": {
            "applyPolicies": '["Allow-Viewer"]',
            "resources": '["Pool"]',
            "scopes": json.dumps(scope_names),
        },
    }
    settings = {"policies": [permission] if exists else []}
    client.get_client_authz_settings.return_value = settings
    kwargs = {
        "permission_name": "TestPermission",
        "policy_name": "Allow-Viewer",
        "resource_names": ["Pool"],
        "decision_strategy": "AFFIRMATIVE",
        "_dry_run": True,
    }
    if provided_snapshot:
        kwargs["authz_settings"] = settings

    if permission_type == "scope":
        _attach_policy_to_scope_permission(client, "test-id", scope_names=scope_names, **kwargs)
    else:
        _attach_policy_to_resource_permission(client, "test-id", **kwargs)

    output = capsys.readouterr().out
    if exists:
        assert output == ""
    else:
        assert f"type={permission_type}" in output
        assert "Would attach policy 'Allow-Viewer' to permission 'TestPermission'." in output
    assert client.mock_calls == (
        [] if provided_snapshot else [call.get_client_authz_settings(client_id="test-id")]
    )


@pytest.mark.parametrize(
    "attach_permissions",
    [_attach_team_permissions, _attach_team_menu_permissions, _attach_superadmin_permissions],
)
def test_team_attachment_dry_run_shares_snapshot(attach_permissions):
    client = Mock(spec=[])
    settings = {"policies": []}

    attach_permissions(client, "test-id", "team-a", _dry_run=True, authz_settings=settings)

    assert client.mock_calls == []


@pytest.mark.parametrize(("admin_exists", "policy_attached"), [(True, True), (True, False), (False, False)])
def test_superadmin_dry_run_previews_only_admin_policy_attachment(admin_exists, policy_attached, capsys):
    client = Mock(spec=[])
    settings = {
        "policies": [
            {
                "name": "Admin",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "config": {
                    "resources": json.dumps(["Dag:team-a", "Dag:team-b"]),
                    "scopes": json.dumps(["GET", "LIST", "POST", "PUT", "DELETE"]),
                    "applyPolicies": json.dumps(["Allow-SuperAdmin"] if policy_attached else []),
                },
            }
        ]
        if admin_exists
        else []
    }

    _attach_superadmin_permissions(client, "test-id", "team-a", _dry_run=True, authz_settings=settings)

    admin_messages = [line for line in capsys.readouterr().out.splitlines() if "'Admin'" in line]
    assert admin_messages == (
        [] if policy_attached else ["Would attach policy 'Allow-SuperAdmin' to permission 'Admin'."]
    )
    assert client.mock_calls == []


@pytest.mark.parametrize(
    ("missing_policy", "legacy", "expected"),
    [
        (None, None, ""),
        ("Allow-Viewer", None, "Would attach policy 'Allow-Viewer' to permission 'PoolRead'.\n"),
        (None, ("scope", ["custom-policy"]), f"{LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING}\n"),
        (
            None,
            ("scope", ["Allow-Viewer", "custom-policy", "Allow-Op"]),
            "Would detach policy 'Allow-Viewer' from permission 'ReadOnly'.\n"
            "Would detach policy 'Allow-Op' from permission 'ReadOnly'.\n"
            f"{LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING}\n",
        ),
        (None, ("scope", ["Allow-Op", "Allow-Viewer"]), "Would delete permission 'ReadOnly'.\n"),
        (None, ("resource", ["Allow-Viewer"]), f"{LEGACY_READ_ONLY_UNCHANGED_WARNING}\n"),
        (None, ("scope", ["Allow-Viewer"], ["Custom"]), f"{LEGACY_READ_ONLY_UNCHANGED_WARNING}\n"),
    ],
)
def test_default_attachment_preview_reads_one_snapshot(missing_policy, legacy, expected, capsys):
    client = Mock(spec=["get_client_authz_settings"])
    permissions = []
    for config in _get_default_permission_configs():
        policies = [f"Allow-{role}" for role in config["role_names"]]
        if config["name"] == "PoolRead" and missing_policy:
            policies.remove(missing_policy)
        permissions.append(
            {
                "name": config["name"],
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "AFFIRMATIVE",
                "config": {
                    "applyPolicies": json.dumps(policies),
                    "scopes": json.dumps(config["scope_names"]),
                    "resources": json.dumps(config["resources"]),
                },
            }
        )
    if legacy is not None:
        legacy_type, legacy_policies, *legacy_resources = legacy
        permissions.append(
            {
                "name": "ReadOnly",
                "type": legacy_type,
                "config": {
                    "applyPolicies": json.dumps(legacy_policies),
                    "resources": json.dumps(legacy_resources[0] if legacy_resources else []),
                },
            }
        )
    client.get_client_authz_settings.return_value = {"policies": permissions}

    _attach_default_role_permissions(client, "test-id", _dry_run=True)

    assert capsys.readouterr().out == expected
    assert client.mock_calls == [call.get_client_authz_settings(client_id="test-id")]


@pytest.mark.parametrize(
    ("missing_kind", "message"),
    [
        ("permission", "Permission 'PoolRead' not found"),
        ("policy", "Policy 'Allow-Viewer' not found"),
    ],
)
@patch("airflow.providers.keycloak.auth_manager.cli.commands._get_policy_id", autospec=True)
def test_default_attachment_rejects_missing_objects_before_updates(mock_get_policy_id, missing_kind, message):
    client = Mock(spec=["get_client_authz_permissions"])
    client.get_client_authz_permissions.return_value = [
        {"id": config["name"], "name": config["name"]}
        for config in _get_default_permission_configs()
        if not (missing_kind == "permission" and config["name"] == "PoolRead")
    ]
    mock_get_policy_id.return_value = None

    with pytest.raises(ValueError, match=message):
        _attach_default_role_permissions(client, "test-id")

    assert client.mock_calls == [call.get_client_authz_permissions("test-id")]
    if missing_kind == "permission":
        mock_get_policy_id.assert_not_called()
    else:
        mock_get_policy_id.assert_called_once_with(client, "test-id", "Allow-Viewer")


@pytest.mark.parametrize(
    ("legacy_type", "legacy_resources", "legacy_policy_ids", "expected_policy_ids", "expected_output"),
    [
        (
            "scope",
            [],
            ["policy-Allow-Viewer", "custom-policy", "policy-Allow-Op", "policy-Allow-Admin"],
            ["custom-policy"],
            "Detached policy 'Allow-Viewer' from permission 'ReadOnly'.\n"
            "Detached policy 'Allow-Op' from permission 'ReadOnly'.\n"
            "Detached policy 'Allow-Admin' from permission 'ReadOnly'.\n"
            f"{LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING}\n",
        ),
        ("scope", [], ["policy-Allow-Op", "policy-Allow-Viewer"], None, "Deleted permission 'ReadOnly'.\n"),
        ("scope", [], [], None, "Deleted permission 'ReadOnly'.\n"),
        ("scope", [], ["custom-policy"], None, f"{LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING}\n"),
        (
            "scope",
            [{"_id": "resource-Custom", "name": "Custom"}],
            ["policy-Allow-Viewer"],
            None,
            f"{LEGACY_READ_ONLY_UNCHANGED_WARNING}\n",
        ),
        ("resource", [], ["policy-Allow-Viewer"], None, f"{LEGACY_READ_ONLY_UNCHANGED_WARNING}\n"),
    ],
)
@patch("airflow.providers.keycloak.auth_manager.cli.commands._get_permission_policy_ids", autospec=True)
@patch("airflow.providers.keycloak.auth_manager.cli.commands._get_policy_id", autospec=True)
def test_default_attachment_cleans_up_legacy_read_only(
    mock_get_policy_id,
    mock_get_permission_policy_ids,
    legacy_type,
    legacy_resources,
    legacy_policy_ids,
    expected_policy_ids,
    expected_output,
    capsys,
):
    client = Mock(
        spec=[
            "connection",
            "get_client_authz_permissions",
            "get_client_authz_scopes",
            "get_client_authz_resources",
            "update_client_authz_scope_permission",
        ]
    )
    client.connection.realm_name = "realm"
    legacy_url = "admin/realms/realm/clients/test-id/authz/resource-server/policy/permission-ReadOnly"

    def get_response(url):
        response = Mock(spec=requests.Response, status_code=200)
        response.json.return_value = (
            [{"id": "scope-GET", "name": "GET"}, {"id": "scope-MENU", "name": "MENU"}]
            if url == f"{legacy_url}/scopes"
            else legacy_resources
        )
        return response

    client.connection.raw_get.side_effect = get_response
    client.connection.raw_delete.return_value = Mock(spec=requests.Response, status_code=204)
    legacy_permission = {
        "id": "permission-ReadOnly",
        "name": "ReadOnly",
        "type": legacy_type,
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "description": "Legacy read access",
        "config": {"scopes": '["GET","MENU"]'},
    }
    client.get_client_authz_permissions.return_value = [
        *(
            {"id": f"permission-{config['name']}", "name": config["name"]}
            for config in _get_default_permission_configs()
        ),
        legacy_permission,
    ]
    client.get_client_authz_scopes.return_value = []
    client.get_client_authz_resources.return_value = []
    mock_get_policy_id.side_effect = lambda client, client_uuid, name: f"policy-{name}"
    mock_get_permission_policy_ids.side_effect = lambda client, client_uuid, permission_id: (
        legacy_policy_ids if permission_id == "permission-ReadOnly" else []
    )

    _attach_default_role_permissions(client, "test-id")

    output = capsys.readouterr().out
    assert output == expected_output
    if output.startswith("Deleted"):
        client.connection.raw_delete.assert_called_once_with(legacy_url)
    else:
        client.connection.raw_delete.assert_not_called()
    legacy_updates = [
        update
        for update in client.update_client_authz_scope_permission.call_args_list
        if update.kwargs["scope_id"] == "permission-ReadOnly"
    ]
    if expected_policy_ids is None:
        assert legacy_updates == []
    else:
        assert legacy_updates == [
            call(
                client_id="test-id",
                scope_id="permission-ReadOnly",
                payload={
                    "id": "permission-ReadOnly",
                    "name": "ReadOnly",
                    "description": "Legacy read access",
                    "type": "scope",
                    "logic": "POSITIVE",
                    "decisionStrategy": "UNANIMOUS",
                    "scopes": ["scope-GET", "scope-MENU"],
                    "resources": [],
                    "policies": expected_policy_ids,
                },
            )
        ]


@pytest.mark.db_test
class TestCommands:
    @pytest.fixture(autouse=True)
    def setup_parser(self):
        if AIRFLOW_V_3_2_PLUS:
            importlib.reload(cli_parser)
            self.arg_parser = cli_parser.get_parser()
        else:
            with conf_vars(
                {
                    (
                        "core",
                        "auth_manager",
                    ): "airflow.providers.keycloak.auth_manager.keycloak_auth_manager.KeycloakAuthManager",
                }
            ):
                importlib.reload(cli_parser)
                self.arg_parser = cli_parser.get_parser()

    @patch.multiple(
        "airflow.providers.keycloak.auth_manager.cli.commands",
        autospec=True,
        _get_client=DEFAULT,
        _create_resources=DEFAULT,
        _create_group_membership_mapper=DEFAULT,
        _create_permissions=DEFAULT,
        _ensure_group=DEFAULT,
        _ensure_team_policies=DEFAULT,
        _attach_team_permissions=DEFAULT,
        _attach_team_menu_permissions=DEFAULT,
        _attach_superadmin_permissions=DEFAULT,
        _update_read_only_permission_resources=DEFAULT,
        _update_admin_permission_resources=DEFAULT,
        _ensure_resource_server_decision_strategy=DEFAULT,
    )
    def test_create_team_dry_run_shares_authorization_snapshot(self, **mocked):
        client = Mock(spec=["get_clients", "get_client_authz_scopes", "get_client_authz_settings"])
        client.get_clients.return_value = [{"id": "test-id", "clientId": "test_client_id"}]
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        settings = {"policies": []}
        client.get_client_authz_settings.return_value = settings
        mocked["_get_client"].return_value = client
        params = [
            "keycloak-auth-manager",
            "create-team",
            "team-a",
            "--username",
            "test",
            "--password",
            "test",
            "--dry-run",
        ]

        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_team_command(self.arg_parser.parse_args(params))

        client.get_client_authz_settings.assert_called_once_with(client_id="test-id")
        for name in [
            "_attach_team_permissions",
            "_attach_team_menu_permissions",
            "_attach_superadmin_permissions",
        ]:
            mocked[name].assert_called_once_with(
                client, "test-id", "team-a", _dry_run=True, authz_settings=settings
            )

    @pytest.mark.parametrize("missing_scope", ["POST", "MENU"])
    @pytest.mark.parametrize("dry_run", [False, True])
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._get_client",
        autospec=True,
    )
    def test_create_team_rejects_missing_scopes_before_writes(self, mock_get_client, missing_scope, dry_run):
        client = Mock(
            spec=[
                "get_clients",
                "get_client_authz_scopes",
            ]
        )
        mock_get_client.return_value = client
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name}
            for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
            if name != missing_scope
        ]

        params = [
            "keycloak-auth-manager",
            "create-team",
            "team-a",
            "--username",
            "test",
            "--password",
            "test",
        ]
        if dry_run:
            params.append("--dry-run")

        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            with pytest.raises(
                ValueError,
                match=re.escape(
                    f"Cannot create permissions: missing scopes=['{missing_scope}']. Run create-scopes first."
                ),
            ):
                create_team_command(self.arg_parser.parse_args(params))

        assert client.mock_calls == [
            call.get_clients(),
            call.get_client_authz_scopes("test-id"),
        ]

    @pytest.mark.parametrize("teams", [[], ["team-a"]])
    @pytest.mark.parametrize("missing_kind", ["resource", "scope"])
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._create_scopes",
        autospec=True,
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._create_resources",
        autospec=True,
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._get_client",
        autospec=True,
    )
    def test_create_all_stops_when_created_prerequisites_are_incomplete(
        self, mock_get_client, mock_create_resources, mock_create_scopes, teams, missing_kind
    ):
        client = Mock(
            spec=[
                "get_clients",
                "get_client_authz_scopes",
                "get_client_authz_resources",
            ]
        )
        mock_get_client.return_value = client
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name}
            for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
            if not (missing_kind == "scope" and name == "POST")
        ]

        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        resource_names.extend(f"{name}:{team}" for team in teams for name in TEAM_SCOPED_RESOURCE_NAMES)
        missing_resource = "Pool:team-a" if teams else "Pool"
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name}
            for name in resource_names
            if not (missing_kind == "resource" and name == missing_resource)
        ]

        params = [
            "keycloak-auth-manager",
            "create-all",
            "--username",
            "test",
            "--password",
            "test",
        ]
        if teams:
            params.extend(["--teams", ",".join(teams)])

        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            with pytest.raises(ValueError, match="Cannot create permissions:"):
                create_all_command(self.arg_parser.parse_args(params))

        mock_create_scopes.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_create_resources.assert_called_once_with(client, "test-id", teams=teams, _dry_run=False)
        assert client.mock_calls == [
            call.get_clients(),
            call.get_client_authz_scopes("test-id"),
            call.get_client_authz_resources("test-id"),
        ]

    @pytest.mark.parametrize("teams", [[], ["team-a"]])
    @pytest.mark.parametrize("dry_run", [False, True])
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._get_client",
        autospec=True,
    )
    def test_create_permissions_rejects_missing_prerequisites_before_writes(
        self, mock_get_client, teams, dry_run
    ):
        client = Mock(
            spec=[
                "get_clients",
                "get_client_authz_scopes",
                "get_client_authz_resources",
            ]
        )
        mock_get_client.return_value = client
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]

        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        resource_names.extend(f"{name}:{team}" for team in teams for name in TEAM_SCOPED_RESOURCE_NAMES)
        missing_resource = "Pool:team-a" if teams else "Pool"
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name} for name in resource_names if name != missing_resource
        ]

        params = [
            "keycloak-auth-manager",
            "create-permissions",
            "--username",
            "test",
            "--password",
            "test",
        ]
        if teams:
            params.extend(["--teams", ",".join(teams)])
        if dry_run:
            params.append("--dry-run")

        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            with pytest.raises(ValueError, match="Cannot create permissions:"):
                create_permissions_command(self.arg_parser.parse_args(params))

        assert client.mock_calls == [
            call.get_clients(),
            call.get_client_authz_scopes("test-id"),
            call.get_client_authz_resources("test-id"),
        ]

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_scopes(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]

        params = [
            "keycloak-auth-manager",
            "create-scopes",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_scopes_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        scopes = [{"name": method} for method in _get_resource_methods()]
        calls = [call(client_id="test-id", payload=scope) for scope in scopes]
        client.create_client_authz_scopes.assert_has_calls(calls)

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_scopes_with_client_not_found(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin, realm_name="test-realm")
        mock_get_client.return_value = client

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
        ]

        params = [
            "keycloak-auth-manager",
            "create-scopes",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            with pytest.raises(ValueError, match="Client with ID='test_client_id' not found in realm"):
                create_scopes_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.create_client_authz_scopes.assert_not_called()

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_resources(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        scopes = [{"id": "1", "name": "GET"}, {"id": "2", "name": "MENU"}]

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes

        params = [
            "keycloak-auth-manager",
            "create-resources",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_resources_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.get_client_authz_scopes.assert_called_once_with("test-id")
        calls = []
        for resource in KeycloakResource:
            calls.append(
                call(
                    client_id="test-id",
                    payload={
                        "name": resource.value,
                        "scopes": [{"id": "1", "name": "GET"}],
                    },
                    skip_exists=True,
                )
            )
        client.create_client_authz_resource.assert_has_calls(calls)

        calls = []
        for item in MenuItem:
            calls.append(
                call(
                    client_id="test-id",
                    payload={
                        "name": item.value,
                        "scopes": [{"id": "2", "name": "MENU"}],
                    },
                    skip_exists=True,
                )
            )
        client.create_client_authz_resource.assert_has_calls(calls)

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_resources_with_teams(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        scopes = [{"id": "1", "name": "GET"}, {"id": "2", "name": "MENU"}]

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes

        params = [
            "keycloak-auth-manager",
            "create-resources",
            "--username",
            "test",
            "--password",
            "test",
            "--teams",
            "team-a",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_resources_command(self.arg_parser.parse_args(params))

        expected_team_resources = {f"{name}:team-a" for name in TEAM_SCOPED_RESOURCE_NAMES} | {
            "AdminView:team-a"
        }
        created_resource_names = {
            call.kwargs["payload"]["name"]
            for call in client.create_client_authz_resource.mock_calls
            if "payload" in call.kwargs
        }
        assert expected_team_resources.issubset(created_resource_names)
        assert "OpView:team-a" not in created_resource_names

    @pytest.mark.parametrize(
        ("dry_run", "expected_created_roles"),
        [
            pytest.param(False, ["User", "Op", SUPER_ADMIN_ROLE_NAME], id="create"),
            pytest.param(True, [], id="dry-run"),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_roles(self, mock_get_client, dry_run, expected_created_roles):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_realm_roles.return_value = [{"name": "Admin"}, {"name": "offline_access"}]
        client.get_client_roles.return_value = [{"name": "Viewer"}]

        params = [
            "keycloak-auth-manager",
            "create-roles",
            "--username",
            "test",
            "--password",
            "test",
        ]
        if dry_run:
            params.append("--dry-run")
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_roles_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.get_realm_roles.assert_called_once_with()
        client.get_client_roles.assert_called_once_with("test-id")
        assert client.create_client_role.call_args_list == [
            call(client_role_id="test-id", payload={"name": role_name}, skip_exists=True)
            for role_name in expected_created_roles
        ]

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_default_role_permissions", autospec=True
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_default_role_policies", autospec=True
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_permissions(
        self,
        mock_ensure_strategy,
        mock_get_client,
        mock_ensure_default_role_policies,
        mock_attach_default_role_permissions,
    ):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_realm_roles.return_value = EXISTING_ROLES
        client.get_client_roles.return_value = []
        scopes = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        resources = [
            {"_id": f"resource-{resource.value}", "name": resource.value} for resource in KeycloakResource
        ]
        resources.extend({"_id": f"menu-{item.value}", "name": item.value} for item in MenuItem)

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes
        client.get_client_authz_resources.return_value = resources
        client.connection = Mock(spec=ConnectionManager)
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.connection.realm_name = "test-realm"
        client.get_realm_role.return_value = {"id": "role-id"}

        params = [
            "keycloak-auth-manager",
            "create-permissions",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_permissions_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.get_client_authz_scopes.assert_has_calls([call("test-id"), call("test-id")])
        assert client.get_client_authz_scopes.call_count == 2
        client.get_client_authz_resources.assert_has_calls([call("test-id"), call("test-id")])
        assert client.get_client_authz_resources.call_count == 2

        # Verify scope-based permissions are created with correct payloads
        expected_calls = []

        view_resources = {KeycloakResource.ADMIN_VIEW, KeycloakResource.OP_VIEW, KeycloakResource.VIEW}
        for resource in KeycloakResource:
            if resource == KeycloakResource.MENU:
                continue
            for suffix, scope_ids in [
                ("Read", ["get", "list"]),
                *([] if resource in view_resources else [("Write", ["post", "put", "delete"])]),
            ]:
                expected_calls.append(
                    call(
                        client_id="test-id",
                        payload={
                            "name": f"{resource.value}{suffix}",
                            "type": "scope",
                            "logic": "POSITIVE",
                            "decisionStrategy": "UNANIMOUS",
                            "scopes": scope_ids,
                            "resources": [f"resource-{resource.value}"],
                        },
                    )
                )

        expected_calls.extend(
            call(
                client_id="test-id",
                payload={
                    "name": name,
                    "type": "scope",
                    "logic": "POSITIVE",
                    "decisionStrategy": "UNANIMOUS",
                    "scopes": ["menu"],
                    "resources": [f"menu-{item}" for item in menu_items],
                },
            )
            for name, menu_items, _ in EXPECTED_DEFAULT_MENU_PERMISSIONS
        )

        client.create_client_authz_scope_permission.assert_has_calls(expected_calls, any_order=True)
        assert client.create_client_authz_scope_permission.call_count == len(expected_calls)
        client.create_client_authz_resource_based_permission.assert_not_called()
        mock_ensure_default_role_policies.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_attach_default_role_permissions.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=False)

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_permissions_with_teams(self, mock_ensure_strategy, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_realm_roles.return_value = EXISTING_ROLES
        client.get_client_roles.return_value = []
        scopes = [
            {"id": "1", "name": "GET"},
            {"id": "2", "name": "MENU"},
            {"id": "3", "name": "LIST"},
            {"id": "4", "name": "POST"},
            {"id": "5", "name": "PUT"},
            {"id": "6", "name": "DELETE"},
        ]
        resources = [
            {"_id": "r1", "name": "Dag:team-a"},
            {"_id": "r2", "name": "Connection:team-a"},
            {"_id": "r3", "name": "Pool:team-a"},
            {"_id": "r4", "name": "Variable:team-a"},
            {"_id": "r5", "name": "View"},
            {"_id": "r6", "name": "Dag"},
            {"_id": "r7", "name": "Connection"},
            {"_id": "r8", "name": "Pool"},
            {"_id": "r9", "name": "Variable"},
            {"_id": "r10", "name": "Asset"},
            {"_id": "r11", "name": "AssetAlias"},
            {"_id": "r12", "name": "Configuration"},
            {"_id": "r13", "name": "AdminView"},
            {"_id": "r14", "name": "Team"},
            {"_id": "r15", "name": "Team:team-a"},
            {"_id": "r16", "name": "AdminView:team-a"},
        ]
        resources.extend({"_id": f"menu-{item.value}", "name": item.value} for item in MenuItem)

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes
        client.get_client_authz_resources.return_value = resources
        client.connection = Mock(spec=ConnectionManager)
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.connection.realm_name = "test-realm"
        client.get_realm_role.return_value = {"id": "role-id"}

        params = [
            "keycloak-auth-manager",
            "create-permissions",
            "--username",
            "test",
            "--password",
            "test",
            "--teams",
            "team-a",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_permissions_command(self.arg_parser.parse_args(params))

        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "Admin-team-a",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1", "3", "4", "5", "6"],
                "resources": ["r1", "r2", "r3", "r4", "r15"],
            },
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "Admin",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1", "3", "4", "5", "6"],
                "resources": ["r1", "r2", "r3", "r4", "r15"],
            },
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "GlobalList",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["3"],
                "resources": ["r6", "r7", "r8", "r9", "r10", "r11", "r12", "r14"],
            },
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "ViewAccess",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1"],
                "resources": ["r5"],
            },
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "AdminViewAccess",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1"],
                "resources": ["r13"],
            },
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "AdminViewAccess-team-a",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1"],
                "resources": ["r16"],
            },
        )
        assert all(
            c.kwargs["payload"]["name"] != "OpViewAccess-team-a"
            for c in client.create_client_authz_scope_permission.call_args_list
        )
        client.create_client_authz_scope_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "ReadOnly-team-a",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "scopes": ["1", "3"],
                "resources": ["r1", "r15"],
            },
        )
        client.create_client_authz_resource_based_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "User-team-a",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "resources": ["r1"],
            },
            skip_exists=True,
        )
        client.create_client_authz_resource_based_permission.assert_any_call(
            client_id="test-id",
            payload={
                "name": "Op-team-a",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "UNANIMOUS",
                "resources": ["r1", "r2", "r3", "r4"],  # Dag, Connection, Pool, Variable
            },
            skip_exists=True,
        )
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=False)

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_permission_policy_ids", autospec=True)
    def test_update_read_only_permission_resources_excludes_team_resources(
        self, mock_get_permission_policy_ids
    ):
        client = Mock(spec=KeycloakAdmin)
        client.get_client_authz_permissions.return_value = [{"id": "readonly-id", "name": "ReadOnly"}]
        client.get_client_authz_scopes.return_value = [
            {"id": "scope-get", "name": "GET"},
            {"id": "scope-list", "name": "LIST"},
            {"id": "scope-menu", "name": "MENU"},
            {"id": "scope-put", "name": "PUT"},
        ]
        client.get_client_authz_resources.return_value = [
            {"_id": "dag-global", "name": "Dag"},
            {"_id": "dag-team-a", "name": "Dag:team-a"},
            {"_id": "variable-global", "name": "Variable"},
            {"_id": "variable-team-a", "name": "Variable:team-a"},
            {"_id": "asset-global", "name": "Asset"},
        ]
        mock_get_permission_policy_ids.return_value = ["viewer-policy", "admin-policy"]

        _update_read_only_permission_resources(client, "test-id")

        client.update_client_authz_scope_permission.assert_called_once_with(
            client_id="test-id",
            scope_id="readonly-id",
            payload={
                "id": "readonly-id",
                "name": "ReadOnly",
                "type": "scope",
                "logic": "POSITIVE",
                "decisionStrategy": "AFFIRMATIVE",
                "scopes": ["scope-get", "scope-list"],
                "resources": ["dag-global", "variable-global", "asset-global"],
                "policies": ["viewer-policy", "admin-policy"],
            },
        )

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_policy_id", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_permission_policy_ids", autospec=True)
    def test_update_admin_permission_resources_removes_admin_role_policy(
        self, mock_get_permission_policy_ids, mock_get_policy_id
    ):
        client = Mock(spec=KeycloakAdmin)
        client.get_client_authz_permissions.return_value = [{"id": "admin-id", "name": "Admin"}]
        client.get_client_authz_scopes.return_value = [
            {"id": "scope-get", "name": "GET"},
            {"id": "scope-list", "name": "LIST"},
            {"id": "scope-menu", "name": "MENU"},
            {"id": "scope-put", "name": "PUT"},
        ]
        client.get_client_authz_resources.return_value = [
            {"_id": "dag-global", "name": "Dag"},
            {"_id": "dag-team-a", "name": "Dag:team-a"},
            {"_id": "dag-team-b", "name": "Dag:team-b"},
            {"_id": "asset-global", "name": "Asset"},
        ]
        mock_get_permission_policy_ids.return_value = ["admin-policy", "superadmin-policy"]
        mock_get_policy_id.return_value = "superadmin-policy"

        _update_admin_permission_resources(client, "test-id")

        client.update_client_authz_scope_permission.assert_called_once()
        payload = client.update_client_authz_scope_permission.call_args.kwargs["payload"]
        assert payload["policies"] == ["superadmin-policy"]
        assert payload["resources"] == ["dag-global", "dag-team-a", "dag-team-b", "asset-global"]
        assert payload["scopes"] == ["scope-get", "scope-list", "scope-put"]

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_policy_to_resource_permission",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_permission_policy_ids", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_policy_id", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_role_policy", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_permissions", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_permissions_attaches_default_role_policies(
        self,
        mock_ensure_strategy,
        mock_get_client,
        mock_create_permissions,
        mock_ensure_role_policy,
        mock_get_policy_id,
        mock_get_permission_policy_ids,
        mock_attach_resource_policy,
        capsys,
    ):
        client = Mock(
            spec=[
                "get_clients",
                "get_client_authz_permissions",
                "get_client_authz_scopes",
                "get_client_authz_resources",
                "update_client_authz_scope_permission",
                "get_realm_roles",
                "get_client_roles",
            ]
        )
        mock_get_client.return_value = client
        mock_get_policy_id.side_effect = lambda client, client_uuid, name: f"policy-{name}"
        mock_get_permission_policy_ids.return_value = [
            "custom-policy",
            "policy-Allow-Viewer",
            "custom-policy",
        ]
        client.get_client_authz_permissions.return_value = [
            {"id": f"permission-{config['name']}", "name": config["name"]}
            for config in _get_default_permission_configs()
        ]
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name} for name in resource_names
        ]
        client.get_realm_roles.return_value = EXISTING_ROLES
        client.get_client_roles.return_value = []
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]

        params = [
            "keycloak-auth-manager",
            "create-permissions",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars({("keycloak_auth_manager", "client_id"): "test_client_id"}):
            create_permissions_command(self.arg_parser.parse_args(params))

        for role_name in (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME):
            mock_ensure_role_policy.assert_any_call(client, "test-id", role_name, _dry_run=False)

        mock_create_permissions.assert_called_once_with(client, "test-id", teams=[], _dry_run=False)
        read_roles = ["Viewer", "User", "Op", "Admin", "SuperAdmin"]
        read_roles_by_resource = {
            "AdminView": ["Admin", "SuperAdmin"],
            "Configuration": ["Op", "Admin", "SuperAdmin"],
            "Connection": ["Op", "Admin", "SuperAdmin"],
            "OpView": ["Op", "Admin", "SuperAdmin"],
            "Variable": ["Op", "Admin", "SuperAdmin"],
        }

        # ``None`` for the views, which have no write permission.
        write_roles_by_resource = {
            "AdminView": None,
            "Asset": ["User", "Op", "Admin", "SuperAdmin"],
            "AssetAlias": ["Admin", "SuperAdmin"],
            "Backfill": ["Op", "Admin", "SuperAdmin"],
            "Configuration": ["Admin", "SuperAdmin"],
            "Connection": ["Op", "Admin", "SuperAdmin"],
            "Custom": ["Admin", "SuperAdmin"],
            "Dag": ["User", "Op", "Admin", "SuperAdmin"],
            "OpView": None,
            "Pool": ["Op", "Admin", "SuperAdmin"],
            "Team": ["Admin", "SuperAdmin"],
            "Variable": ["Op", "Admin", "SuperAdmin"],
            "View": None,
        }

        expected_calls = []

        for resource, write_roles in write_roles_by_resource.items():
            for suffix, scopes, roles in [
                ("Read", ["GET", "LIST"], read_roles_by_resource.get(resource, read_roles)),
                *([] if write_roles is None else [("Write", ["POST", "PUT", "DELETE"], write_roles)]),
            ]:
                expected_calls.append(
                    call(
                        client_id="test-id",
                        scope_id=f"permission-{resource}{suffix}",
                        payload={
                            "id": f"permission-{resource}{suffix}",
                            "name": f"{resource}{suffix}",
                            "type": "scope",
                            "logic": "POSITIVE",
                            "decisionStrategy": "AFFIRMATIVE",
                            "scopes": [scope.lower() for scope in scopes],
                            "resources": [f"resource-{resource}"],
                            "policies": list(
                                dict.fromkeys(
                                    [
                                        "custom-policy",
                                        "policy-Allow-Viewer",
                                        *[f"policy-Allow-{role}" for role in roles],
                                    ]
                                )
                            ),
                        },
                    )
                )

        expected_calls.extend(
            call(
                client_id="test-id",
                scope_id=f"permission-{name}",
                payload={
                    "id": f"permission-{name}",
                    "name": name,
                    "type": "scope",
                    "logic": "POSITIVE",
                    "decisionStrategy": "AFFIRMATIVE",
                    "scopes": ["menu"],
                    "resources": [f"resource-{item}" for item in menu_items],
                    "policies": list(
                        dict.fromkeys(
                            [
                                "custom-policy",
                                "policy-Allow-Viewer",
                                *[f"policy-Allow-{role}" for role in roles],
                            ]
                        )
                    ),
                },
            )
            for name, menu_items, roles in EXPECTED_DEFAULT_MENU_PERMISSIONS
        )
        client.update_client_authz_scope_permission.assert_has_calls(expected_calls, any_order=True)
        assert client.update_client_authz_scope_permission.call_count == 25
        client.get_client_authz_permissions.assert_called_once_with("test-id")
        assert client.get_client_authz_scopes.call_count == 2
        assert client.get_client_authz_resources.call_count == 2
        assert mock_get_permission_policy_ids.call_count == 25
        assert mock_get_policy_id.call_count == 5
        for role in read_roles:
            mock_get_policy_id.assert_any_call(client, "test-id", f"Allow-{role}")
        mock_attach_resource_policy.assert_not_called()
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=False)
        assert "Detached" not in capsys.readouterr().out

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._update_admin_permission_resources",
        autospec=True,
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._update_read_only_permission_resources",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_scope_permission", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_policy_to_resource_permission",
        autospec=True,
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_policy_to_scope_permission",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_aggregate_policy", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_group_policy", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_permissions", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_resources", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_group", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_team_command(
        self,
        mock_ensure_strategy,
        mock_get_client,
        mock_ensure_group,
        mock_create_resources,
        mock_create_permissions,
        mock_ensure_group_policy,
        mock_ensure_aggregate_policy,
        mock_attach_policy,
        mock_attach_resource_policy,
        mock_ensure_scope_permission,
        mock_update_read_only_permission_resources,
        mock_update_admin_permission_resources,
    ):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.connection = Mock(spec=ConnectionManager)
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.connection.raw_post.return_value = Mock(
            spec=requests.Response, status_code=201, text="{}", **{"json.return_value": {"message": ""}}
        )
        client.connection.realm_name = "test-realm"

        params = [
            "keycloak-auth-manager",
            "create-team",
            "team-a",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            create_team_command(self.arg_parser.parse_args(params))

        mock_ensure_group.assert_called_once_with(client, "team-a", _dry_run=False)
        mock_create_resources.assert_called_once_with(client, "test-id", teams=["team-a"], _dry_run=False)
        mock_create_permissions.assert_called_once_with(
            client, "test-id", teams=["team-a"], include_global_admin=False, _dry_run=False
        )
        client.create_client_authz_resource.assert_called_once_with(
            client_id="test-id",
            payload={
                "name": "OpView:team-a",
                "scopes": [
                    {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE"]
                ],
            },
            skip_exists=True,
        )
        mock_ensure_scope_permission.assert_any_call(
            client,
            "test-id",
            name="OpViewAccess-team-a",
            scope_names=["GET"],
            resource_names=["OpView:team-a"],
            _dry_run=False,
        )
        mock_update_read_only_permission_resources.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_update_admin_permission_resources.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_ensure_group_policy.assert_called_once_with(client, "test-id", "team-a", _dry_run=False)
        assert mock_ensure_aggregate_policy.call_count == 4
        for role_name in TEAM_ROLE_NAMES:
            mock_attach_policy.assert_any_call(
                client,
                "test-id",
                permission_name="ReadOnly-team-a",
                policy_name=f"Allow-{role_name}-team-a",
                scope_names=["GET", "LIST"],
                resource_names=["Dag:team-a", "Team:team-a"],
                decision_strategy="AFFIRMATIVE",
                _dry_run=False,
                authz_settings=None,
            )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="Admin-team-a",
            policy_name="Allow-Admin-team-a",
            scope_names=["GET", "POST", "PUT", "DELETE", "LIST"],
            resource_names=[
                "Connection:team-a",
                "Dag:team-a",
                "Pool:team-a",
                "Team:team-a",
                "Variable:team-a",
            ],
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_resource_policy.assert_any_call(
            client,
            "test-id",
            permission_name="User-team-a",
            policy_name="Allow-User-team-a",
            resource_names=["Dag:team-a"],
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_resource_policy.assert_any_call(
            client,
            "test-id",
            permission_name="Op-team-a",
            policy_name="Allow-Op-team-a",
            resource_names=[
                "Connection:team-a",
                "Dag:team-a",
                "Pool:team-a",
                "Variable:team-a",
            ],
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="MenuAccess-team-a",
            policy_name="Allow-Viewer-team-a",
            scope_names=["MENU"],
            resource_names=EXPECTED_TEAM_MENU_RESOURCES,
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="MenuAccess-Admin-team-a",
            policy_name="Allow-Admin-team-a",
            scope_names=["MENU"],
            resource_names=EXPECTED_TEAM_ADMIN_MENU_RESOURCES,
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="Admin",
            policy_name="Allow-SuperAdmin",
            scope_names=["GET", "POST", "PUT", "DELETE", "LIST"],
            resource_names=[
                "Connection:team-a",
                "Dag:team-a",
                "Pool:team-a",
                "Team:team-a",
                "Variable:team-a",
            ],
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=None,
        )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="MenuAccess",
            policy_name="Allow-SuperAdmin",
            scope_names=["MENU"],
            resource_names=[item.value for item in sorted(MenuItem, key=lambda item: item.value)],
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=None,
        )
        for role_name in TEAM_ROLE_NAMES:
            mock_attach_policy.assert_any_call(
                client,
                "test-id",
                permission_name="ViewAccess",
                policy_name=f"Allow-{role_name}-team-a",
                scope_names=["GET"],
                resource_names=["View"],
                decision_strategy="AFFIRMATIVE",
                _dry_run=False,
                authz_settings=None,
            )
        mock_attach_policy.assert_any_call(
            client,
            "test-id",
            permission_name="AdminViewAccess",
            policy_name="Allow-SuperAdmin",
            scope_names=["GET"],
            resource_names=["AdminView"],
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=None,
        )
        admin_view_policies = [
            c.kwargs["policy_name"]
            for c in mock_attach_policy.call_args_list
            if c.kwargs["permission_name"] == "AdminViewAccess" or "AdminView" in c.kwargs["resource_names"]
        ]
        assert admin_view_policies == ["Allow-SuperAdmin"]
        team_admin_view_calls = [
            c for c in mock_attach_policy.call_args_list if "AdminView:team-a" in c.kwargs["resource_names"]
        ]
        assert team_admin_view_calls == [
            call(
                client,
                "test-id",
                permission_name="AdminViewAccess-team-a",
                policy_name=policy_name,
                scope_names=["GET"],
                resource_names=["AdminView:team-a"],
                decision_strategy="AFFIRMATIVE",
                _dry_run=False,
                authz_settings=None,
            )
            for policy_name in ["Allow-Admin-team-a", "Allow-SuperAdmin"]
        ]
        team_op_view_calls = [
            c for c in mock_attach_policy.call_args_list if "OpView:team-a" in c.kwargs["resource_names"]
        ]
        assert team_op_view_calls == [
            call(
                client,
                "test-id",
                permission_name="OpViewAccess-team-a",
                policy_name=policy_name,
                scope_names=["GET"],
                resource_names=["OpView:team-a"],
                decision_strategy="AFFIRMATIVE",
                _dry_run=False,
                authz_settings=None,
            )
            for policy_name in ["Allow-Op-team-a", "Allow-Admin-team-a", "Allow-SuperAdmin"]
        ]
        mock_ensure_scope_permission.assert_any_call(
            client,
            "test-id",
            name="MenuAccess-team-a",
            scope_names=["MENU"],
            resource_names=EXPECTED_TEAM_MENU_RESOURCES,
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
        )
        mock_ensure_scope_permission.assert_any_call(
            client,
            "test-id",
            name="MenuAccess-Admin-team-a",
            scope_names=["MENU"],
            resource_names=EXPECTED_TEAM_ADMIN_MENU_RESOURCES,
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
        )
        team_op_menu_permissions = [
            c
            for c in mock_ensure_scope_permission.call_args_list
            if c.kwargs["name"] == "MenuAccess-Op-team-a"
        ]
        team_op_menu_calls = [
            c
            for c in mock_attach_policy.call_args_list
            if c.kwargs["permission_name"] == "MenuAccess-Op-team-a"
        ]
        if EXPECTED_TEAM_OP_MENU_RESOURCES:
            assert team_op_menu_permissions == [
                call(
                    client,
                    "test-id",
                    name="MenuAccess-Op-team-a",
                    scope_names=["MENU"],
                    resource_names=EXPECTED_TEAM_OP_MENU_RESOURCES,
                    decision_strategy="AFFIRMATIVE",
                    _dry_run=False,
                )
            ]
            assert team_op_menu_calls == [
                call(
                    client,
                    "test-id",
                    permission_name="MenuAccess-Op-team-a",
                    policy_name=policy_name,
                    scope_names=["MENU"],
                    resource_names=EXPECTED_TEAM_OP_MENU_RESOURCES,
                    decision_strategy="AFFIRMATIVE",
                    _dry_run=False,
                    authz_settings=None,
                )
                for policy_name in ["Allow-Op-team-a", "Allow-Admin-team-a"]
            ]
        else:
            assert team_op_menu_permissions == team_op_menu_calls == []
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=False)
        client.get_client_authz_scopes.assert_called_once_with("test-id")

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._add_user_to_group", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._ensure_group", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_add_user_to_team_command(self, mock_get_client, mock_ensure_group, mock_add_user):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_clients.return_value = [
            {"id": "test-id", "clientId": "test_client_id"},
        ]

        params = [
            "keycloak-auth-manager",
            "add-user-to-team",
            "user-a",
            "team-a",
            "--username",
            "admin",
            "--password",
            "admin",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
                ("core", "multi_team"): "True",
            }
        ):
            add_user_to_team_command(self.arg_parser.parse_args(params))

        mock_ensure_group.assert_called_once_with(client, "team-a", _dry_run=False)
        mock_add_user.assert_called_once_with(client, username="user-a", team="team-a", _dry_run=False)

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_default_role_permissions", autospec=True
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_default_role_policies", autospec=True
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_permissions", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_roles", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_resources", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_scopes", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_all(
        self,
        mock_ensure_strategy,
        mock_get_client,
        mock_create_scopes,
        mock_create_resources,
        mock_create_roles,
        mock_create_permissions,
        mock_ensure_default_role_policies,
        mock_attach_default_role_permissions,
    ):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        scopes = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes
        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name} for name in resource_names
        ]
        client.connection = Mock(spec=ConnectionManager)
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.connection.raw_post.return_value = Mock(
            spec=requests.Response, status_code=201, text="{}", **{"json.return_value": {"message": ""}}
        )
        client.connection.realm_name = "test-realm"
        manager = Mock(spec=[])
        manager.attach_mock(mock_create_roles, "create_roles")
        manager.attach_mock(mock_ensure_default_role_policies, "ensure_default_role_policies")

        params = [
            "keycloak-auth-manager",
            "create-all",
            "--username",
            "test",
            "--password",
            "test",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_all_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        mock_create_scopes.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_create_resources.assert_called_once_with(client, "test-id", teams=[], _dry_run=False)
        mock_create_roles.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_create_permissions.assert_called_once_with(client, "test-id", teams=[], _dry_run=False)
        mock_ensure_default_role_policies.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_attach_default_role_permissions.assert_called_once_with(client, "test-id", _dry_run=False)
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=False)
        assert [c[0] for c in manager.mock_calls] == ["create_roles", "ensure_default_role_policies"]

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_scopes_dry_run(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]

        params = [
            "keycloak-auth-manager",
            "create-scopes",
            "--username",
            "test",
            "--password",
            "test",
            "--dry-run",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_scopes_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        # In dry-run mode, no scopes should be created
        client.create_client_authz_scopes.assert_not_called()

    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_resources_dry_run(self, mock_get_client):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        scopes = [{"id": "1", "name": "GET"}, {"id": "2", "name": "MENU"}]

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.get_client_authz_scopes.return_value = scopes

        params = [
            "keycloak-auth-manager",
            "create-resources",
            "--username",
            "test",
            "--password",
            "test",
            "--dry-run",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_resources_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.get_client_authz_scopes.assert_called_once_with("test-id")
        # In dry-run mode, no resources should be created
        client.create_client_authz_resource.assert_not_called()

    @pytest.mark.parametrize("dry_run", [False, True])
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_permissions", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    def test_create_permissions_missing_roles(self, mock_get_client, mock_create_permissions, dry_run):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_clients.return_value = [{"id": "test-id", "clientId": "test_client_id"}]
        client.get_realm_roles.return_value = [{"name": "Admin"}]
        client.get_client_roles.return_value = []
        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name} for name in resource_names
        ]

        params = ["keycloak-auth-manager", "create-permissions", "--username", "test", "--password", "test"]
        if dry_run:
            params.append("--dry-run")
        with conf_vars({("keycloak_auth_manager", "client_id"): "test_client_id"}):
            with pytest.raises(ValueError, match="Roles Viewer, User, Op, SuperAdmin not found"):
                create_permissions_command(self.arg_parser.parse_args(params))

        mock_create_permissions.assert_not_called()
        client.create_client_authz_role_based_policy.assert_not_called()

    def test_ensure_role_policy_dry_run_does_not_need_the_role(self):
        client = Mock(spec=KeycloakAdmin)
        client.connection.realm_name = "test-realm"
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.get_realm_role.side_effect = KeycloakGetError(response_code=404)
        client.get_client_role.side_effect = KeycloakGetError(response_code=404)

        _ensure_role_policy(client, "test-id", "Viewer", _dry_run=True)

        client.get_realm_role.assert_not_called()
        client.get_client_role.assert_not_called()
        client.create_client_authz_role_based_policy.assert_not_called()

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_default_role_permissions", autospec=True
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_default_role_policies", autospec=True
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    def test_create_permissions_dry_run(
        self,
        mock_ensure_strategy,
        mock_get_client,
        mock_ensure_default_role_policies,
        mock_attach_default_role_permissions,
    ):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client
        client.get_client_authz_permissions.return_value = []
        client.get_realm_roles.return_value = EXISTING_ROLES
        client.get_client_roles.return_value = []

        client.get_client_authz_scopes.return_value = [
            {"id": name.lower(), "name": name} for name in ["GET", "LIST", "POST", "PUT", "DELETE", "MENU"]
        ]
        resource_names = [resource.value for resource in KeycloakResource] + [item.value for item in MenuItem]
        client.get_client_authz_resources.return_value = [
            {"_id": f"resource-{name}", "name": name} for name in resource_names
        ]
        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]

        params = [
            "keycloak-auth-manager",
            "create-permissions",
            "--username",
            "test",
            "--password",
            "test",
            "--dry-run",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_permissions_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        client.get_client_authz_scopes.assert_called_once_with("test-id")
        client.get_client_authz_resources.assert_called_once_with("test-id")
        # In dry-run mode, no permissions should be created
        client.create_client_authz_scope_permission.assert_not_called()
        client.create_client_authz_resource_based_permission.assert_not_called()
        mock_ensure_default_role_policies.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_attach_default_role_permissions.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=True)
        client.get_client_authz_permissions.assert_called_once_with("test-id")

    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._attach_default_role_permissions", autospec=True
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_default_role_policies", autospec=True
    )
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_permissions", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_roles", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_resources", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._create_scopes", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.cli.commands._get_client", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._ensure_resource_server_decision_strategy",
        autospec=True,
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.cli.commands._preview_resources",
        autospec=True,
    )
    def test_create_all_dry_run(
        self,
        mock_preview_resources,
        mock_ensure_strategy,
        mock_get_client,
        mock_create_scopes,
        mock_create_resources,
        mock_create_roles,
        mock_create_permissions,
        mock_ensure_default_role_policies,
        mock_attach_default_role_permissions,
    ):
        client = Mock(spec=KeycloakAdmin)
        mock_get_client.return_value = client

        client.get_clients.return_value = [
            {"id": "dummy-id", "clientId": "dummy-client"},
            {"id": "test-id", "clientId": "test_client_id"},
        ]
        client.connection = Mock(spec=ConnectionManager)
        client.connection.raw_get.return_value = Mock(spec=requests.Response, text="[]")
        client.connection.raw_post.return_value = Mock(
            spec=requests.Response, status_code=201, text="{}", **{"json.return_value": {"message": ""}}
        )
        client.connection.realm_name = "test-realm"

        params = [
            "keycloak-auth-manager",
            "create-all",
            "--username",
            "test",
            "--password",
            "test",
            "--dry-run",
        ]
        with conf_vars(
            {
                ("keycloak_auth_manager", "client_id"): "test_client_id",
            }
        ):
            create_all_command(self.arg_parser.parse_args(params))

        client.get_clients.assert_called_once_with()
        mock_create_scopes.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_create_roles.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_create_permissions.assert_called_once_with(client, "test-id", teams=[], _dry_run=True)
        mock_ensure_default_role_policies.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_create_resources.assert_not_called()
        mock_preview_resources.assert_called_once_with(
            client,
            "test-id",
            teams=[],
            planned_scopes=_get_scopes_to_create(),
        )
        mock_attach_default_role_permissions.assert_called_once_with(client, "test-id", _dry_run=True)
        mock_ensure_strategy.assert_called_once_with(client, "test-id", _dry_run=True)
