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

import json
import logging
from enum import Enum
from typing import cast, get_args

from keycloak import KeycloakAdmin, KeycloakError
from keycloak.exceptions import (
    KeycloakDeleteError,
    KeycloakGetError,
    KeycloakPostError,
    KeycloakPutError,
    raise_error_from_response,
)

from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod
from airflow.api_fastapi.auth.managers.models.resource_details import AccessView
from airflow.api_fastapi.common.types import MenuItem
from airflow.providers.common.compat.sdk import conf
from airflow.providers.keycloak.auth_manager.cli.utils import dry_run_message_wrap, dry_run_preview
from airflow.providers.keycloak.auth_manager.constants import (
    CONF_CLIENT_ID_KEY,
    CONF_REALM_KEY,
    CONF_SECTION_NAME,
    CONF_SERVER_URL_KEY,
)
from airflow.providers.keycloak.auth_manager.resources import KeycloakResource
from airflow.utils import cli as cli_utils
from airflow.utils.providers_configuration_loader import providers_configuration_loaded

try:
    from airflow.api_fastapi.auth.managers.base_auth_manager import ExtendedResourceMethod
except ImportError:
    # Fallback for older Airflow versions where ExtendedResourceMethod doesn't exist
    from airflow.api_fastapi.auth.managers.base_auth_manager import (
        ResourceMethod as ExtendedResourceMethod,  # type: ignore[assignment]
    )

log = logging.getLogger(__name__)
TEAM_SCOPED_RESOURCE_NAMES = {
    KeycloakResource.CONNECTION.value,
    KeycloakResource.DAG.value,
    KeycloakResource.POOL.value,
    KeycloakResource.TEAM.value,
    KeycloakResource.VARIABLE.value,
}
GLOBAL_SCOPED_RESOURCE_NAMES = {
    KeycloakResource.ASSET.value,
    KeycloakResource.ASSET_ALIAS.value,
    KeycloakResource.CONFIGURATION.value,
}
TEAM_MENU_ITEMS = {
    MenuItem.DAGS,
    MenuItem.ASSETS,
    MenuItem.DOCS,
}
# Airflow 3.4.0 has the Dag bundles menu item but not its view, and shows the bundles to anyone who
# can read a Dag in them, so there every role keeps the menu entry.
IS_DAG_BUNDLES_MENU_FOR_ALL_ROLES = hasattr(MenuItem, "DAG_BUNDLES") and not hasattr(
    AccessView, "DAG_BUNDLES"
)
if IS_DAG_BUNDLES_MENU_FOR_ALL_ROLES:
    TEAM_MENU_ITEMS.add(MenuItem.DAG_BUNDLES)
TEAM_ADMIN_MENU_ITEMS = TEAM_MENU_ITEMS | {
    MenuItem.CONNECTIONS,
    MenuItem.POOLS,
    MenuItem.VARIABLES,
    MenuItem.XCOMS,
}
# From Airflow 3.4.1, a team's Dag bundles are checked against ``OpView:<team>``, granted from ``Op`` up.
TEAM_OP_MENU_ITEMS = (
    {MenuItem.DAG_BUNDLES}
    if hasattr(MenuItem, "DAG_BUNDLES") and not IS_DAG_BUNDLES_MENU_FOR_ALL_ROLES
    else set()
)
TEAM_ROLE_NAMES = ("Viewer", "User", "Op", "Admin")
SUPER_ADMIN_ROLE_NAME = "SuperAdmin"
# Non-team permission created by earlier versions of the CLI: GET, LIST and MENU on every resource,
# attached to Viewer, User, Op and Admin.
LEGACY_READ_ONLY_PERMISSION_NAME = "ReadOnly"
LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING = (
    f"Warning: permission '{LEGACY_READ_ONLY_PERMISSION_NAME}' still has policies attached, which keep "
    "GET, LIST and MENU access to every resource. Review them, or delete the permission."
)
LEGACY_READ_ONLY_UNCHANGED_WARNING = (
    f"Warning: permission '{LEGACY_READ_ONLY_PERMISSION_NAME}' is not the scope permission on no resource "
    "created by earlier versions and was left unchanged. Review its policies, or delete the permission."
)


def _get_resource_methods() -> list[str]:
    """
    Get list of resource method values.

    Provides backwards compatibility for Airflow <3.2 where ResourceMethod
    was a Literal type, and Airflow >=3.2 where it's an Enum.
    """
    if isinstance(ResourceMethod, type) and issubclass(ResourceMethod, Enum):
        return [method.value for method in ResourceMethod]
    return list(get_args(ResourceMethod))


def _get_extended_resource_methods() -> list[str]:
    """
    Get list of extended resource method values.

    Provides backwards compatibility for Airflow <3.2 where ExtendedResourceMethod
    was a Literal type, and Airflow >=3.2 where it's an Enum.
    """
    if isinstance(ExtendedResourceMethod, type) and issubclass(ExtendedResourceMethod, Enum):
        return [method.value for method in ExtendedResourceMethod]
    return list(get_args(ExtendedResourceMethod))


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_scopes_command(args):
    """Create Keycloak auth manager scopes in Keycloak."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)

    _create_scopes(client, client_uuid, _dry_run=args.dry_run)


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_resources_command(args):
    """Create Keycloak auth manager resources in Keycloak."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)
    teams = _parse_teams(args.teams)
    _ensure_multi_team_enabled(teams=teams, command_name="create-resources")

    _create_resources(client, client_uuid, teams=teams, _dry_run=args.dry_run)


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_roles_command(args):
    """Create Keycloak auth manager roles in Keycloak."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)

    _create_roles(client, client_uuid, _dry_run=args.dry_run)


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_permissions_command(args):
    """Create Keycloak auth manager permissions in Keycloak."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)

    teams = _parse_teams(args.teams)
    _ensure_multi_team_enabled(teams=teams, command_name="create-permissions")
    _validate_permission_prerequisites(client, client_uuid, teams=teams)

    missing_roles = _get_roles_to_create(client, client_uuid)
    if missing_roles:
        raise ValueError(
            f"Roles {', '.join(missing_roles)} not found. "
            "Run `airflow keycloak-auth-manager create-roles` first."
        )
    if teams:
        # Role policies are only needed for team-scoped (group+role) authorization.
        for role_name in TEAM_ROLE_NAMES:
            _ensure_role_policy(client, client_uuid, role_name, _dry_run=args.dry_run)
        _ensure_role_policy(client, client_uuid, SUPER_ADMIN_ROLE_NAME, _dry_run=args.dry_run)
    else:
        _ensure_default_role_policies(client, client_uuid, _dry_run=args.dry_run)
    _create_permissions(client, client_uuid, teams=teams, _dry_run=args.dry_run)
    if not teams:
        _attach_default_role_permissions(client, client_uuid, _dry_run=args.dry_run)

    _ensure_resource_server_decision_strategy(client, client_uuid, _dry_run=args.dry_run)


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_all_command(args):
    """Create all Keycloak auth manager entities in Keycloak."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)
    teams = _parse_teams(args.teams)
    _ensure_multi_team_enabled(teams=teams, command_name="create-all")

    _create_scopes(client, client_uuid, _dry_run=args.dry_run)

    if args.dry_run:
        _preview_resources(
            client,
            client_uuid,
            teams=teams,
            planned_scopes=_get_scopes_to_create(),
        )
    else:
        _create_resources(client, client_uuid, teams=teams, _dry_run=False)
        _validate_permission_prerequisites(client, client_uuid, teams=teams)

    _create_roles(client, client_uuid, _dry_run=args.dry_run)
    _create_group_membership_mapper(client, client_uuid, _dry_run=args.dry_run)
    if teams:
        # Role policies are only needed for team-scoped (group+role) authorization.
        for role_name in TEAM_ROLE_NAMES:
            _ensure_role_policy(client, client_uuid, role_name, _dry_run=args.dry_run)
        _ensure_role_policy(client, client_uuid, SUPER_ADMIN_ROLE_NAME, _dry_run=args.dry_run)
    else:
        _ensure_default_role_policies(client, client_uuid, _dry_run=args.dry_run)
    _create_permissions(client, client_uuid, teams=teams, _dry_run=args.dry_run)
    if not teams:
        _attach_default_role_permissions(client, client_uuid, _dry_run=args.dry_run)
    _ensure_resource_server_decision_strategy(client, client_uuid, _dry_run=args.dry_run)


def _get_client(args):
    server_url = conf.get(CONF_SECTION_NAME, CONF_SERVER_URL_KEY)
    realm = conf.get(CONF_SECTION_NAME, CONF_REALM_KEY)

    return KeycloakAdmin(
        server_url=server_url,
        username=args.username,
        password=args.password,
        realm_name=realm,
        user_realm_name=args.user_realm,
        client_id=args.client_id,
        verify=True,
    )


def _get_client_uuid(args):
    client = _get_client(args)
    clients = client.get_clients()
    client_id = conf.get(CONF_SECTION_NAME, CONF_CLIENT_ID_KEY)

    matches = [client for client in clients if client["clientId"] == client_id]
    if not matches:
        raise ValueError(f"Client with ID='{client_id}' not found in realm '{client.realm_name}'")

    return matches[0]["id"]


def _create_group_membership_mapper(
    client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False
) -> None:
    realm = client.connection.realm_name
    url = f"admin/realms/{realm}/clients/{client_uuid}/protocol-mappers/models"
    data_raw = client.connection.raw_get(url)
    mappers = json.loads(data_raw.text)
    for mapper in mappers:
        if mapper.get("name") == "groups":
            return
        if mapper.get("protocolMapper") == "oidc-group-membership-mapper":
            if mapper.get("config", {}).get("claim.name") == "groups":
                return

    if _dry_run:
        print("Would create protocol mapper 'groups'.")
        return

    payload = {
        "name": "groups",
        "protocol": "openid-connect",
        "protocolMapper": "oidc-group-membership-mapper",
        "consentRequired": False,
        "config": {
            "full.path": "false",
            "id.token.claim": "false",
            "access.token.claim": "false",
            "userinfo.token.claim": "false",
            "claim.name": "groups",
            "jsonType.label": "String",
        },
    }
    data_raw = client.connection.raw_post(url, data=json.dumps(payload), max=-1)
    raise_error_from_response(data_raw, KeycloakPostError, expected_codes=[201])


def _get_scopes_to_create() -> list[dict]:
    """Get the list of scopes to be created."""
    scopes = [{"name": method} for method in _get_resource_methods()]
    scopes.extend([{"name": "MENU"}, {"name": "LIST"}])
    return scopes


def _parse_teams(teams: str | None) -> list[str]:
    if not teams:
        return []
    return [team.strip() for team in teams.split(",") if team.strip()]


def _ensure_multi_team_enabled(*, teams: list[str], command_name: str) -> None:
    if not teams:
        return
    if not conf.getboolean("core", "multi_team", fallback=False):
        raise SystemExit(f"{command_name} requires core.multi_team=True when --teams is used.")


def _ensure_resource_server_decision_strategy(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    _dry_run: bool = False,
) -> None:
    realm = client.connection.realm_name
    url = f"admin/realms/{realm}/clients/{client_uuid}/authz/resource-server"

    response = client.connection.raw_get(url)
    settings = cast(
        "dict",
        raise_error_from_response(response, KeycloakGetError, expected_codes=[200]),
    )

    if settings.get("decisionStrategy") == "AFFIRMATIVE":
        return

    strategy_notice = (
        "This client-wide setting affects all permissions, including custom permissions. "
        "A permitting permission can override another permission's denial; "
        "review existing custom authorization rules."
    )
    if _dry_run:
        print(f"Would set resource-server decision strategy to AFFIRMATIVE. {strategy_notice}")
        return

    payload = {**settings, "decisionStrategy": "AFFIRMATIVE"}
    response = client.connection.raw_put(url, data=json.dumps(payload))
    raise_error_from_response(
        response,
        KeycloakPutError,
        expected_codes=[204],
    )
    print(f"Set resource-server decision strategy to AFFIRMATIVE. {strategy_notice}")


def _ensure_default_role_policies(client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False) -> None:
    for role_name in (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME):
        _ensure_role_policy(client, client_uuid, role_name, _dry_run=_dry_run)


def _get_default_permission_configs() -> list[dict]:
    """Build resource-scoped permissions for non-team installations."""
    read_roles = [*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME]
    user_roles = ["User", "Op", "Admin", SUPER_ADMIN_ROLE_NAME]
    op_roles = ["Op", "Admin", SUPER_ADMIN_ROLE_NAME]
    admin_roles = ["Admin", SUPER_ADMIN_ROLE_NAME]

    user_resources = {
        KeycloakResource.DAG,
        KeycloakResource.ASSET,
    }
    op_resources = {
        KeycloakResource.CONNECTION,
        KeycloakResource.POOL,
        KeycloakResource.VARIABLE,
        KeycloakResource.BACKFILL,
    }
    # As in the FAB auth manager, connections, variables, the configuration and the views on ``OpView``
    # (e.g. Dag bundles) are read from Op up, and the views on ``AdminView`` (e.g. audit log rows not
    # tied to a Dag) from Admin up.
    op_read_resources = {
        KeycloakResource.CONFIGURATION,
        KeycloakResource.CONNECTION,
        KeycloakResource.OP_VIEW,
        KeycloakResource.VARIABLE,
    }
    admin_read_resources = {KeycloakResource.ADMIN_VIEW}
    view_resources = {KeycloakResource.ADMIN_VIEW, KeycloakResource.OP_VIEW, KeycloakResource.VIEW}

    permission_configs = []

    for resource in KeycloakResource:
        if resource == KeycloakResource.MENU:
            continue
        if resource in admin_read_resources:
            resource_read_roles = admin_roles
        elif resource in op_read_resources:
            resource_read_roles = op_roles
        else:
            resource_read_roles = read_roles
        if resource in user_resources:
            write_roles = user_roles
        elif resource in op_resources:
            write_roles = op_roles
        else:
            write_roles = admin_roles

        permission_configs.append(
            {
                "name": f"{resource.value}Read",
                "type": "scope-based",
                "resources": [resource.value],
                "scope_names": ["GET", "LIST"],
                "role_names": resource_read_roles,
            }
        )
        # Views are only checked with ``GET``.
        if resource not in view_resources:
            permission_configs.append(
                {
                    "name": f"{resource.value}Write",
                    "type": "scope-based",
                    "resources": [resource.value],
                    "scope_names": ["POST", "PUT", "DELETE"],
                    "role_names": write_roles,
                }
            )

    op_menu_items = {MenuItem.CONFIG, MenuItem.CONNECTIONS, MenuItem.VARIABLES}
    op_menu_items |= TEAM_OP_MENU_ITEMS
    for name, menu_items, role_names in (
        ("DefaultMenuAccess", [item for item in MenuItem if item not in op_menu_items], read_roles),
        ("OpMenuAccess", [item for item in MenuItem if item in op_menu_items], op_roles),
    ):
        permission_configs.append(
            {
                "name": name,
                "type": "scope-based",
                "resources": [item.value for item in menu_items],
                "scope_names": ["MENU"],
                "role_names": role_names,
            }
        )

    return permission_configs


def _attach_default_role_permissions(
    client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False
) -> None:
    """
    Attach the default role policies to the non-team permissions.

    Also detach them from the legacy ``ReadOnly`` permission, whose grants are narrowed by the
    generated permissions, and delete that permission when no other policy is attached to it.
    """
    permission_configs = _get_default_permission_configs()
    default_role_names = (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME)
    if _dry_run:
        settings = client.get_client_authz_settings(client_id=client_uuid)
        for permission in permission_configs:
            _preview_permission_update(
                settings,
                permission_name=permission["name"],
                permission_type="scope",
                policy_names=[_role_policy_name(role) for role in permission["role_names"]],
                scope_names=permission["scope_names"],
                resource_names=permission["resources"],
                decision_strategy="AFFIRMATIVE",
            )
        legacy_permission = next(
            (
                item
                for item in settings.get("policies", [])
                if item.get("name") == LEGACY_READ_ONLY_PERMISSION_NAME
            ),
            None,
        )
        if (
            legacy_permission
            and legacy_permission.get("type") == "scope"
            and not _get_exported_permission_names(legacy_permission, "resources")
        ):
            attached_policies = _get_exported_permission_names(legacy_permission, "applyPolicies")
            default_policy_names = {_role_policy_name(role) for role in default_role_names}
            if not attached_policies - default_policy_names:
                print(f"Would delete permission '{LEGACY_READ_ONLY_PERMISSION_NAME}'.")
                return
            for role_name in default_role_names:
                if (policy_name := _role_policy_name(role_name)) in attached_policies:
                    print(
                        f"Would detach policy '{policy_name}' from permission "
                        f"'{LEGACY_READ_ONLY_PERMISSION_NAME}'."
                    )
            print(LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING)
        elif legacy_permission:
            print(LEGACY_READ_ONLY_UNCHANGED_WARNING)
        return

    permissions = {
        permission["name"]: permission for permission in client.get_client_authz_permissions(client_uuid)
    }
    for config in permission_configs:
        if config["name"] not in permissions:
            raise ValueError(f"Permission '{config['name']}' not found.")

    role_policy_ids = {}
    for role_name in default_role_names:
        policy_name = _role_policy_name(role_name)
        policy_id = _get_policy_id(client, client_uuid, policy_name)
        if not policy_id:
            raise ValueError(f"Policy '{policy_name}' not found.")
        role_policy_ids[role_name] = policy_id

    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    for config in permission_configs:
        permission_id = permissions[config["name"]]["id"]
        existing_policy_ids = _get_permission_policy_ids(client, client_uuid, permission_id)
        policy_ids = list(
            dict.fromkeys([*existing_policy_ids, *(role_policy_ids[role] for role in config["role_names"])])
        )
        payload = {
            "id": permission_id,
            "name": config["name"],
            "type": "scope",
            "logic": "POSITIVE",
            "decisionStrategy": "AFFIRMATIVE",
            "scopes": [scope["id"] for scope in scopes if scope["name"] in config["scope_names"]],
            "resources": [
                resource["_id"] for resource in resources if resource["name"] in config["resources"]
            ],
            "policies": policy_ids,
        }
        client.update_client_authz_scope_permission(
            payload=payload, client_id=client_uuid, scope_id=permission_id
        )

    legacy_permission = permissions.get(LEGACY_READ_ONLY_PERMISSION_NAME)
    if not legacy_permission:
        return
    policy_url = f"{_policy_url(client, client_uuid)}/{legacy_permission['id']}"
    if legacy_permission.get("type") != "scope" or _get_keycloak_list(client, f"{policy_url}/resources"):
        print(LEGACY_READ_ONLY_UNCHANGED_WARNING)
        return

    existing_policy_ids = _get_permission_policy_ids(client, client_uuid, legacy_permission["id"])
    default_policy_ids = set(role_policy_ids.values())
    remaining_policy_ids = [
        policy_id for policy_id in existing_policy_ids if policy_id not in default_policy_ids
    ]
    if not remaining_policy_ids:
        raise_error_from_response(
            client.connection.raw_delete(policy_url), KeycloakDeleteError, expected_codes=[204]
        )
        print(f"Deleted permission '{LEGACY_READ_ONLY_PERMISSION_NAME}'.")
        return
    if remaining_policy_ids != existing_policy_ids:
        # An update replaces the scopes and resources of the permission, so send back the scopes.
        scopes = _get_keycloak_list(client, f"{policy_url}/scopes")
        payload = {
            "id": legacy_permission["id"],
            "name": LEGACY_READ_ONLY_PERMISSION_NAME,
            "description": legacy_permission.get("description", ""),
            "type": "scope",
            "logic": legacy_permission.get("logic", "POSITIVE"),
            "decisionStrategy": legacy_permission.get("decisionStrategy", "UNANIMOUS"),
            "scopes": [scope["id"] for scope in scopes],
            "resources": [],
            "policies": remaining_policy_ids,
        }
        client.update_client_authz_scope_permission(
            payload=payload, client_id=client_uuid, scope_id=legacy_permission["id"]
        )
        for role_name, policy_id in role_policy_ids.items():
            if policy_id in existing_policy_ids:
                print(
                    f"Detached policy '{_role_policy_name(role_name)}' from permission "
                    f"'{LEGACY_READ_ONLY_PERMISSION_NAME}'."
                )
    print(LEGACY_READ_ONLY_REMAINING_POLICIES_WARNING)


def _get_keycloak_list(client: KeycloakAdmin, url: str) -> list[dict]:
    return cast(
        "list[dict]",
        raise_error_from_response(client.connection.raw_get(url), KeycloakGetError, expected_codes=[200]),
    )


def _update_read_only_permission_resources(
    client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False
) -> None:
    if _dry_run:
        print("Would update permission 'ReadOnly' with unscoped readable resources.")
        return

    permissions = client.get_client_authz_permissions(client_uuid)
    match = next((perm for perm in permissions if perm.get("name") == "ReadOnly"), None)
    if not match:
        return

    permission_id = match["id"]
    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    scope_ids = [s["id"] for s in scopes if s["name"] in ["GET", "MENU", "LIST"]]
    resource_names = TEAM_SCOPED_RESOURCE_NAMES | GLOBAL_SCOPED_RESOURCE_NAMES
    resource_ids = [r["_id"] for r in resources if r["name"] in resource_names]
    policy_ids = _get_permission_policy_ids(client, client_uuid, permission_id)
    payload = {
        "id": permission_id,
        "name": "ReadOnly",
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": "AFFIRMATIVE",
        "scopes": scope_ids,
        "resources": resource_ids,
        "policies": policy_ids,
    }
    client.update_client_authz_scope_permission(
        payload=payload, client_id=client_uuid, scope_id=permission_id
    )


def _preview_scopes(*args, **kwargs):
    """Preview scopes that would be created."""
    scopes = _get_scopes_to_create()
    print("Scopes to be created:")
    for scope in scopes:
        print(f"  - {scope['name']}")
    print()


@dry_run_preview(_preview_scopes)
def _create_scopes(client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False):
    """Create Keycloak scopes."""
    scopes = _get_scopes_to_create()

    for scope in scopes:
        client.create_client_authz_scopes(client_id=client_uuid, payload=scope)

    print("Scopes created successfully.")


def _get_resource_names_to_create(
    teams: list[str],
) -> tuple[list[str], list[str]]:
    """Build standard and menu resource names without querying Keycloak."""
    # ``OpView`` is only checked without multi-team mode.
    standard_names = [
        resource.value
        for resource in KeycloakResource
        if not (teams and resource == KeycloakResource.OP_VIEW)
    ]
    existing = set(standard_names)

    for team in teams:
        for name in [
            *(f"{resource_name}:{team}" for resource_name in TEAM_SCOPED_RESOURCE_NAMES),
            _get_team_admin_view_resource_name(team),
        ]:
            if name not in existing:
                standard_names.append(name)
                existing.add(name)

    menu_names = [item.value for item in MenuItem]
    return standard_names, menu_names


def _get_roles_to_create(client: KeycloakAdmin, client_uuid: str) -> list[str]:
    """Get the names of the roles to be created, skipping those that exist as realm or client roles."""
    existing_roles = {role["name"] for role in client.get_realm_roles()}
    existing_roles |= {role["name"] for role in client.get_client_roles(client_uuid)}
    return [
        role_name
        for role_name in (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME)
        if role_name not in existing_roles
    ]


def _preview_roles(client: KeycloakAdmin, client_uuid: str):
    """Preview roles that would be created."""
    roles = _get_roles_to_create(client, client_uuid)
    print("Roles to be created:")
    for role_name in roles:
        print(f"  - {role_name}")
    print()


@dry_run_preview(_preview_roles)
def _create_roles(client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False):
    """Create Keycloak client roles."""
    roles = _get_roles_to_create(client, client_uuid)

    for role_name in roles:
        client.create_client_role(client_role_id=client_uuid, payload={"name": role_name}, skip_exists=True)

    print("Roles created successfully.")


def _get_resources_to_create(
    client: KeycloakAdmin,
    client_uuid: str,
    teams: list[str],
) -> tuple[list[tuple[str, list[dict]]], list[tuple[str, list[dict]]]]:
    """
    Get the list of resources to be created.

    Returns a tuple of (standard_resources, menu_resources).
    Each is a list of tuples (resource_name, scopes_list).
    """
    all_scopes = client.get_client_authz_scopes(client_uuid)

    scopes = [
        {"id": scope["id"], "name": scope["name"]}
        for scope in all_scopes
        if scope["name"] in ["GET", "POST", "PUT", "DELETE", "LIST"]
    ]
    menu_scopes = [
        {"id": scope["id"], "name": scope["name"]} for scope in all_scopes if scope["name"] == "MENU"
    ]

    standard_names, menu_names = _get_resource_names_to_create(teams)
    standard_resources = [(name, scopes) for name in standard_names]
    menu_resources = [(name, menu_scopes) for name in menu_names]

    return standard_resources, menu_resources


def _preview_resources(
    client: KeycloakAdmin,
    client_uuid: str,
    teams: list[str],
    *,
    planned_scopes: list[dict] | None = None,
) -> None:
    """Preview resources using existing scopes or explicitly supplied planned scopes."""
    if planned_scopes is None:
        standard_resources, menu_resources = _get_resources_to_create(client, client_uuid, teams=teams)
    else:
        standard_names, menu_names = _get_resource_names_to_create(teams)
        standard_scopes = [
            scope for scope in planned_scopes if scope["name"] in {"GET", "POST", "PUT", "DELETE", "LIST"}
        ]
        menu_scopes = [scope for scope in planned_scopes if scope["name"] == "MENU"]
        standard_resources = [(name, standard_scopes) for name in standard_names]
        menu_resources = [(name, menu_scopes) for name in menu_names]

    print("Resources to be created:")
    if standard_resources:
        for resource_name, resource_scopes in standard_resources:
            actual_scope_names = ", ".join([s["name"] for s in resource_scopes])
            print(f"  - {resource_name} (scopes: {actual_scope_names})")
    print("\nMenu item resources to be created:")
    for resource_name, resource_scopes in menu_resources:
        actual_scope_names = ", ".join([s["name"] for s in resource_scopes])
        print(f"  - {resource_name} (scopes: {actual_scope_names})")
    print()


@dry_run_preview(_preview_resources)
def _create_resources(client: KeycloakAdmin, client_uuid: str, *, teams: list[str], _dry_run: bool = False):
    """Create Keycloak resources."""
    standard_resources, menu_resources = _get_resources_to_create(client, client_uuid, teams=teams)

    for resource_name, scopes in standard_resources:
        client.create_client_authz_resource(
            client_id=client_uuid,
            payload={
                "name": resource_name,
                "scopes": scopes,
            },
            skip_exists=True,
        )

    # Create menu item resources
    for resource_name, scopes in menu_resources:
        client.create_client_authz_resource(
            client_id=client_uuid,
            payload={
                "name": resource_name,
                "scopes": scopes,
            },
            skip_exists=True,
        )

    print("Resources created successfully.")


def _validate_required_authz_objects(
    permission_configs: list[dict],
    *,
    scopes: list[dict],
    resources: list[dict],
    teams: list[str],
) -> None:
    """Validate that permission prerequisites exist."""
    available_resources = {resource["name"] for resource in resources}
    available_scopes = {scope["name"] for scope in scopes}

    required_resources = {
        name for permission in permission_configs for name in permission.get("resources", [])
    }
    required_scopes = {
        name for permission in permission_configs for name in permission.get("scope_names", [])
    }

    missing_resources = required_resources - available_resources
    missing_scopes = required_scopes - available_scopes

    resource_command = "create-resources"
    if teams:
        resource_command += f" --teams {','.join(teams)}"

    if missing_resources or missing_scopes:
        raise ValueError(
            "Cannot create permissions: "
            f"missing resources={sorted(missing_resources)}, "
            f"missing scopes={sorted(missing_scopes)}. "
            f"Run create-scopes and {resource_command} first."
        )


def _get_permission_configs(
    teams: list[str],
    *,
    include_global_admin: bool = True,
) -> list[dict]:
    """Build permission definitions without querying Keycloak."""
    if not teams:
        perm_configs = _get_default_permission_configs()
    else:
        perm_configs = []
        for team in teams:
            perm_configs.extend(
                [
                    {
                        "name": f"Admin-{team}",
                        "type": "scope-based",
                        "scope_names": _get_extended_resource_methods() + ["LIST"],
                        "resources": [f"{resource}:{team}" for resource in TEAM_SCOPED_RESOURCE_NAMES],
                    },
                    {
                        "name": f"ReadOnly-{team}",
                        "type": "scope-based",
                        "scope_names": ["GET", "LIST"],
                        "resources": [
                            f"{KeycloakResource.DAG.value}:{team}",
                            f"{KeycloakResource.TEAM.value}:{team}",
                        ],
                    },
                    {
                        "name": f"User-{team}",
                        "type": "resource-based",
                        "resources": [
                            f"{KeycloakResource.DAG.value}:{team}",
                        ],
                    },
                    {
                        "name": f"Op-{team}",
                        "type": "resource-based",
                        "resources": [
                            f"{KeycloakResource.CONNECTION.value}:{team}",
                            f"{KeycloakResource.DAG.value}:{team}",
                            f"{KeycloakResource.POOL.value}:{team}",
                            f"{KeycloakResource.VARIABLE.value}:{team}",
                        ],
                    },
                    {
                        "name": f"AdminViewAccess-{team}",
                        "type": "scope-based",
                        "scope_names": ["GET"],
                        "resources": [_get_team_admin_view_resource_name(team)],
                    },
                ]
            )
        if include_global_admin:
            perm_configs.append(
                {
                    "name": "Admin",
                    "type": "scope-based",
                    "scope_names": _get_extended_resource_methods() + ["LIST"],
                    "resources": [
                        f"{resource}:{team}" for team in teams for resource in TEAM_SCOPED_RESOURCE_NAMES
                    ],
                }
            )
        perm_configs.append(
            {
                "name": "GlobalList",
                "type": "scope-based",
                "scope_names": ["LIST"],
                "resources": list(TEAM_SCOPED_RESOURCE_NAMES) + list(GLOBAL_SCOPED_RESOURCE_NAMES),
            }
        )
        perm_configs.append(
            {
                "name": "ViewAccess",
                "type": "scope-based",
                "scope_names": ["GET"],
                "resources": [KeycloakResource.VIEW.value],
            }
        )
        perm_configs.append(
            {
                "name": "AdminViewAccess",
                "type": "scope-based",
                "scope_names": ["GET"],
                "resources": [KeycloakResource.ADMIN_VIEW.value],
            }
        )
        perm_configs.append(
            {
                "name": "MenuAccess",
                "type": "scope-based",
                "scope_names": ["MENU"],
                "resources": [item.value for item in MenuItem],
            }
        )
    return perm_configs


def _validate_permission_prerequisites(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    teams: list[str],
) -> None:
    """Check live scopes and resources before policy writes."""
    permission_configs = _get_permission_configs(teams)
    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    _validate_required_authz_objects(
        permission_configs,
        scopes=scopes,
        resources=resources,
        teams=teams,
    )


def _get_permissions_to_create(
    client: KeycloakAdmin,
    client_uuid: str,
    teams: list[str],
    *,
    include_global_admin: bool = True,
) -> list[dict]:
    """Resolve validated permission resource and scope names to Keycloak IDs."""
    perm_configs = _get_permission_configs(
        teams,
        include_global_admin=include_global_admin,
    )
    all_scopes = client.get_client_authz_scopes(client_uuid)
    all_resources = client.get_client_authz_resources(client_uuid)

    result = []

    for config in perm_configs:
        perm = {"name": config["name"], "type": config["type"]}
        if config["type"] == "scope-based":
            # Filter to get actual scope IDs that exist and match
            filtered_scope_ids = [s["id"] for s in all_scopes if s["name"] in config["scope_names"]]
            filtered_scope_names = [s["name"] for s in all_scopes if s["name"] in config["scope_names"]]
            perm["scope_ids"] = filtered_scope_ids
            perm["scope_names"] = filtered_scope_names
            if "resources" in config:
                filtered_resource_ids = [r["_id"] for r in all_resources if r["name"] in config["resources"]]
                filtered_resource_names = [
                    r["name"] for r in all_resources if r["name"] in config["resources"]
                ]
                perm["resource_ids"] = filtered_resource_ids
                perm["resource_names"] = filtered_resource_names
        else:  # resource-based
            # Filter to get actual resource IDs that exist and match
            filtered_resource_ids = [r["_id"] for r in all_resources if r["name"] in config["resources"]]
            filtered_resource_names = [r["name"] for r in all_resources if r["name"] in config["resources"]]
            perm["resource_ids"] = filtered_resource_ids
            perm["resource_names"] = filtered_resource_names
        result.append(perm)

    return result


def _preview_permissions(
    client: KeycloakAdmin,
    client_uuid: str,
    teams: list[str],
    *,
    include_global_admin: bool = True,
) -> None:
    """Preview the permission definitions in the provisioning plan."""
    permissions = _get_permission_configs(
        teams,
        include_global_admin=include_global_admin,
    )
    existing_permissions = client.get_client_authz_permissions(client_uuid)
    existing_names = {permission["name"] for permission in existing_permissions}
    permissions_to_create = [
        permission for permission in permissions if permission["name"] not in existing_names
    ]

    print("Permissions to be created:")
    if not permissions_to_create:
        print("  None.")

    for permission in permissions_to_create:
        resource_names = ", ".join(permission.get("resources", []))
        if permission["type"] == "scope-based":
            scope_names = ", ".join(permission["scope_names"])
            print(
                f"  - {permission['name']} "
                f"(type: scope-based, scopes: {scope_names}, "
                f"resources: {resource_names})"
            )
        else:
            print(f"  - {permission['name']} (type: resource-based, resources: {resource_names})")
    existing_planned_names = [
        permission["name"] for permission in permissions if permission["name"] in existing_names
    ]
    if existing_planned_names:
        print("Existing permissions (creation skipped):")
        for name in existing_planned_names:
            print(f"  - {name}")
    print()


@dry_run_preview(_preview_permissions)
def _create_permissions(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    teams: list[str],
    include_global_admin: bool = True,
    _dry_run: bool = False,
):
    """Create Keycloak permissions."""
    permissions = _get_permissions_to_create(
        client, client_uuid, teams=teams, include_global_admin=include_global_admin
    )

    for perm in permissions:
        if perm["type"] == "scope-based":
            _create_scope_based_permission(
                client, client_uuid, perm["name"], perm["scope_ids"], perm.get("resource_ids", [])
            )
        else:  # resource-based
            _create_resource_based_permission(client, client_uuid, perm["name"], perm["resource_ids"])

    print("Permissions created successfully.")


def _create_scope_based_permission(
    client: KeycloakAdmin,
    client_uuid: str,
    name: str,
    scope_ids: list[str],
    resource_ids: list[str] | None = None,
    decision_strategy: str = "UNANIMOUS",
):
    payload = {
        "name": name,
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": decision_strategy,
        "scopes": scope_ids,
    }
    if resource_ids:
        payload["resources"] = resource_ids

    try:
        client.create_client_authz_scope_permission(
            client_id=client_uuid,
            payload=payload,
        )
    except KeycloakError as e:
        if e.response_body:
            error = json.loads(e.response_body.decode("utf-8"))
            if "Conflicting policy" in error.get("error_description", ""):
                return
        raise


def _create_resource_based_permission(
    client: KeycloakAdmin, client_uuid: str, name: str, resource_ids: list[str]
):
    payload = {
        "name": name,
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "resources": resource_ids,
    }
    client.create_client_authz_resource_based_permission(
        client_id=client_uuid,
        payload=payload,
        skip_exists=True,
    )


def _ensure_scope_permission(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    name: str,
    scope_names: list[str],
    resource_names: list[str],
    decision_strategy: str = "UNANIMOUS",
    _dry_run: bool = False,
) -> None:
    if _dry_run:
        print(f"Would create scope permission '{name}'.")
        return

    permissions = client.get_client_authz_permissions(client_uuid)
    if any(perm.get("name") == name for perm in permissions):
        return

    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    scope_ids = [s["id"] for s in scopes if s["name"] in scope_names]
    resource_ids = [r["_id"] for r in resources if r["name"] in resource_names]
    _create_scope_based_permission(
        client,
        client_uuid,
        name,
        scope_ids,
        resource_ids,
        decision_strategy=decision_strategy,
    )


def _update_admin_permission_resources(
    client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False
) -> None:
    if _dry_run:
        print("Would update permission 'Admin' with team-scoped and global resources.")
        return

    permissions = client.get_client_authz_permissions(client_uuid)
    match = next((perm for perm in permissions if perm.get("name") == "Admin"), None)
    if not match:
        return

    permission_id = match["id"]
    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    scope_names = _get_extended_resource_methods() + ["LIST"]
    scope_ids = [s["id"] for s in scopes if s["name"] in scope_names]

    resource_ids = [
        r["_id"]
        for r in resources
        if any(r["name"].startswith(f"{resource}:") for resource in TEAM_SCOPED_RESOURCE_NAMES)
        or r["name"] in TEAM_SCOPED_RESOURCE_NAMES | GLOBAL_SCOPED_RESOURCE_NAMES
    ]

    existing_policy_ids = _get_permission_policy_ids(client, client_uuid, permission_id)
    super_admin_policy_id = _get_policy_id(client, client_uuid, _role_policy_name(SUPER_ADMIN_ROLE_NAME))
    policy_ids = [policy_id for policy_id in existing_policy_ids if policy_id == super_admin_policy_id]
    if super_admin_policy_id and super_admin_policy_id not in policy_ids:
        policy_ids.append(super_admin_policy_id)
    payload = {
        "id": permission_id,
        "name": "Admin",
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "scopes": scope_ids,
        "resources": resource_ids,
        "policies": policy_ids,
    }
    client.update_client_authz_scope_permission(
        payload=payload, client_id=client_uuid, scope_id=permission_id
    )


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def create_team_command(args):
    """Create team resources, permissions, and Keycloak group."""
    client = _get_client(args)
    client_uuid = _get_client_uuid(args)
    team = args.team
    _ensure_multi_team_enabled(teams=[team], command_name="create-team")

    # Team resources are created by this command, so only the scopes can be missing.
    required_scopes = {
        scope_name
        for config in _get_permission_configs([team], include_global_admin=False)
        for scope_name in config.get("scope_names", [])
    }
    scopes = client.get_client_authz_scopes(client_uuid)
    available_scopes = {scope["name"] for scope in scopes}
    if missing_scopes := sorted(required_scopes - available_scopes):
        raise ValueError(
            f"Cannot create permissions: missing scopes={missing_scopes}. Run create-scopes first."
        )

    _create_resources(client, client_uuid, teams=[team], _dry_run=args.dry_run)
    _create_group_membership_mapper(client, client_uuid, _dry_run=args.dry_run)
    _create_permissions(client, client_uuid, teams=[team], include_global_admin=False, _dry_run=args.dry_run)
    _create_team_op_view(client, client_uuid, team, scopes=scopes, _dry_run=args.dry_run)
    _ensure_group(client, team, _dry_run=args.dry_run)
    _ensure_team_policies(client, client_uuid, team, _dry_run=args.dry_run)
    authz_settings = client.get_client_authz_settings(client_id=client_uuid) if args.dry_run else None
    _attach_team_permissions(client, client_uuid, team, _dry_run=args.dry_run, authz_settings=authz_settings)
    _attach_team_menu_permissions(
        client, client_uuid, team, _dry_run=args.dry_run, authz_settings=authz_settings
    )
    _attach_superadmin_permissions(
        client, client_uuid, team, _dry_run=args.dry_run, authz_settings=authz_settings
    )
    _update_read_only_permission_resources(client, client_uuid, _dry_run=args.dry_run)
    _update_admin_permission_resources(client, client_uuid, _dry_run=args.dry_run)
    _ensure_resource_server_decision_strategy(client, client_uuid, _dry_run=args.dry_run)


@cli_utils.action_cli
@providers_configuration_loaded
@dry_run_message_wrap
def add_user_to_team_command(args):
    """Add a user to a Keycloak team group."""
    client = _get_client(args)
    team = args.team
    username = args.target_username
    _ensure_multi_team_enabled(teams=[team], command_name="add-user-to-team")

    dry_run = getattr(args, "dry_run", False)
    _ensure_group(client, team, _dry_run=dry_run)
    _add_user_to_group(client, username=username, team=team, _dry_run=dry_run)


def _ensure_team_policies(
    client: KeycloakAdmin, client_uuid: str, team: str, *, _dry_run: bool = False
) -> None:
    _ensure_group_policy(
        client,
        client_uuid,
        team,
        _dry_run=_dry_run,
    )
    for role_name in TEAM_ROLE_NAMES:
        _ensure_aggregate_policy(
            client,
            client_uuid,
            _team_role_policy_name(team, role_name),
            [
                (_team_group_policy_name(team), "group"),
                (_role_policy_name(role_name), "role"),
            ],
            _dry_run=_dry_run,
        )


def _create_team_op_view(
    client: KeycloakAdmin, client_uuid: str, team: str, *, scopes: list[dict], _dry_run: bool = False
) -> None:
    # Only created here, where the team's policies are attached to it: without them Keycloak denies
    # ``OpView:<team>`` instead of reporting it missing, so the auth manager never falls back to
    # ``AdminView:<team>`` for teams set up by an older CLI.
    resource_name = _get_team_op_view_resource_name(team)
    if _dry_run:
        print(f"Would create resource '{resource_name}'.")
    else:
        resource_scopes = [
            {"id": scope["id"], "name": scope["name"]}
            for scope in scopes
            if scope["name"] in ["GET", "POST", "PUT", "DELETE", "LIST"]
        ]
        client.create_client_authz_resource(
            client_id=client_uuid,
            payload={"name": resource_name, "scopes": resource_scopes},
            skip_exists=True,
        )
    _ensure_scope_permission(
        client,
        client_uuid,
        name=f"OpViewAccess-{team}",
        scope_names=["GET"],
        resource_names=[resource_name],
        _dry_run=_dry_run,
    )


def _attach_team_permissions(
    client: KeycloakAdmin,
    client_uuid: str,
    team: str,
    *,
    _dry_run: bool = False,
    authz_settings: dict | None = None,
) -> None:
    team_dag_resources = [
        f"{KeycloakResource.DAG.value}:{team}",
    ]
    team_readable_resources = [
        f"{KeycloakResource.DAG.value}:{team}",
        f"{KeycloakResource.TEAM.value}:{team}",
    ]
    team_scoped_resources = [f"{resource}:{team}" for resource in sorted(TEAM_SCOPED_RESOURCE_NAMES)]

    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=f"ReadOnly-{team}",
        policy_name=_team_role_policy_name(team, "Viewer"),
        scope_names=["GET", "LIST"],
        resource_names=team_readable_resources,
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    for role_name in ("User", "Op", "Admin"):
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name=f"ReadOnly-{team}",
            policy_name=_team_role_policy_name(team, role_name),
            scope_names=["GET", "LIST"],
            resource_names=team_readable_resources,
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=f"Admin-{team}",
        policy_name=_team_role_policy_name(team, "Admin"),
        scope_names=_get_extended_resource_methods() + ["LIST"],
        resource_names=team_scoped_resources,
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_resource_permission(
        client,
        client_uuid,
        permission_name=f"User-{team}",
        policy_name=_team_role_policy_name(team, "User"),
        resource_names=team_dag_resources,
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_resource_permission(
        client,
        client_uuid,
        permission_name=f"Op-{team}",
        policy_name=_team_role_policy_name(team, "Op"),
        resource_names=[
            f"{KeycloakResource.CONNECTION.value}:{team}",
            f"{KeycloakResource.DAG.value}:{team}",
            f"{KeycloakResource.POOL.value}:{team}",
            f"{KeycloakResource.VARIABLE.value}:{team}",
        ],
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=f"AdminViewAccess-{team}",
        policy_name=_team_role_policy_name(team, "Admin"),
        scope_names=["GET"],
        resource_names=[_get_team_admin_view_resource_name(team)],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    for role_name in ("Op", "Admin"):
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name=f"OpViewAccess-{team}",
            policy_name=_team_role_policy_name(team, role_name),
            scope_names=["GET"],
            resource_names=[_get_team_op_view_resource_name(team)],
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )
    # ``View`` only covers the views every team role may read. Views over records that are not tied
    # to a team (e.g. audit log rows not tied to a Dag) live on ``AdminView``, which team roles do not
    # get -- see ``_attach_superadmin_permissions``.
    for role_name in TEAM_ROLE_NAMES:
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name="ViewAccess",
            policy_name=_team_role_policy_name(team, role_name),
            scope_names=["GET"],
            resource_names=[KeycloakResource.VIEW.value],
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )

    _attach_global_list_permissions(client, client_uuid, _dry_run=_dry_run, authz_settings=authz_settings)


def _attach_global_list_permissions(
    client: KeycloakAdmin, client_uuid: str, *, _dry_run: bool = False, authz_settings: dict | None = None
) -> None:
    resource_names = list(TEAM_SCOPED_RESOURCE_NAMES) + list(GLOBAL_SCOPED_RESOURCE_NAMES)
    for role_name in (*TEAM_ROLE_NAMES, SUPER_ADMIN_ROLE_NAME):
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name="GlobalList",
            policy_name=_role_policy_name(role_name),
            scope_names=["LIST"],
            resource_names=resource_names,
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )


def _attach_team_menu_permissions(
    client: KeycloakAdmin,
    client_uuid: str,
    team: str,
    *,
    _dry_run: bool = False,
    authz_settings: dict | None = None,
) -> None:
    menu_permission_name = f"MenuAccess-{team}"
    menu_admin_permission_name = f"MenuAccess-Admin-{team}"
    team_menu_resources = [item.value for item in sorted(TEAM_MENU_ITEMS, key=lambda item: item.value)]
    team_admin_menu_resources = [
        item.value for item in sorted(TEAM_ADMIN_MENU_ITEMS, key=lambda item: item.value)
    ]
    _ensure_scope_permission(
        client,
        client_uuid,
        name=menu_permission_name,
        scope_names=["MENU"],
        resource_names=team_menu_resources,
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
    )
    _ensure_scope_permission(
        client,
        client_uuid,
        name=menu_admin_permission_name,
        scope_names=["MENU"],
        resource_names=team_admin_menu_resources,
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
    )
    for role_name in TEAM_ROLE_NAMES:
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name=menu_permission_name,
            policy_name=_team_role_policy_name(team, role_name),
            scope_names=["MENU"],
            resource_names=team_menu_resources,
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=menu_admin_permission_name,
        policy_name=_team_role_policy_name(team, "Admin"),
        scope_names=["MENU"],
        resource_names=team_admin_menu_resources,
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    if not TEAM_OP_MENU_ITEMS:
        return
    menu_op_permission_name = f"MenuAccess-Op-{team}"
    team_op_menu_resources = [item.value for item in sorted(TEAM_OP_MENU_ITEMS, key=lambda item: item.value)]
    _ensure_scope_permission(
        client,
        client_uuid,
        name=menu_op_permission_name,
        scope_names=["MENU"],
        resource_names=team_op_menu_resources,
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
    )
    for role_name in ("Op", "Admin"):
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name=menu_op_permission_name,
            policy_name=_team_role_policy_name(team, role_name),
            scope_names=["MENU"],
            resource_names=team_op_menu_resources,
            decision_strategy="AFFIRMATIVE",
            _dry_run=_dry_run,
            authz_settings=authz_settings,
        )


def _attach_superadmin_permissions(
    client: KeycloakAdmin,
    client_uuid: str,
    team: str,
    *,
    _dry_run: bool = False,
    authz_settings: dict | None = None,
) -> None:
    team_scoped_resources = [f"{resource}:{team}" for resource in sorted(TEAM_SCOPED_RESOURCE_NAMES)]
    if _dry_run:
        # The final Admin settings are owned by _update_admin_permission_resources across all teams.
        permission = next(
            (item for item in (authz_settings or {}).get("policies", []) if item.get("name") == "Admin"),
            None,
        )
        policies = _get_exported_permission_names(permission, "applyPolicies") if permission else set()
        policy_name = _role_policy_name(SUPER_ADMIN_ROLE_NAME)
        if policy_name not in policies:
            print(f"Would attach policy '{policy_name}' to permission 'Admin'.")
    else:
        _attach_policy_to_scope_permission(
            client,
            client_uuid,
            permission_name="Admin",
            policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
            scope_names=_get_extended_resource_methods() + ["LIST"],
            resource_names=team_scoped_resources,
            decision_strategy="AFFIRMATIVE",
            _dry_run=False,
            authz_settings=authz_settings,
        )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name="ViewAccess",
        policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
        scope_names=["GET"],
        resource_names=[KeycloakResource.VIEW.value],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name="AdminViewAccess",
        policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
        scope_names=["GET"],
        resource_names=[KeycloakResource.ADMIN_VIEW.value],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=f"AdminViewAccess-{team}",
        policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
        scope_names=["GET"],
        resource_names=[_get_team_admin_view_resource_name(team)],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name=f"OpViewAccess-{team}",
        policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
        scope_names=["GET"],
        resource_names=[_get_team_op_view_resource_name(team)],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )
    _attach_policy_to_scope_permission(
        client,
        client_uuid,
        permission_name="MenuAccess",
        policy_name=_role_policy_name(SUPER_ADMIN_ROLE_NAME),
        scope_names=["MENU"],
        resource_names=[item.value for item in sorted(MenuItem, key=lambda item: item.value)],
        decision_strategy="AFFIRMATIVE",
        _dry_run=_dry_run,
        authz_settings=authz_settings,
    )


def _team_group_name(team: str) -> str:
    return team


# Not in ``TEAM_SCOPED_RESOURCE_NAMES``: that set also feeds permissions granted to every role.
def _get_team_admin_view_resource_name(team: str) -> str:
    return f"{KeycloakResource.ADMIN_VIEW.value}:{team}"


def _get_team_op_view_resource_name(team: str) -> str:
    return f"{KeycloakResource.OP_VIEW.value}:{team}"


def _team_group_policy_name(team: str) -> str:
    return f"Allow-Team-{team}"


def _role_policy_name(role_name: str) -> str:
    return f"Allow-{role_name}"


def _team_role_policy_name(team: str, role_name: str) -> str:
    return f"Allow-{role_name}-{team}"


def _ensure_group(client: KeycloakAdmin, team: str, *, _dry_run: bool = False) -> dict | None:
    group_name = _team_group_name(team)
    group_path = f"/{group_name}"
    try:
        group = client.get_group_by_path(group_path)
        if group:
            return group
    except KeycloakError:
        pass

    if _dry_run:
        print(f"Would create group '{group_name}'.")
        return None

    group_id = client.create_group(payload={"name": group_name}, skip_exists=True)
    if not group_id:
        group = client.get_group_by_path(group_path)
        return group
    return {"id": group_id, "name": group_name, "path": group_path}


def _ensure_group_policy(
    client: KeycloakAdmin, client_uuid: str, team: str, *, _dry_run: bool = False
) -> None:
    group_name = _team_group_name(team)
    group_path = f"/{group_name}"
    policy_name = _team_group_policy_name(team)
    try:
        group = client.get_group_by_path(group_path)
    except KeycloakError:
        group = None
    if not group:
        raise ValueError(f"Group '{group_name}' not found.")

    if _get_policy_id(client, client_uuid, policy_name, policy_type="group"):
        return

    payload = {
        "name": policy_name,
        "type": "group",
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "groups": [{"id": group["id"], "path": group_path}],
    }

    if _dry_run:
        print(f"Would create group policy '{policy_name}'.")
        return

    url = _policy_url(client, client_uuid, policy_type="group")
    data_raw = client.connection.raw_post(url, data=json.dumps(payload), max=-1, permission=False)
    try:
        raise_error_from_response(data_raw, KeycloakPostError, expected_codes=[201])
    except KeycloakPostError as exc:
        if exc.response_body:
            error = json.loads(exc.response_body.decode("utf-8"))
            if "Conflicting policy" in error.get("error_description", ""):
                return
        raise


def _policy_url(client: KeycloakAdmin, client_uuid: str, *, policy_type: str | None = None) -> str:
    realm = client.connection.realm_name
    if policy_type:
        return f"admin/realms/{realm}/clients/{client_uuid}/authz/resource-server/policy/{policy_type}"
    return f"admin/realms/{realm}/clients/{client_uuid}/authz/resource-server/policy"


def _get_policy_id(
    client: KeycloakAdmin, client_uuid: str, policy_name: str, *, policy_type: str | None = None
) -> str | None:
    url = _policy_url(client, client_uuid, policy_type=policy_type)
    data_raw = client.connection.raw_get(url)
    policies = json.loads(data_raw.text)
    match = next((policy for policy in policies if policy.get("name") == policy_name), None)
    return match.get("id") if match else None


def _get_role_id(client: KeycloakAdmin, client_uuid: str, role_name: str) -> str:
    try:
        role = client.get_realm_role(role_name)
        return role["id"]
    except KeycloakGetError:
        role = client.get_client_role(client_id=client_uuid, role_name=role_name)
        return role["id"]


def _ensure_role_policy(
    client: KeycloakAdmin, client_uuid: str, role_name: str, *, _dry_run: bool = False
) -> None:
    policy_name = _role_policy_name(role_name)
    if _get_policy_id(client, client_uuid, policy_name, policy_type="role"):
        return

    if _dry_run:
        print(f"Would create role policy '{policy_name}'.")
        return

    role_id = _get_role_id(client, client_uuid, role_name)
    payload = {
        "name": policy_name,
        "type": "role",
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "roles": [{"id": role_id}],
    }

    try:
        client.create_client_authz_role_based_policy(client_id=client_uuid, payload=payload, skip_exists=True)
    except KeycloakError as exc:
        if exc.response_body:
            error = json.loads(exc.response_body.decode("utf-8"))
            if "Conflicting policy" in error.get("error_description", ""):
                return
        raise


def _ensure_aggregate_policy(
    client: KeycloakAdmin,
    client_uuid: str,
    policy_name: str,
    policy_refs: list[tuple[str, str | None]],
    *,
    _dry_run: bool = False,
) -> None:
    if _get_policy_id(client, client_uuid, policy_name, policy_type="aggregate"):
        return

    policy_ids = []
    for name, policy_type in policy_refs:
        # Aggregate policy enforces group+role; missing inputs should fail fast.
        policy_id = _get_policy_id(client, client_uuid, name, policy_type=policy_type)
        if not policy_id:
            policy_label = f"{policy_type} policy '{name}'" if policy_type else f"policy '{name}'"
            raise ValueError(f"{policy_label} not found.")
        policy_ids.append(policy_id)

    payload = {
        "name": policy_name,
        "type": "aggregate",
        "logic": "POSITIVE",
        "decisionStrategy": "UNANIMOUS",
        "policies": policy_ids,
    }

    if _dry_run:
        print(f"Would create aggregate policy '{policy_name}'.")
        return

    url = _policy_url(client, client_uuid, policy_type="aggregate")
    data_raw = client.connection.raw_post(url, data=json.dumps(payload), max=-1, permission=False)
    try:
        raise_error_from_response(data_raw, KeycloakPostError, expected_codes=[201])
    except KeycloakPostError as exc:
        if exc.response_body:
            error = json.loads(exc.response_body.decode("utf-8"))
            if "Conflicting policy" in error.get("error_description", ""):
                return
        raise


def _get_exported_permission_names(permission: dict, key: str) -> set[str]:
    # Keycloak exports references as JSON-encoded names rather than the IDs used by update requests.
    return set(json.loads(permission.get("config", {}).get(key, "[]")))


def _preview_permission_update(
    settings: dict,
    *,
    permission_name: str,
    permission_type: str,
    policy_names: list[str],
    scope_names: list[str],
    resource_names: list[str],
    decision_strategy: str,
) -> None:
    permission = next(
        (item for item in settings.get("policies", []) if item.get("name") == permission_name), None
    )
    attached_policies = _get_exported_permission_names(permission, "applyPolicies") if permission else set()
    changes = []
    for key, expected in (
        ("type", permission_type),
        ("logic", "POSITIVE"),
        ("decisionStrategy", decision_strategy),
    ):
        if permission is None or permission.get(key) != expected:
            changes.append(f"{key}={expected}")
    for key, expected_names in (("scopes", scope_names), ("resources", resource_names)):
        if permission is None or _get_exported_permission_names(permission, key) != set(expected_names):
            changes.append(f"{key}={sorted(expected_names)}")

    if changes:
        print(f"Would configure permission '{permission_name}': {', '.join(changes)}.")
    for policy_name in dict.fromkeys(policy_names):
        if policy_name not in attached_policies:
            print(f"Would attach policy '{policy_name}' to permission '{permission_name}'.")

    # Record the previewed state in the shared snapshot, so later previews of the same
    # permission (for example one per role) report only what is still pending.
    if permission is None:
        permission = {"name": permission_name, "config": {}}
        settings.setdefault("policies", []).append(permission)
    permission.update(type=permission_type, logic="POSITIVE", decisionStrategy=decision_strategy)
    config = permission.setdefault("config", {})
    config["scopes"] = json.dumps(sorted(scope_names))
    config["resources"] = json.dumps(sorted(resource_names))
    config["applyPolicies"] = json.dumps(sorted(attached_policies | set(policy_names)))


def _attach_policy_to_scope_permission(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    permission_name: str,
    policy_name: str,
    scope_names: list[str],
    resource_names: list[str],
    decision_strategy: str = "UNANIMOUS",
    _dry_run: bool = False,
    authz_settings: dict | None = None,
) -> None:
    if _dry_run:
        if authz_settings is None:
            authz_settings = client.get_client_authz_settings(client_id=client_uuid)
        _preview_permission_update(
            authz_settings,
            permission_name=permission_name,
            permission_type="scope",
            policy_names=[policy_name],
            scope_names=scope_names,
            resource_names=resource_names,
            decision_strategy=decision_strategy,
        )
        return

    permissions = client.get_client_authz_permissions(client_uuid)
    match = next((perm for perm in permissions if perm.get("name") == permission_name), None)
    if not match:
        raise ValueError(f"Permission '{permission_name}' not found.")

    permission_id = match["id"]
    policy_id = _get_policy_id(client, client_uuid, policy_name)
    if not policy_id:
        raise ValueError(f"Policy '{policy_name}' not found.")

    existing_policy_ids = _get_permission_policy_ids(client, client_uuid, permission_id)
    policy_ids = list(dict.fromkeys([*existing_policy_ids, policy_id]))

    scopes = client.get_client_authz_scopes(client_uuid)
    resources = client.get_client_authz_resources(client_uuid)
    scope_ids = [s["id"] for s in scopes if s["name"] in scope_names]
    resource_ids = [r["_id"] for r in resources if r["name"] in resource_names]

    payload = {
        "id": permission_id,
        "name": permission_name,
        "type": "scope",
        "logic": "POSITIVE",
        "decisionStrategy": decision_strategy,
        "scopes": scope_ids,
        "resources": resource_ids,
        "policies": policy_ids,
    }
    client.update_client_authz_scope_permission(
        payload=payload, client_id=client_uuid, scope_id=permission_id
    )


def _get_permission_policy_ids(client: KeycloakAdmin, client_uuid: str, permission_id: str) -> list[str]:
    realm = client.connection.realm_name
    url = (
        f"admin/realms/{realm}/clients/{client_uuid}/authz/resource-server/permission/scope/"
        f"{permission_id}/associatedPolicies"
    )
    data_raw = client.connection.raw_get(url)
    policies = json.loads(data_raw.text)
    return [policy.get("id") for policy in policies if policy.get("id")]


def _attach_policy_to_resource_permission(
    client: KeycloakAdmin,
    client_uuid: str,
    *,
    permission_name: str,
    policy_name: str,
    resource_names: list[str],
    decision_strategy: str = "UNANIMOUS",
    _dry_run: bool = False,
    authz_settings: dict | None = None,
) -> None:
    if _dry_run:
        if authz_settings is None:
            authz_settings = client.get_client_authz_settings(client_id=client_uuid)
        _preview_permission_update(
            authz_settings,
            permission_name=permission_name,
            permission_type="resource",
            policy_names=[policy_name],
            scope_names=[],
            resource_names=resource_names,
            decision_strategy=decision_strategy,
        )
        return

    permissions = client.get_client_authz_permissions(client_uuid)
    match = next((perm for perm in permissions if perm.get("name") == permission_name), None)
    if not match:
        raise ValueError(f"Permission '{permission_name}' not found.")

    permission_id = match["id"]
    policy_id = _get_policy_id(client, client_uuid, policy_name)
    if not policy_id:
        raise ValueError(f"Policy '{policy_name}' not found.")

    existing_policy_ids = _get_resource_permission_policy_ids(client, client_uuid, permission_id)
    policy_ids = list(dict.fromkeys([*existing_policy_ids, policy_id]))

    resources = client.get_client_authz_resources(client_uuid)
    resource_ids = [r["_id"] for r in resources if r["name"] in resource_names]

    payload = {
        "id": permission_id,
        "name": permission_name,
        "type": "resource",
        "logic": "POSITIVE",
        "decisionStrategy": decision_strategy,
        "resources": resource_ids,
        "scopes": [],
        "policies": policy_ids,
    }
    client.update_client_authz_resource_permission(
        payload=payload, client_id=client_uuid, resource_id=permission_id
    )


def _get_resource_permission_policy_ids(
    client: KeycloakAdmin, client_uuid: str, permission_id: str
) -> list[str]:
    realm = client.connection.realm_name
    url = (
        f"admin/realms/{realm}/clients/{client_uuid}/authz/resource-server/permission/resource/"
        f"{permission_id}/associatedPolicies"
    )
    data_raw = client.connection.raw_get(url)
    policies = json.loads(data_raw.text)
    return [policy.get("id") for policy in policies if policy.get("id")]


def _add_user_to_group(client: KeycloakAdmin, *, username: str, team: str, _dry_run: bool = False) -> None:
    group_name = _team_group_name(team)
    group_path = f"/{group_name}"
    group = client.get_group_by_path(group_path)
    if not group:
        raise ValueError(f"Group '{group_name}' not found.")

    users = client.get_users(query={"username": username})
    user = next((u for u in users if u.get("username") == username), None)
    if not user:
        raise ValueError(f"User '{username}' not found.")

    existing_groups = client.get_user_groups(user_id=user["id"])
    if any(g.get("id") == group["id"] for g in existing_groups):
        print(f"User '{username}' is already in group '{group_name}'.")
        return

    if _dry_run:
        print(f"Would add user '{username}' to group '{group_name}'.")
        return

    client.group_user_add(user_id=user["id"], group_id=group["id"])
