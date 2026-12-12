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

import logging
import warnings
from collections import defaultdict
from collections.abc import Callable, Mapping
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar
from urllib.parse import urlencode, urljoin, urlsplit

from fastapi import FastAPI

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX
from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import conf
from airflow.providers.microsoft.identity.auth_manager.constants import (
    CONF_CA_BUNDLE_PATH_KEY,
    CONF_CLIENT_ID_KEY,
    CONF_CLIENT_SECRET_KEY,
    CONF_DEFAULT_ROLE_KEY,
    CONF_ISSUER_KEY,
    CONF_JWKS_CACHE_TTL_SECONDS_KEY,
    CONF_LEEWAY_SECONDS_KEY,
    CONF_LOGOUT_FROM_IDP_KEY,
    CONF_REQUEST_TIMEOUT_SECONDS_KEY,
    CONF_RESOURCE_ROLE_MAPPING_KEY,
    CONF_ROLE_MAPPING_KEY,
    CONF_ROLES_CLAIMS_KEY,
    CONF_SCOPE_KEY,
    CONF_TEAM_ROLE_MAPPING_KEY,
    CONF_USERNAME_CLAIMS_KEY,
)
from airflow.providers.microsoft.identity.auth_manager.oidc import OidcClient
from airflow.providers.microsoft.identity.auth_manager.roles import (
    OidcAuthManagerRole,
    ResourceGrant,
    ResourceKind,
    filter_granted_ids,
    get_claim_values,
    get_grant_role,
    get_highest_grant_role,
    get_role_by_name,
    parse_resource_role_mapping,
    parse_role_mapping,
    parse_team_role_mapping,
    resolve_grant_groups,
    resolve_role,
    resolve_team_roles,
    resolve_username,
)
from airflow.providers.microsoft.identity.auth_manager.user import OidcAuthManagerUser
from airflow.providers.microsoft.identity.version_compat import AIRFLOW_V_3_2_PLUS

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod
    from airflow.api_fastapi.auth.managers.models.batch_apis import (
        IsAuthorizedConnectionRequest,
        IsAuthorizedDagRequest,
        IsAuthorizedPoolRequest,
        IsAuthorizedVariableRequest,
    )
    from airflow.api_fastapi.auth.managers.models.resource_details import (
        AccessView,
        AssetAliasDetails,
        AssetDetails,
        BackfillDetails,
        ConfigurationDetails,
        ConnectionDetails,
        DagAccessEntity,
        DagDetails,
        PoolDetails,
        TeamDetails,
        VariableDetails,
    )
    from airflow.api_fastapi.common.types import MenuItem

log = logging.getLogger(__name__)

# ``AccessView`` values readable by every role. Any other view, including views added in later
# Airflow versions, requires ``ADMIN``. Compared by value because older Airflow versions lack some
# members.
VIEWER_ACCESS_VIEW_NAMES = frozenset(
    {
        "CLUSTER_ACTIVITY",
        "DOCS",
        "IMPORT_ERRORS",
        "JOBS",
        "PLUGINS",
        "PROVIDERS",
        "TRIGGERS",
        "WEBSITE",
    }
)

# Lowest role required on a resource of each kind, to read it (``GET``) and for any other method.
RESOURCE_MIN_ROLES: dict[ResourceKind, tuple[OidcAuthManagerRole, OidcAuthManagerRole]] = {
    ResourceKind.DAGS: (OidcAuthManagerRole.VIEWER, OidcAuthManagerRole.USER),
    ResourceKind.CONNECTIONS: (OidcAuthManagerRole.OP, OidcAuthManagerRole.OP),
    ResourceKind.VARIABLES: (OidcAuthManagerRole.OP, OidcAuthManagerRole.OP),
    ResourceKind.POOLS: (OidcAuthManagerRole.VIEWER, OidcAuthManagerRole.OP),
}

# Attribute of the resource details of each kind that holds the ID matched by grants.
RESOURCE_ID_ATTRIBUTES: dict[ResourceKind, str] = {
    ResourceKind.DAGS: "id",
    ResourceKind.CONNECTIONS: "conn_id",
    ResourceKind.VARIABLES: "key",
    ResourceKind.POOLS: "name",
}

# Menu items not listed here are shown to every role. Keyed by ``MenuItem`` value because older
# Airflow versions lack some members.
MENU_ITEM_MIN_ROLES: dict[str, OidcAuthManagerRole] = {
    "Connections": OidcAuthManagerRole.OP,
    "Variables": OidcAuthManagerRole.OP,
}

# Menu items of the pages that grants of each kind give access to, keyed by ``MenuItem`` value because
# older Airflow versions lack some members.
GRANT_MENU_ITEMS: dict[ResourceKind, frozenset[str]] = {
    ResourceKind.DAGS: frozenset(
        {"Audit Log", "Dag Bundles", "Dags", "Deadlines", "Required Actions", "XComs"}
    ),
    ResourceKind.CONNECTIONS: frozenset({"Connections"}),
    ResourceKind.VARIABLES: frozenset({"Variables"}),
    ResourceKind.POOLS: frozenset({"Pools"}),
}

# Menu items of views that ``is_authorized_view`` opens to every user (see ``VIEWER_ACCESS_VIEW_NAMES``).
OPEN_MENU_ITEMS = frozenset({"Docs", "Jobs", "Plugins", "Providers"})


def _get_team_name(details: Any) -> str | None:
    # ``team_name`` is missing from resource details in older Airflow versions.
    return getattr(details, "team_name", None)


class OidcAuthManager(BaseAuthManager[OidcAuthManagerUser]):
    """
    OpenID Connect auth manager.

    Users log in with the OpenID Connect authorization code flow. Their Airflow roles, global and per
    team, are resolved once at login from the group or role claims of the ID token and stored in the
    Airflow token, so authorization does not call the identity provider.

    Subclasses adapt it to an identity provider by overriding the class attributes below,
    :meth:`normalize_username`, :meth:`is_logout_from_idp_enabled` and the client they create in
    ``_create_oidc_client``.
    """

    #: Configuration section of the auth manager.
    conf_section: ClassVar[str] = "oidc_auth_manager"
    #: Prefix of the names of the cookies set by the login routes, besides the Airflow token.
    cookie_prefix: ClassVar[str] = "_oidc"
    #: Values used when ``scope``, ``username_claims`` or ``roles_claims`` is not set.
    default_scope: ClassVar[str] = "openid profile email"
    default_username_claims: ClassVar[str] = "preferred_username,email,sub"
    default_roles_claims: ClassVar[str] = "roles,groups"

    @property
    def auth_request_cookie_name(self) -> str:
        """Return the name of the cookie holding the pending authorization request."""
        return f"{self.cookie_prefix}_auth_request"

    @property
    def id_token_cookie_name(self) -> str:
        """Return the name of the cookie holding the ID token, sent back at logout."""
        return f"{self.cookie_prefix}_id_token"

    def _get_list_option(self, key: str, fallback: str) -> list[str]:
        raw = conf.get(self.conf_section, key, fallback=fallback) or ""
        return [item.strip() for item in raw.split(",") if item.strip()]

    def init(self) -> None:
        self._validate_config()
        super().init()

    def _validate_config(self) -> None:
        """
        Check the configuration without contacting the identity provider.

        The API server can thus start while the identity provider is down.

        :meta private:
        """
        for key in (CONF_ISSUER_KEY, CONF_CLIENT_ID_KEY):
            if not conf.get(self.conf_section, key, fallback=None):
                raise ValueError(f"[{self.conf_section}] {key} must be set")
        has_team_roles = bool(conf.get(self.conf_section, CONF_TEAM_ROLE_MAPPING_KEY, fallback=""))
        if has_team_roles and not conf.getboolean("core", "multi_team", fallback=False):
            raise ValueError(
                f"[{self.conf_section}] {CONF_TEAM_ROLE_MAPPING_KEY} requires [core] multi_team to be enabled"
            )
        if not any(
            conf.get(self.conf_section, key, fallback=None)
            for key in (CONF_ROLE_MAPPING_KEY, CONF_TEAM_ROLE_MAPPING_KEY, CONF_RESOURCE_ROLE_MAPPING_KEY)
        ):
            raise ValueError(
                f"[{self.conf_section}] {CONF_ROLE_MAPPING_KEY}, {CONF_TEAM_ROLE_MAPPING_KEY} or "
                f"{CONF_RESOURCE_ROLE_MAPPING_KEY} must be set"
            )
        if urlsplit(conf.get(self.conf_section, CONF_ISSUER_KEY)).scheme != "https":
            raise ValueError(f"[{self.conf_section}] {CONF_ISSUER_KEY} must be an https URL")
        if not self._get_list_option(CONF_USERNAME_CLAIMS_KEY, self.default_username_claims):
            raise ValueError(f"[{self.conf_section}] {CONF_USERNAME_CLAIMS_KEY} must not be empty")
        # Parsing the role options here makes the API server fail at start-up on an invalid value
        # rather than at the first login.
        self.get_role_mapping()
        self.get_team_role_mapping()
        self.get_resource_role_mapping()
        self.get_default_role()

    def _get_oidc_client_kwargs(self) -> dict[str, Any]:
        """
        Return the arguments of the OpenID Connect client read from the options common to all subclasses.

        :meta private:
        """
        section = self.conf_section
        return {
            "issuer": conf.get(section, CONF_ISSUER_KEY),
            "client_id": conf.get(section, CONF_CLIENT_ID_KEY),
            "client_secret": conf.get(section, CONF_CLIENT_SECRET_KEY, fallback=None),
            "scope": conf.get(section, CONF_SCOPE_KEY, fallback=self.default_scope) or self.default_scope,
            "leeway_seconds": conf.getint(section, CONF_LEEWAY_SECONDS_KEY, fallback=30),
            "ca_bundle_path": conf.get(section, CONF_CA_BUNDLE_PATH_KEY, fallback=None),
            "request_timeout_seconds": conf.getint(section, CONF_REQUEST_TIMEOUT_SECONDS_KEY, fallback=10),
            "jwks_cache_ttl_seconds": conf.getint(section, CONF_JWKS_CACHE_TTL_SECONDS_KEY, fallback=300),
        }

    def _create_oidc_client(self) -> OidcClient:
        """
        Create the OpenID Connect client; subclasses return a client adapted to their identity provider.

        :meta private:
        """
        return OidcClient(**self._get_oidc_client_kwargs())

    @cached_property
    def _oidc_client(self) -> OidcClient:
        return self._create_oidc_client()

    @cached_property
    def _role_mapping(self) -> dict[str, OidcAuthManagerRole]:
        raw = conf.get(self.conf_section, CONF_ROLE_MAPPING_KEY, fallback="") or ""
        return parse_role_mapping(raw) if raw else {}

    @cached_property
    def _team_role_mapping(self) -> dict[str, tuple[str, OidcAuthManagerRole]]:
        raw = conf.get(self.conf_section, CONF_TEAM_ROLE_MAPPING_KEY, fallback="") or ""
        return parse_team_role_mapping(raw) if raw else {}

    @cached_property
    def _resource_role_mapping(self) -> dict[str, list[ResourceGrant]]:
        raw = conf.get(self.conf_section, CONF_RESOURCE_ROLE_MAPPING_KEY, fallback="") or ""
        if not raw:
            return {}
        mapping = parse_resource_role_mapping(
            raw, multi_team=conf.getboolean("core", "multi_team", fallback=False)
        )
        # Before Airflow 3.2.0, core does not filter lists of connections, variables and pools per
        # resource, and does not check every resource and team written by bulk and ``PATCH`` requests.
        if not AIRFLOW_V_3_2_PLUS and any(
            grant.kind != ResourceKind.DAGS for grants in mapping.values() for grant in grants
        ):
            raise ValueError(
                f"[{self.conf_section}] {CONF_RESOURCE_ROLE_MAPPING_KEY} grants on connections, variables or "
                "pools require Airflow 3.2.0 or later"
            )
        return mapping

    @cached_property
    def _default_role(self) -> OidcAuthManagerRole | None:
        default_role = conf.get(self.conf_section, CONF_DEFAULT_ROLE_KEY, fallback="")
        return get_role_by_name(default_role) if default_role else None

    def get_oidc_client(self) -> OidcClient:
        """Return the OpenID Connect client used to talk to the identity provider."""
        return self._oidc_client

    def get_role_mapping(self) -> dict[str, OidcAuthManagerRole]:
        """Return the mapping of case-folded group or role claim values to Airflow roles."""
        return self._role_mapping

    def get_team_role_mapping(self) -> dict[str, tuple[str, OidcAuthManagerRole]]:
        """Return the mapping of case-folded group or role claim values to ``(team, role)`` tuples."""
        return self._team_role_mapping

    def get_resource_role_mapping(self) -> dict[str, list[ResourceGrant]]:
        """Return the mapping of case-folded group or role claim values to their resource grants."""
        return self._resource_role_mapping

    def get_default_role(self) -> OidcAuthManagerRole | None:
        """Return the role of users whose claims do not match the role mapping, if any."""
        return self._default_role

    def normalize_username(self, username: str) -> str:
        """
        Return the Airflow user name for a user name read from the claims.

        :param username: value of the first user name claim, stripped of blanks
        """
        return username

    def is_logout_from_idp_enabled(self) -> bool:
        """Return whether logging out of Airflow also ends the single sign-on session of the identity provider."""
        return conf.getboolean(self.conf_section, CONF_LOGOUT_FROM_IDP_KEY, fallback=True)

    def get_user_from_claims(self, claims: Mapping[str, Any]) -> OidcAuthManagerUser:
        """
        Build the Airflow user from validated token claims.

        :param claims: claims of the validated tokens
        :raises OidcAuthenticationError: if no user name claim is present
        :raises PermissionError: if the user is not mapped to any Airflow role
        """
        username = resolve_username(
            claims,
            self._get_list_option(CONF_USERNAME_CLAIMS_KEY, self.default_username_claims),
            normalize=self.normalize_username,
        )
        values = get_claim_values(
            claims, self._get_list_option(CONF_ROLES_CLAIMS_KEY, self.default_roles_claims)
        )
        role = resolve_role(values, self.get_role_mapping(), self.get_default_role())
        teams = resolve_team_roles(values, self.get_team_role_mapping())
        grant_groups = resolve_grant_groups(values, self.get_resource_role_mapping())
        if role is None and not teams and not grant_groups:
            # Logged so that a renamed or missing group in the identity provider can be diagnosed.
            log.info("User %s has no Airflow role; unmapped claim values: %s", username, values)
            raise PermissionError(f"User {username} is not mapped to an Airflow role")
        return OidcAuthManagerUser(
            user_id=username,
            name=self._get_display_name(claims, username),
            role=role,
            teams=teams,
            grant_groups=grant_groups,
        )

    @staticmethod
    def _get_display_name(claims: Mapping[str, Any], username: str) -> str:
        name = claims.get("name")
        if isinstance(name, str) and name.strip():
            return name.strip()
        parts = [claims.get("given_name"), claims.get("family_name")]
        full_name = " ".join(part.strip() for part in parts if isinstance(part, str) and part.strip())
        return full_name or username

    def deserialize_user(self, token: dict[str, Any]) -> OidcAuthManagerUser:
        role = token["role"]
        return OidcAuthManagerUser(
            user_id=token["sub"],
            name=token["name"],
            role=OidcAuthManagerRole[role] if role is not None else None,
            # Ignored once multi-team is turned off, so tokens issued before keep no team access.
            teams={team: OidcAuthManagerRole[name] for team, name in token.get("teams", {}).items()}
            if conf.getboolean("core", "multi_team", fallback=False)
            else {},
            grant_groups=list(token.get("grant_groups", [])),
        )

    def serialize_user(self, user: OidcAuthManagerUser) -> dict[str, Any]:
        return {
            "sub": user.user_id,
            "name": user.name,
            "role": user.role.name if user.role is not None else None,
            "teams": {team: role.name for team, role in user.teams.items()},
            "grant_groups": user.grant_groups,
        }

    def get_url_login(self, **kwargs) -> str:
        url = urljoin(conf.get("api", "base_url", fallback="/"), f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login")
        if next_url := kwargs.get("next_url"):
            url = f"{url}?{urlencode({'next': next_url})}"
        return url

    def get_url_logout(self) -> str | None:
        return urljoin(conf.get("api", "base_url", fallback="/"), f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout")

    def is_authorized_configuration(
        self,
        *,
        method: ResourceMethod,
        user: OidcAuthManagerUser,
        details: ConfigurationDetails | None = None,
    ) -> bool:
        return self._is_authorized(
            method=method, user=user, read_role=OidcAuthManagerRole.VIEWER, write_role=OidcAuthManagerRole.OP
        )

    def is_authorized_connection(
        self,
        *,
        method: ResourceMethod,
        user: OidcAuthManagerUser,
        details: ConnectionDetails | None = None,
    ) -> bool:
        read_role, write_role = RESOURCE_MIN_ROLES[ResourceKind.CONNECTIONS]
        return self._is_authorized(
            method=method,
            user=user,
            read_role=read_role,
            write_role=write_role,
            team_name=_get_team_name(details),
            any_team=method == "GET" and (details is None or details.conn_id is None),
            grant_role=self._get_grant_role(
                user,
                ResourceKind.CONNECTIONS,
                method=method,
                resource_id=details.conn_id if details is not None else None,
                team_name=_get_team_name(details),
            ),
        )

    def is_authorized_dag(
        self,
        *,
        method: ResourceMethod,
        user: OidcAuthManagerUser,
        access_entity: DagAccessEntity | None = None,
        details: DagDetails | None = None,
    ) -> bool:
        team_name = _get_team_name(details)
        dag_id = details.id if details is not None else None
        grant_role = self._get_grant_role(
            user, ResourceKind.DAGS, method=method, resource_id=dag_id, team_name=team_name
        )
        if dag_id is None:
            roles = [self._get_highest_role(user), grant_role]
        else:
            roles = [self._get_role(user, team_name), grant_role]
        role = max((r for r in roles if r is not None), default=None)
        return role is not None and role >= self._get_required_role(ResourceKind.DAGS, method)

    def is_authorized_backfill(
        self, *, method: ResourceMethod, user: OidcAuthManagerUser, details: BackfillDetails | None = None
    ) -> bool:
        # Abstract in Airflow < 3.2.0 only. Method can be removed once the min Airflow version is >= 3.2.0.
        warnings.warn(
            "Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return self.is_authorized_dag(method=method, user=user)

    def is_authorized_asset(
        self, *, method: ResourceMethod, user: OidcAuthManagerUser, details: AssetDetails | None = None
    ) -> bool:
        return self._is_authorized(
            method=method, user=user, read_role=OidcAuthManagerRole.VIEWER, write_role=OidcAuthManagerRole.OP
        )

    def is_authorized_asset_alias(
        self,
        *,
        method: ResourceMethod,
        user: OidcAuthManagerUser,
        details: AssetAliasDetails | None = None,
    ) -> bool:
        return self._is_authorized(
            method=method, user=user, read_role=OidcAuthManagerRole.VIEWER, write_role=OidcAuthManagerRole.OP
        )

    def is_authorized_pool(
        self, *, method: ResourceMethod, user: OidcAuthManagerUser, details: PoolDetails | None = None
    ) -> bool:
        read_role, write_role = RESOURCE_MIN_ROLES[ResourceKind.POOLS]
        return self._is_authorized(
            method=method,
            user=user,
            read_role=read_role,
            write_role=write_role,
            team_name=_get_team_name(details),
            grant_role=self._get_grant_role(
                user,
                ResourceKind.POOLS,
                method=method,
                resource_id=details.name if details is not None else None,
                team_name=_get_team_name(details),
            ),
        )

    def is_authorized_team(
        self, *, method: ResourceMethod, user: OidcAuthManagerUser, details: TeamDetails | None = None
    ) -> bool:
        if details is None:
            return False
        return self._is_authorized(
            method=method,
            user=user,
            read_role=OidcAuthManagerRole.VIEWER,
            write_role=OidcAuthManagerRole.OP,
            team_name=details.name,
        )

    def is_authorized_variable(
        self, *, method: ResourceMethod, user: OidcAuthManagerUser, details: VariableDetails | None = None
    ) -> bool:
        read_role, write_role = RESOURCE_MIN_ROLES[ResourceKind.VARIABLES]
        return self._is_authorized(
            method=method,
            user=user,
            read_role=read_role,
            write_role=write_role,
            team_name=_get_team_name(details),
            any_team=method == "GET" and (details is None or details.key is None),
            grant_role=self._get_grant_role(
                user,
                ResourceKind.VARIABLES,
                method=method,
                resource_id=details.key if details is not None else None,
                team_name=_get_team_name(details),
            ),
        )

    def is_authorized_view(
        self, *, access_view: AccessView, user: OidcAuthManagerUser, team_name: str | None = None
    ) -> bool:
        return access_view.value in VIEWER_ACCESS_VIEW_NAMES or user.role == OidcAuthManagerRole.ADMIN

    def is_authorized_custom_view(
        self, *, method: ResourceMethod | str, resource_name: str, user: OidcAuthManagerUser
    ) -> bool:
        # ``method`` can be any action defined by a plugin, which may change state. Plugins are not
        # scoped to a team: any role can read them, only a global role can change state.
        return self._is_authorized(
            method=method,
            user=user,
            read_role=OidcAuthManagerRole.VIEWER,
            write_role=OidcAuthManagerRole.OP,
            any_team=method == "GET",
        )

    def filter_authorized_menu_items(
        self, menu_items: list[MenuItem], *, user: OidcAuthManagerUser
    ) -> list[MenuItem]:
        role = self._get_highest_role(user)
        mapping = self.get_resource_role_mapping()
        # Grants only add the menu items of the pages of their kind, which the API lets them use.
        granted = {
            item
            for kind, items in GRANT_MENU_ITEMS.items()
            if get_highest_grant_role(user.grant_groups, mapping, kind) is not None
            for item in items
        }
        if granted:
            granted |= OPEN_MENU_ITEMS
        return [
            menu_item
            for menu_item in menu_items
            if (
                role is not None
                and role >= MENU_ITEM_MIN_ROLES.get(menu_item.value, OidcAuthManagerRole.VIEWER)
            )
            or menu_item.value in granted
        ]

    def batch_is_authorized_connection(
        self, requests: Sequence[IsAuthorizedConnectionRequest], *, user: OidcAuthManagerUser
    ) -> bool:
        return self._batch_is_authorized(
            ResourceKind.CONNECTIONS,
            requests,
            user=user,
            is_authorized=lambda request: self.is_authorized_connection(
                method=request["method"], details=request.get("details"), user=user
            ),
        )

    def batch_is_authorized_dag(
        self, requests: Sequence[IsAuthorizedDagRequest], *, user: OidcAuthManagerUser
    ) -> bool:
        return self._batch_is_authorized(
            ResourceKind.DAGS,
            requests,
            user=user,
            is_authorized=lambda request: self.is_authorized_dag(
                method=request["method"],
                access_entity=request.get("access_entity"),
                details=request.get("details"),
                user=user,
            ),
        )

    def batch_is_authorized_pool(
        self, requests: Sequence[IsAuthorizedPoolRequest], *, user: OidcAuthManagerUser
    ) -> bool:
        return self._batch_is_authorized(
            ResourceKind.POOLS,
            requests,
            user=user,
            is_authorized=lambda request: self.is_authorized_pool(
                method=request["method"], details=request.get("details"), user=user
            ),
        )

    def batch_is_authorized_variable(
        self, requests: Sequence[IsAuthorizedVariableRequest], *, user: OidcAuthManagerUser
    ) -> bool:
        return self._batch_is_authorized(
            ResourceKind.VARIABLES,
            requests,
            user=user,
            is_authorized=lambda request: self.is_authorized_variable(
                method=request["method"], details=request.get("details"), user=user
            ),
        )

    def filter_authorized_connections(
        self,
        *,
        conn_ids: set[str],
        user: OidcAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        required_role = self._get_required_role(ResourceKind.CONNECTIONS, method)
        return self._filter_authorized(
            ResourceKind.CONNECTIONS, conn_ids, user=user, required_role=required_role, team_name=team_name
        )

    def filter_authorized_dag_ids(
        self,
        *,
        dag_ids: set[str],
        user: OidcAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        # The default implementation starts a thread pool, of no use for checks that make no call.
        required_role = self._get_required_role(ResourceKind.DAGS, method)
        return self._filter_authorized(
            ResourceKind.DAGS, dag_ids, user=user, required_role=required_role, team_name=team_name
        )

    def filter_authorized_pools(
        self,
        *,
        pool_names: set[str],
        user: OidcAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        required_role = self._get_required_role(ResourceKind.POOLS, method)
        return self._filter_authorized(
            ResourceKind.POOLS, pool_names, user=user, required_role=required_role, team_name=team_name
        )

    def filter_authorized_variables(
        self,
        *,
        variable_keys: set[str],
        user: OidcAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        required_role = self._get_required_role(ResourceKind.VARIABLES, method)
        return self._filter_authorized(
            ResourceKind.VARIABLES, variable_keys, user=user, required_role=required_role, team_name=team_name
        )

    def get_fastapi_app(self) -> FastAPI | None:
        from airflow.providers.microsoft.identity.auth_manager.routes.login import login_router

        app = FastAPI(
            title="OpenID Connect auth manager sub application",
            description=(
                "This is the OpenID Connect auth manager fastapi sub application. This API is only "
                "available if the auth manager used in the Airflow environment is the OpenID Connect auth "
                "manager or one based on it. This sub application provides login routes."
            ),
        )
        app.include_router(login_router)
        return app

    def _get_teams(self) -> set[str]:
        grant_teams = {
            grant.team
            for grants in self.get_resource_role_mapping().values()
            for grant in grants
            if grant.team
        }
        return {team for team, _ in self.get_team_role_mapping().values()} | grant_teams

    @staticmethod
    def _get_role(user: OidcAuthManagerUser, team_name: str | None) -> OidcAuthManagerRole | None:
        """
        Return the role of the user on a resource of the given team, or on a resource of no team.

        A global ``ADMIN`` has every right. Other global roles do not apply to team resources. Members
        of a team without a global role can read resources of no team.

        :meta private:
        """
        if user.role == OidcAuthManagerRole.ADMIN:
            return user.role
        if team_name:
            return user.teams.get(team_name)
        if user.role is not None:
            return user.role
        return OidcAuthManagerRole.VIEWER if user.teams else None

    @staticmethod
    def _get_highest_role(user: OidcAuthManagerUser) -> OidcAuthManagerRole | None:
        """
        Return the highest role of the user, global or in a team.

        :meta private:
        """
        roles = [role for role in (user.role, *user.teams.values()) if role is not None]
        return max(roles) if roles else None

    @staticmethod
    def _get_required_role(kind: ResourceKind, method: ResourceMethod) -> OidcAuthManagerRole:
        read_role, write_role = RESOURCE_MIN_ROLES[kind]
        return read_role if method == "GET" else write_role

    def _filter_authorized(
        self,
        kind: ResourceKind,
        resource_ids: Collection[str],
        *,
        user: OidcAuthManagerUser,
        required_role: OidcAuthManagerRole,
        team_name: str | None,
    ) -> set[str]:
        """
        Return the resources of one kind and one team on which the user has at least a role.

        Same answer as the ``is_authorized_*`` method of the kind for each resource, but the role of the
        user in the team and the grants that apply are resolved once for all resources.

        :meta private:
        """
        role = self._get_role(user, team_name)
        if role is not None and role >= required_role:
            return set(resource_ids)
        return filter_granted_ids(
            user.grant_groups,
            self.get_resource_role_mapping(),
            kind,
            resource_ids,
            team_name,
            required_role,
        )

    def _batch_is_authorized(
        self,
        kind: ResourceKind,
        requests: Sequence[Any],
        *,
        user: OidcAuthManagerUser,
        is_authorized: Callable[[Any], bool],
    ) -> bool:
        """
        Return whether every request of a batch on resources of one kind is authorized.

        Requests naming a resource are grouped by required role and team and checked in one pass per
        group. The others go through ``is_authorized``, the check of a single request.

        :meta private:
        """
        id_attribute = RESOURCE_ID_ATTRIBUTES[kind]
        ids_by_scope: dict[tuple[OidcAuthManagerRole, str | None], set[str]] = defaultdict(set)
        for request in requests:
            details = request.get("details")
            resource_id = getattr(details, id_attribute, None)
            if resource_id is None:
                if not is_authorized(request):
                    return False
            else:
                required_role = self._get_required_role(kind, request["method"])
                ids_by_scope[required_role, _get_team_name(details)].add(resource_id)
        return all(
            len(
                self._filter_authorized(
                    kind, resource_ids, user=user, required_role=required_role, team_name=team_name
                )
            )
            == len(resource_ids)
            for (required_role, team_name), resource_ids in ids_by_scope.items()
        )

    def _get_grant_role(
        self,
        user: OidcAuthManagerUser,
        kind: ResourceKind,
        *,
        method: ResourceMethod,
        resource_id: str | None,
        team_name: str | None,
    ) -> OidcAuthManagerRole | None:
        """
        Return the highest role the user's grants of a kind give for a check, if any.

        A check naming no resource only counts grants for ``GET``: core filters the listed resources one
        by one afterwards. Writes naming no resource (creation from a request body, bulk changes before
        Airflow 3.1, backfills before 3.1.8) are not checked again per resource by every supported Airflow
        version, so grants never authorize them.

        :meta private:
        """
        mapping = self.get_resource_role_mapping()
        if resource_id is not None:
            return get_grant_role(user.grant_groups, mapping, kind, resource_id, team_name)
        if method == "GET":
            return get_highest_grant_role(user.grant_groups, mapping, kind)
        return None

    def _is_authorized(
        self,
        *,
        method: ResourceMethod | str,
        user: OidcAuthManagerUser,
        read_role: OidcAuthManagerRole,
        write_role: OidcAuthManagerRole,
        team_name: str | None = None,
        any_team: bool = False,
        grant_role: OidcAuthManagerRole | None = None,
    ) -> bool:
        """
        Return whether the user's role on the resource grants the method.

        :param method: the method to perform
        :param user: the user performing the action
        :param read_role: minimal role required for ``GET``
        :param write_role: minimal role required for any other method
        :param team_name: team of the resource, if any
        :param any_team: whether the check covers resources of any team, filtered per team by core
            afterwards, in which case the highest role of the user applies
        :param grant_role: highest role the user's grants give for the check, if any, added to the role
            of the user
        :meta private:
        """
        role = self._get_highest_role(user) if any_team and not team_name else self._get_role(user, team_name)
        role = max((r for r in (role, grant_role) if r is not None), default=None)
        return role is not None and role >= (read_role if method == "GET" else write_role)
