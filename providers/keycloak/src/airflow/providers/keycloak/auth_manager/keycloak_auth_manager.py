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

import base64
import json
import logging
import time
import warnings
from base64 import urlsafe_b64decode
from collections.abc import Callable, Collection, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlencode, urljoin

import requests
from fastapi import FastAPI
from jwt import InvalidTokenError
from keycloak import KeycloakOpenID
from keycloak.exceptions import KeycloakError, KeycloakPostError
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX
from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.api_fastapi.auth.managers.models.resource_details import (
    ConnectionDetails,
    DagDetails,
    PoolDetails,
    VariableDetails,
)
from airflow.exceptions import AirflowProviderDeprecationWarning

try:
    from airflow.api_fastapi.auth.managers.base_auth_manager import ExtendedResourceMethod
except ImportError:
    from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod as ExtendedResourceMethod

from airflow.api_fastapi.common.types import MenuItem

try:
    from airflow.api_fastapi.common.types import CliLoginMethods
except ImportError:
    # Airflow versions without CLI login discovery never call ``get_cli_login_methods``.
    CliLoginMethods = None  # type: ignore[assignment,misc]
from airflow.cli.cli_config import CLICommand
from airflow.providers.common.compat.sdk import conf
from airflow.providers.keycloak.auth_manager.cache import single_flight
from airflow.providers.keycloak.auth_manager.constants import (
    CONF_CLI_AUTHORIZATION_CODE_ENABLED_KEY,
    CONF_CLI_DEVICE_CODE_ENABLED_KEY,
    CONF_CLIENT_ID_KEY,
    CONF_CLIENT_SECRET_KEY,
    CONF_REALM_KEY,
    CONF_REQUESTS_POOL_SIZE_KEY,
    CONF_REQUESTS_RETRIES_KEY,
    CONF_SECTION_NAME,
    CONF_SERVER_URL_KEY,
    CONF_TEAM_LEVEL_AUTHORIZATION_KEY,
    DEVICE_CODE_GRANT_TYPE,
)
from airflow.providers.keycloak.auth_manager.exceptions import (
    KeycloakAuthorizationRequestError,
    KeycloakUnexpectedResponseError,
    is_keycloak_outage,
)
from airflow.providers.keycloak.auth_manager.resources import KeycloakResource
from airflow.providers.keycloak.auth_manager.user import KeycloakAuthManagerUser
from airflow.providers.keycloak.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from starlette.middleware import _MiddlewareFactory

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
        DagAccessEntity,
        TeamDetails,
    )
    from airflow.cli.cli_config import CLICommand

log = logging.getLogger(__name__)

# Keycloak policies can match the claims pushed with each authorization request by these names, so
# do not rename them. They are documented in ``auth-manager/manage/permissions.rst``.
RESOURCE_ID_ATTRIBUTE_NAME = "resource_id"
DAG_ENTITY_ATTRIBUTE_NAME = "dag_entity"

# ``AccessView`` values showing records beyond the Dags a caller can read. They are checked against
# ``AdminView``, which the CLI grants to ``Admin`` and ``SuperAdmin`` without teams and to ``SuperAdmin``
# only with teams (``AdminView:<team>`` also to the team's ``Admin``). Compared by value because older
# Airflow versions lack some members.
ADMIN_ACCESS_VIEW_NAMES = frozenset({"AUDIT_LOGS_ALL", "DAG_BUNDLES", "IMPORT_ERRORS_ALL", "REPARSE_ALL"})
# ``AccessView`` values among the above that are checked against ``OpView``, which the CLI grants from
# ``Op`` up. In multi-team mode, only a team's records are checked there, on ``OpView:<team>``. The
# others stay on ``AdminView``.
OP_ACCESS_VIEW_NAMES = frozenset({"DAG_BUNDLES"})


TEAM_SCOPED_RESOURCES = frozenset(
    {
        KeycloakResource.ADMIN_VIEW,
        KeycloakResource.CONNECTION,
        KeycloakResource.DAG,
        KeycloakResource.OP_VIEW,
        KeycloakResource.POOL,
        KeycloakResource.TEAM,
        KeycloakResource.VARIABLE,
    }
)


def is_cli_authorization_code_enabled() -> bool:
    return conf.getboolean(CONF_SECTION_NAME, CONF_CLI_AUTHORIZATION_CODE_ENABLED_KEY, fallback=False)


def is_cli_device_code_enabled() -> bool:
    return conf.getboolean(CONF_SECTION_NAME, CONF_CLI_DEVICE_CODE_ENABLED_KEY, fallback=False)


class KeycloakAuthManager(BaseAuthManager[KeycloakAuthManagerUser]):
    """
    Keycloak auth manager.

    Leverages Keycloak to perform authentication and authorization in Airflow.
    """

    def __init__(self):
        super().__init__()
        self._http_session = None

    @property
    def http_session(self) -> requests.Session:
        """Lazy-initialize and return the requests session with connection pooling."""
        if self._http_session is not None:
            return self._http_session

        self._http_session = requests.Session()

        pool_size = conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
        retry_total = conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_RETRIES_KEY, fallback=3)

        retry_strategy = Retry(
            total=retry_total,
            backoff_factor=0.1,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS", "POST"],
        )

        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size, max_retries=retry_strategy)

        self._http_session.mount("https://", adapter)
        self._http_session.mount("http://", adapter)

        return self._http_session

    def deserialize_user(self, token: dict[str, Any]) -> KeycloakAuthManagerUser:
        return KeycloakAuthManagerUser(
            user_id=token["user_id"],
            name=token["name"],
            access_token=token.get("access_token", ""),
            refresh_token=token.get("refresh_token"),
        )

    def serialize_user(self, user: KeycloakAuthManagerUser) -> dict[str, Any]:
        if AIRFLOW_V_3_3_PLUS:
            # Omit Keycloak JWTs from claims, they are stored in separate cookies.
            # That keeps the browser session cookie under the 4096 byte limit. Tokens
            # minted for API clients are never stored in a cookie and keep the JWTs in
            # their claims instead -- see ``generate_api_jwt``.
            return {
                "user_id": user.get_id(),
                "name": user.get_name(),
            }
        return {
            "user_id": user.get_id(),
            "name": user.get_name(),
            "access_token": user.access_token,
            "refresh_token": user.refresh_token,
        }

    def generate_api_jwt(
        self,
        user: KeycloakAuthManagerUser,
        *,
        expiration_time_in_seconds: int = conf.getint("api_auth", "jwt_expiration_time"),
    ) -> str:
        """
        Return a JWT for a client that authenticates with the ``Authorization`` header.

        Such a client sends no cookies, so the Keycloak tokens have to travel in the
        claims for the request to be authorized.

        :param user: the user to generate the token for
        :param expiration_time_in_seconds: expiration time in seconds of the token
        """
        return self._get_token_signer(expiration_time_in_seconds=expiration_time_in_seconds).generate(
            {
                # Build on serialize_user so an API token cannot silently miss a claim
                # that the browser flow gained; only the Keycloak JWTs differ.
                **self.serialize_user(user),
                "access_token": user.access_token,
                "refresh_token": user.refresh_token,
            }
        )

    async def get_user_from_token(self, token: str, *, should_return_user: bool = False):
        """
        Get the user from the Airflow and Keycloak Tokens.

        :param token: Airflow JWT
        :param should_return_user: Flag to prevent JWTRefreshMiddleware from returning an incomplete KeycloakAuthManagerUser model.
        """
        user = cast("KeycloakAuthManagerUser", await super().get_user_from_token(token))
        if should_return_user:
            # For Airflow v3.3.0+ the access_token and refresh_token are
            # added to the user from the request cookies by
            # KeycloakJWTMiddleware.refresh_user().
            return user
        # For Airflow v3.2.0- The Keycloak JWTs are included as claims on the Airflow JWT.
        # For Airflow v3.3.0+ A browser token does not carry them and can
        # only be completed by KeycloakJWTMiddleware from the cookies.
        # Return None rather than raise: the core JWTRefreshMiddleware
        # resolves this token on every request without the cookies, and
        # an exception there would end every browser session.
        return user if user.access_token else None

    def get_url_login(self, **kwargs) -> str:
        base_url = conf.get("api", "base_url", fallback="/")
        login_url = urljoin(base_url, f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login")
        if next_url := kwargs.get("next_url"):
            return f"{login_url}?{urlencode({'next': next_url})}"
        return login_url

    def get_url_logout(self) -> str | None:
        base_url = conf.get("api", "base_url", fallback="/")
        return urljoin(base_url, f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout")

    def get_cli_login_methods(self) -> CliLoginMethods:
        token_endpoint = f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli"
        methods = CliLoginMethods(
            grant_types_supported=["password", "refresh_token"], token_endpoint=token_endpoint
        )
        if is_cli_authorization_code_enabled():
            methods.grant_types_supported.append("authorization_code")
            methods.code_challenge_methods_supported = ["S256"]
            methods.authorization_endpoint = f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/cli"
        if is_cli_device_code_enabled():
            methods.grant_types_supported.append(DEVICE_CODE_GRANT_TYPE)
            methods.device_authorization_endpoint = f"{token_endpoint}/device"
        return methods

    def refresh_user(self, *, user: KeycloakAuthManagerUser | None) -> KeycloakAuthManagerUser | None:
        # According to RFC6749 section 4.4.3, a refresh token should not be included when using
        # the Service accounts/client_credentials flow.
        # We check whether the user has a refresh token; if not, we assume it's a service account
        # and return None.
        if not user or not user.refresh_token:
            return None

        if self._token_expired(user.access_token):
            tokens = self.refresh_tokens(user=user)

            if tokens:
                user.refresh_token = tokens["refresh_token"]
                user.access_token = tokens["access_token"]
                return user

        return None

    def refresh_tokens(self, *, user: KeycloakAuthManagerUser) -> dict[str, str]:
        if not user.refresh_token:
            # It is a service account. It used the client credentials flow and no refresh token is issued.
            return {}

        try:
            log.debug("Refreshing the token")
            client = self.get_keycloak_client()
            return client.refresh_token(user.refresh_token)
        except KeycloakPostError as exc:
            try:
                from airflow.api_fastapi.auth.managers.exceptions import (
                    AuthManagerRefreshTokenExpiredException,
                )
            except ImportError:
                return {}
            else:
                raise AuthManagerRefreshTokenExpiredException(exc)

    def is_authorized_configuration(
        self,
        *,
        method: ResourceMethod,
        user: KeycloakAuthManagerUser,
        details: ConfigurationDetails | None = None,
    ) -> bool:
        config_section = details.section if details else None
        return self._is_authorized(
            method=method, resource_type=KeycloakResource.CONFIGURATION, user=user, resource_id=config_section
        )

    def is_authorized_connection(
        self,
        *,
        method: ResourceMethod,
        user: KeycloakAuthManagerUser,
        details: ConnectionDetails | None = None,
    ) -> bool:
        connection_id = details.conn_id if details else None
        team_name = self._get_team_name(details)
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.CONNECTION,
            user=user,
            resource_id=connection_id,
            team_name=team_name,
        )

    def is_authorized_dag(
        self,
        *,
        method: ResourceMethod,
        user: KeycloakAuthManagerUser,
        access_entity: DagAccessEntity | None = None,
        details: DagDetails | None = None,
    ) -> bool:
        dag_id = details.id if details else None
        team_name = self._get_team_name(details)
        access_entity_str = access_entity.value if access_entity else None
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.DAG,
            user=user,
            resource_id=dag_id,
            team_name=team_name,
            attributes={DAG_ENTITY_ATTRIBUTE_NAME: access_entity_str},
        )

    def is_authorized_backfill(
        self, *, method: ResourceMethod, user: KeycloakAuthManagerUser, details: BackfillDetails | None = None
    ) -> bool:
        # Method can be removed once the min Airflow version is >= 3.2.0.
        warnings.warn(
            "Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )

        backfill_id = str(details.id) if details else None
        return self._is_authorized(
            method=method, resource_type=KeycloakResource.BACKFILL, user=user, resource_id=backfill_id
        )

    def is_authorized_asset(
        self, *, method: ResourceMethod, user: KeycloakAuthManagerUser, details: AssetDetails | None = None
    ) -> bool:
        asset_id = details.id if details else None
        return self._is_authorized(
            method=method, resource_type=KeycloakResource.ASSET, user=user, resource_id=asset_id
        )

    def is_authorized_asset_alias(
        self,
        *,
        method: ResourceMethod,
        user: KeycloakAuthManagerUser,
        details: AssetAliasDetails | None = None,
    ) -> bool:
        asset_alias_id = details.id if details else None
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.ASSET_ALIAS,
            user=user,
            resource_id=asset_alias_id,
        )

    def is_authorized_variable(
        self, *, method: ResourceMethod, user: KeycloakAuthManagerUser, details: VariableDetails | None = None
    ) -> bool:
        variable_key = details.key if details else None
        team_name = self._get_team_name(details)
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.VARIABLE,
            user=user,
            resource_id=variable_key,
            team_name=team_name,
        )

    def is_authorized_pool(
        self, *, method: ResourceMethod, user: KeycloakAuthManagerUser, details: PoolDetails | None = None
    ) -> bool:
        pool_name = details.name if details else None
        team_name = self._get_team_name(details)
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.POOL,
            user=user,
            resource_id=pool_name,
            team_name=team_name,
        )

    def is_authorized_team(
        self, *, method: ResourceMethod, user: KeycloakAuthManagerUser, details: TeamDetails | None = None
    ) -> bool:
        team_name = details.name if details else None
        return self._is_authorized(
            method=method,
            resource_type=KeycloakResource.TEAM,
            user=user,
            team_name=team_name,
        )

    def is_authorized_view(
        self, *, access_view: AccessView, user: KeycloakAuthManagerUser, team_name: str | None = None
    ) -> bool:
        resource_type = KeycloakResource.VIEW
        if access_view.value in OP_ACCESS_VIEW_NAMES and (
            team_name or not conf.getboolean("core", "multi_team", fallback=False)
        ):
            resource_type = KeycloakResource.OP_VIEW
        elif access_view.value in ADMIN_ACCESS_VIEW_NAMES:
            # Every role can read ``VIEW``, so these views are checked against a separate resource.
            resource_type = KeycloakResource.ADMIN_VIEW

        def query_keycloak() -> set[str]:
            authorized = self._is_authorized(
                method="GET",
                resource_type=resource_type,
                user=user,
                resource_id=access_view.value,
                team_name=team_name,
            )
            return {access_view.value} if authorized else set()

        # GET /importErrors checks the same view once per import error.
        cache_key = (resource_type, user.get_id(), "GET", team_name, frozenset({access_view.value}))
        return bool(single_flight(cache_key, query_keycloak))

    def is_authorized_custom_view(
        self, *, method: ResourceMethod | str, resource_name: str, user: KeycloakAuthManagerUser
    ) -> bool:
        return self._is_authorized(
            method=method, resource_type=KeycloakResource.CUSTOM, user=user, resource_id=resource_name
        )

    def filter_authorized_menu_items(
        self, menu_items: list[MenuItem], *, user: KeycloakAuthManagerUser
    ) -> list[MenuItem]:
        authorized_menus = self._is_batch_authorized(
            permissions=[("MENU", menu_item.value) for menu_item in menu_items],
            user=user,
        )
        return [MenuItem(menu[1]) for menu in authorized_menus]

    def get_fastapi_app(self) -> FastAPI | None:
        from airflow.providers.keycloak.auth_manager.routes.login import login_router
        from airflow.providers.keycloak.auth_manager.routes.token import token_router

        app = FastAPI(
            title="Keycloak auth manager sub application",
            description=(
                "This is the Keycloak auth manager fastapi sub application. This API is only available if the "
                "auth manager used in the Airflow environment is Keycloak auth manager. "
                "This sub application provides login routes."
            ),
        )
        app.include_router(login_router)
        app.include_router(token_router)

        return app

    def get_jwt_refresh_middleware(self) -> list[tuple[_MiddlewareFactory[Any], dict[str, Any]]]:
        from airflow.api_fastapi.core_api.app import _STATIC_URL_PATH
        from airflow.providers.keycloak.auth_manager.middleware import KeycloakJWTMiddleware

        return [(KeycloakJWTMiddleware, {"skip_path_prefixes": (f"{_STATIC_URL_PATH}/",)})]

    def get_fastapi_middlewares(self) -> list[tuple[_MiddlewareFactory, dict[str, Any]]]:
        if not KeycloakAuthManager._middleware_handles_cookies():
            from airflow.providers.keycloak.auth_manager.middleware import KeycloakJWTMiddleware

            _STATIC_URL_PATH = "/static"

            return [(KeycloakJWTMiddleware, {"skip_path_prefixes": (f"{_STATIC_URL_PATH}/",)})]
        return []

    @staticmethod
    def get_cli_commands() -> list[CLICommand]:
        """Vends CLI commands to be included in Airflow CLI."""
        from airflow.providers.keycloak.cli.definition import get_keycloak_cli_commands

        return get_keycloak_cli_commands()

    @staticmethod
    def get_keycloak_client(
        client_id: str | None = None,
        client_secret: str | None = None,
        *,
        timeout: int | None = None,
        max_retries: int | None = None,
    ) -> KeycloakOpenID:
        """
        Get a KeycloakOpenID client instance.

        :param client_id: Optional client ID to override config. If provided, client_secret must also be provided.
        :param client_secret: Optional client secret to override config. If provided, client_id must also be provided.
        :param timeout: Optional request timeout in seconds. Defaults to the python-keycloak default.
        :param max_retries: Optional number of retries per request. Defaults to the python-keycloak default.
        """
        if (client_id is None) != (client_secret is None):
            raise ValueError(
                "Both `client_id` and `client_secret` must be provided together, or both must be None"
            )

        if client_id is None:
            client_id = conf.get(CONF_SECTION_NAME, CONF_CLIENT_ID_KEY)
            client_secret = conf.get(CONF_SECTION_NAME, CONF_CLIENT_SECRET_KEY)

        realm = conf.get(CONF_SECTION_NAME, CONF_REALM_KEY)
        server_url = conf.get(CONF_SECTION_NAME, CONF_SERVER_URL_KEY)
        connection_kwargs: dict[str, Any] = {}
        if timeout is not None:
            connection_kwargs["timeout"] = timeout
        if max_retries is not None:
            connection_kwargs["max_retries"] = max_retries

        return KeycloakOpenID(
            server_url=server_url,
            client_id=client_id,
            client_secret_key=client_secret,
            realm_name=realm,
            **connection_kwargs,
        )

    @staticmethod
    def _end_keycloak_session(refresh_token: str) -> None:
        # python-keycloak retries POST by default, which would multiply the timeout.
        client = KeycloakAuthManager.get_keycloak_client(timeout=5, max_retries=0)
        try:
            client.logout(refresh_token)
        except KeycloakError as e:
            # A 400 invalid_grant is the normal answer when the Keycloak session already expired.
            log.log(
                logging.WARNING if is_keycloak_outage(e) else logging.DEBUG,
                "Could not end the Keycloak session on logout (%s, response code %s)",
                type(e).__name__,
                e.response_code,
            )

    def _is_authorized(
        self,
        *,
        method: ResourceMethod | str,
        resource_type: KeycloakResource,
        user: KeycloakAuthManagerUser,
        resource_id: str | None = None,
        team_name: str | None = None,
        attributes: dict[str, str | None] | None = None,
    ) -> bool:
        client_id = conf.get(CONF_SECTION_NAME, CONF_CLIENT_ID_KEY)
        realm = conf.get(CONF_SECTION_NAME, CONF_REALM_KEY)
        server_url = conf.get(CONF_SECTION_NAME, CONF_SERVER_URL_KEY)

        context_attributes: dict[str, str] = {k: v for k, v in (attributes or {}).items() if v is not None}

        is_team_resource = bool(
            team_name
            and conf.getboolean("core", "multi_team", fallback=False)
            and resource_type in TEAM_SCOPED_RESOURCES
        )

        if resource_id:
            context_attributes[RESOURCE_ID_ATTRIBUTE_NAME] = resource_id
        elif method == "GET":
            method = "LIST"

        if is_team_resource:
            resource_name = f"{resource_type.value}:{team_name}"
        else:
            resource_name = resource_type.value
        permission = f"{resource_name}#{method}"

        resp = self.http_session.post(
            self._get_token_url(server_url, realm),
            data=self._get_payload(client_id, permission, context_attributes),
            headers=self._get_headers(user.access_token),
            timeout=5,
        )

        if resp.status_code == 200:
            return True
        if resp.status_code == 401:
            log.debug("Received 401 from Keycloak: %s", resp.text)
            return False
        if resp.status_code == 403:
            return False
        if resp.status_code == 400:
            error = json.loads(resp.text)
            # Keycloak's uma-ticket grant often returns 400 invalid_grant (not 401)
            # when the nested access token used as bearer is expired or invalid.
            if error.get("error") == "invalid_grant":
                log.debug("Received invalid_grant from Keycloak: %s", resp.text)
                return False
            if resource_type == KeycloakResource.OP_VIEW and error.get("error") == "invalid_resource":
                # Clients provisioned by an older CLI have no ``OpView`` (``OpView:<team>``): fall back
                # to ``AdminView`` (``AdminView:<team>``), which the current CLI grants to fewer roles.
                suffix = f":{team_name}" if is_team_resource else ""
                log.warning(
                    "Keycloak authorization resource %s is missing; checking %s instead. Re-run "
                    "`airflow keycloak-auth-manager %s` to create it.",
                    f"{KeycloakResource.OP_VIEW.value}{suffix}",
                    f"{KeycloakResource.ADMIN_VIEW.value}{suffix}",
                    f"create-team {team_name}" if is_team_resource else "create-all",
                )
                return self._is_authorized(
                    method=method,
                    resource_type=KeycloakResource.ADMIN_VIEW,
                    user=user,
                    resource_id=resource_id,
                    team_name=team_name,
                    attributes=attributes,
                )
            if (
                is_team_resource
                and resource_type == KeycloakResource.ADMIN_VIEW
                and error.get("error") == "invalid_resource"
            ):
                # Clients provisioned by an older CLI have no ``AdminView:<team>``.
                log.warning(
                    "Keycloak authorization resource %s:%s is missing; checking %s instead. Re-run "
                    "`airflow keycloak-auth-manager create-team %s` to create it.",
                    KeycloakResource.ADMIN_VIEW.value,
                    team_name,
                    KeycloakResource.ADMIN_VIEW.value,
                    team_name,
                )
                return self._is_authorized(
                    method=method,
                    resource_type=KeycloakResource.ADMIN_VIEW,
                    user=user,
                    resource_id=resource_id,
                    attributes=attributes,
                )
            if (is_team_resource or resource_type == KeycloakResource.ADMIN_VIEW) and error.get(
                "error"
            ) == "invalid_resource":
                # filter_authorized_dag_ids will return this error if team resources have not been added to the Keycloak Client.
                # The same applies to the ``AdminView`` resource on a client provisioned by an older CLI.
                log.warning(
                    "Keycloak authorization resource is missing; denying access. Re-run "
                    "`airflow keycloak-auth-manager create-all` to create it. Response: %s",
                    resp.text,
                )
                return False
            raise KeycloakAuthorizationRequestError(
                f"Request not recognized by Keycloak. {error.get('error')}. {error.get('error_description')}"
            )
        raise KeycloakUnexpectedResponseError(f"Unexpected error: {resp.status_code} - {resp.text}")

    def filter_authorized_dag_ids(
        self,
        *,
        dag_ids: set[str],
        user: KeycloakAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        def is_authorized(dag_id: str) -> bool:
            details_kwargs: dict[str, Any] = {"id": dag_id}
            if team_name is not None:
                details_kwargs["team_name"] = team_name
            return self.is_authorized_dag(
                method=method,
                user=user,
                details=DagDetails(**details_kwargs),
            )

        return self._filter_authorized(
            KeycloakResource.DAG, dag_ids, is_authorized, user=user, method=method, team_name=team_name
        )

    def batch_is_authorized_connection(
        self,
        requests: Sequence[IsAuthorizedConnectionRequest],
        *,
        user: KeycloakAuthManagerUser,
    ) -> bool:
        if not requests:
            return True
        max_workers = min(
            len(requests), conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
        )

        def check(request: IsAuthorizedConnectionRequest) -> bool:
            return self.is_authorized_connection(
                method=request["method"],
                details=request.get("details"),
                user=user,
            )

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            results = executor.map(check, requests)
        return all(results)

    def batch_is_authorized_dag(
        self,
        requests: Sequence[IsAuthorizedDagRequest],
        *,
        user: KeycloakAuthManagerUser,
    ) -> bool:
        if not requests:
            return True
        max_workers = min(
            len(requests), conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
        )

        def check(request: IsAuthorizedDagRequest) -> bool:
            return self.is_authorized_dag(
                method=request["method"],
                access_entity=request.get("access_entity"),
                details=request.get("details"),
                user=user,
            )

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            results = executor.map(check, requests)
        return all(results)

    def batch_is_authorized_pool(
        self,
        requests: Sequence[IsAuthorizedPoolRequest],
        *,
        user: KeycloakAuthManagerUser,
    ) -> bool:
        if not requests:
            return True
        max_workers = min(
            len(requests), conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
        )

        def check(request: IsAuthorizedPoolRequest) -> bool:
            return self.is_authorized_pool(
                method=request["method"],
                details=request.get("details"),
                user=user,
            )

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            results = executor.map(check, requests)
        return all(results)

    def batch_is_authorized_variable(
        self,
        requests: Sequence[IsAuthorizedVariableRequest],
        *,
        user: KeycloakAuthManagerUser,
    ) -> bool:
        if not requests:
            return True
        max_workers = min(
            len(requests), conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
        )

        def check(request: IsAuthorizedVariableRequest) -> bool:
            return self.is_authorized_variable(
                method=request["method"],
                details=request.get("details"),
                user=user,
            )

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            results = executor.map(check, requests)
        return all(results)

    def filter_authorized_assets(
        self,
        *,
        assets: Sequence[AssetDetails],
        user: KeycloakAuthManagerUser,
        method: ResourceMethod = "GET",
    ) -> set[str]:
        candidates = {details.id: details for details in assets if details.id is not None}

        def is_authorized(asset_id: str) -> bool:
            return self.is_authorized_asset(method=method, user=user, details=candidates[asset_id])

        return self._filter_authorized(
            KeycloakResource.ASSET, candidates, is_authorized, user=user, method=method
        )

    def filter_authorized_connections(
        self,
        *,
        conn_ids: set[str],
        user: KeycloakAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        def is_authorized(conn_id: str) -> bool:
            details_kwargs: dict[str, Any] = {"conn_id": conn_id}
            if team_name is not None:
                details_kwargs["team_name"] = team_name
            return self.is_authorized_connection(
                method=method,
                user=user,
                details=ConnectionDetails(**details_kwargs),
            )

        return self._filter_authorized(
            KeycloakResource.CONNECTION,
            conn_ids,
            is_authorized,
            user=user,
            method=method,
            team_name=team_name,
        )

    def filter_authorized_pools(
        self,
        *,
        pool_names: set[str],
        user: KeycloakAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        def is_authorized(pool_name: str) -> bool:
            details_kwargs: dict[str, Any] = {"name": pool_name}
            if team_name is not None:
                details_kwargs["team_name"] = team_name
            return self.is_authorized_pool(
                method=method,
                user=user,
                details=PoolDetails(**details_kwargs),
            )

        return self._filter_authorized(
            KeycloakResource.POOL, pool_names, is_authorized, user=user, method=method, team_name=team_name
        )

    def filter_authorized_variables(
        self,
        *,
        variable_keys: set[str],
        user: KeycloakAuthManagerUser,
        method: ResourceMethod = "GET",
        team_name: str | None = None,
    ) -> set[str]:
        def is_authorized(variable_key: str) -> bool:
            details_kwargs: dict[str, Any] = {"key": variable_key}
            if team_name is not None:
                details_kwargs["team_name"] = team_name
            return self.is_authorized_variable(
                method=method,
                user=user,
                details=VariableDetails(**details_kwargs),
            )

        return self._filter_authorized(
            KeycloakResource.VARIABLE,
            variable_keys,
            is_authorized,
            user=user,
            method=method,
            team_name=team_name,
        )

    def _is_batch_authorized(
        self,
        *,
        permissions: list[tuple[ExtendedResourceMethod, str]],
        user: KeycloakAuthManagerUser,
    ) -> set[tuple[ExtendedResourceMethod, str]]:
        client_id = conf.get(CONF_SECTION_NAME, CONF_CLIENT_ID_KEY)
        realm = conf.get(CONF_SECTION_NAME, CONF_REALM_KEY)
        server_url = conf.get(CONF_SECTION_NAME, CONF_SERVER_URL_KEY)

        resp = self.http_session.post(
            self._get_token_url(server_url, realm),
            data=self._get_batch_payload(client_id, permissions),
            headers=self._get_headers(user.access_token),
            timeout=5,
        )

        if resp.status_code == 200:
            return {(perm["scopes"][0], perm["rsname"]) for perm in resp.json()}
        if resp.status_code == 401:
            log.debug("Received 401 from Keycloak: %s", resp.text)
            return set()
        if resp.status_code == 403:
            return set()
        if resp.status_code == 400:
            error = json.loads(resp.text)
            if error.get("error") == "invalid_grant":
                log.debug("Received invalid_grant from Keycloak: %s", resp.text)
                return set()
            raise KeycloakAuthorizationRequestError(
                f"Request not recognized by Keycloak. {error.get('error')}. {error.get('error_description')}"
            )
        raise KeycloakUnexpectedResponseError(f"Unexpected error: {resp.status_code} - {resp.text}")

    def _get_teams(self) -> set[str]:
        realm = conf.get(CONF_SECTION_NAME, CONF_REALM_KEY)
        server_url = conf.get(CONF_SECTION_NAME, CONF_SERVER_URL_KEY)

        pat = self.get_keycloak_client().token(grant_type="client_credentials")["access_token"]

        prefix = f"{KeycloakResource.TEAM.value}:"
        resource_url = f"{server_url.rstrip('/')}/realms/{realm}/authz/protection/resource_set"
        resources_resp = self.http_session.get(
            resource_url,
            params={"name": prefix, "matchingUri": "false", "max": "-1", "deep": "true"},
            headers={"Authorization": f"Bearer {pat}"},
            timeout=5,
        )
        resources_resp.raise_for_status()

        return {r["name"][len(prefix) :] for r in resources_resp.json() if r["name"].startswith(prefix)}

    def _filter_authorized(
        self,
        resource_type: KeycloakResource,
        ids: Collection[str],
        is_authorized: Callable[[str], bool],
        *,
        user: KeycloakAuthManagerUser,
        method: ResourceMethod,
        team_name: str | None = None,
    ) -> set[str]:
        """
        Return the ids Keycloak authorizes, asking once per id or, with team-level authorization, once.

        The auth manager sends the id of the resource as a claim, so that a policy can decide per
        resource. When no policy of the realm reads that claim (``team_level_authorization``), Keycloak
        answers the same for every Dag, connection, pool and variable of a team, and for every asset:
        the answer for one id of the list then holds for all of them.
        """

        def query_keycloak() -> set[str]:
            if not ids:
                return set()
            if conf.getboolean(CONF_SECTION_NAME, CONF_TEAM_LEVEL_AUTHORIZATION_KEY, fallback=False):
                return set(ids) if is_authorized(min(ids)) else set()
            # Cap workers at the HTTP connection pool size: each is_authorized call goes through
            # the shared requests.Session, so extra threads would just block waiting for a free
            # connection in urllib3's pool.
            max_workers = min(
                len(ids), conf.getint(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY, fallback=10)
            )
            candidates = list(ids)
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                results = executor.map(is_authorized, candidates)
            return {
                candidate for candidate, authorized in zip(candidates, results, strict=True) if authorized
            }

        # The cache is shared by all resource types, and a pool and a variable can have the same name.
        cache_key = (resource_type, user.get_id(), method, team_name, frozenset(ids))
        return single_flight(cache_key, query_keycloak)

    @staticmethod
    def _get_token_url(server_url, realm):
        # Normalize server_url to avoid double slashes (required for Keycloak 26.4+ strict path validation).
        return f"{server_url.rstrip('/')}/realms/{realm}/protocol/openid-connect/token"

    @staticmethod
    def _get_team_name(
        details: ConnectionDetails | DagDetails | PoolDetails | VariableDetails | None,
    ) -> str | None:
        return getattr(details, "team_name", None) if details else None

    @staticmethod
    def _get_payload(client_id: str, permission: str, attributes: dict[str, str] | None = None):
        payload: dict[str, Any] = {
            "grant_type": "urn:ietf:params:oauth:grant-type:uma-ticket",
            "audience": client_id,
            "permission": permission,
            "response_mode": "decision",
        }
        if attributes:
            # Per UMA spec, push claims using claim_token parameter with base64-encoded JSON
            # Values must be arrays of strings per Keycloak documentation
            # See: https://www.keycloak.org/docs/latest/authorization_services/index.html#_service_pushing_claims
            claims = {key: [value] for key, value in attributes.items()}
            claim_json = json.dumps(claims, sort_keys=True)
            claim_token = base64.b64encode(claim_json.encode()).decode()
            payload["claim_token"] = claim_token
            payload["claim_token_format"] = "urn:ietf:params:oauth:token-type:jwt"

        return payload

    @staticmethod
    def _get_batch_payload(client_id: str, permissions: list[tuple[ExtendedResourceMethod, str]]):
        payload: dict[str, Any] = {
            "grant_type": "urn:ietf:params:oauth:grant-type:uma-ticket",
            "audience": client_id,
            "permission": [f"{permission[1]}#{permission[0]}" for permission in permissions],
            "response_mode": "permissions",
        }

        return payload

    @staticmethod
    def _get_headers(access_token):
        return {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/x-www-form-urlencoded",
        }

    @staticmethod
    def _token_subject(token: str) -> str | None:
        """
        Return the ``sub`` claim of a JWT without verifying its signature.

        :meta private:

        The value is only ever compared against an identity the signed Airflow JWT has
        already established, so it is never trusted on its own. A forged token is
        rejected by Keycloak when it is presented; a genuine token belonging to somebody
        else is exactly what this comparison exists to catch. A token that cannot be
        parsed yields ``None``, which matches no user id.

        :param token: the token
        """
        try:
            payload_b64 = token.split(".")[1] + "=="
            payload = json.loads(urlsafe_b64decode(payload_b64))
            subject = payload["sub"]
        except (IndexError, KeyError, TypeError, ValueError):
            return None
        return str(subject) if subject is not None else None

    @staticmethod
    def _token_expired(token: str) -> bool:
        """
        Check whether a JWT token is expired.

        :meta private:

        :param token: the token
        """
        payload_b64 = token.split(".")[1] + "=="
        payload_bytes = urlsafe_b64decode(payload_b64)
        payload = json.loads(payload_bytes)
        return payload["exp"] < int(time.time())

    @staticmethod
    def _middleware_handles_cookies():
        """Compatibility helper that checks if JWTRefreshMiddleware is overridden through ``BaseAuthManager.get_jwt_refresh_middleware``."""
        return hasattr(BaseAuthManager, "get_jwt_refresh_middleware")

    @staticmethod
    def _attach_keycloak_tokens(user: KeycloakAuthManagerUser, access_token: str, refresh_token: str | None):
        """Attach Keycloak tokens to a user model."""
        # The Airflow JWT is signed and establishes who the caller is. The Keycloak
        # tokens arrive in separate cookies that the signature does not cover, so
        # pairing them unchecked would let a caller combine their own Airflow session
        # with somebody else's Keycloak token: every authorization decision is then
        # made for that subject, while the session identity, audit trail and logs
        # continue to show this one.
        if KeycloakAuthManager._token_subject(access_token) != user.get_id():
            raise InvalidTokenError("Keycloak access token does not belong to this Airflow session")
        if refresh_token and KeycloakAuthManager._token_subject(refresh_token) != user.get_id():
            raise InvalidTokenError("Keycloak refresh token does not belong to this Airflow session")
        user.access_token = access_token
        user.refresh_token = refresh_token
        return user
