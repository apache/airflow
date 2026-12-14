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

import base64
import os
import re
from collections.abc import Callable, Iterable, Mapping
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from functools import cached_property
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, overload
from urllib.parse import urlparse

import requests
import tenacity
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from requests.auth import HTTPBasicAuth
from requests.exceptions import ConnectionError, HTTPError, Timeout
from sqlalchemy import create_engine

from airflow.providers.common.compat.sdk import (
    AirflowOptionalProviderFeatureException,
    Connection,
    conf,
    timezone,
)
from airflow.providers.common.sql.hooks import handlers as sql_handlers
from airflow.providers.common.sql.hooks.handlers import return_single_query_results
from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.snowflake.utils.openlineage import fix_snowflake_sqlalchemy_uri
from airflow.utils.strings import to_boolean

OAUTH_REQUEST_TIMEOUT = 30  # seconds, avoid hanging tasks on token request
OAUTH_EXPIRY_BUFFER = 30
SUPPORTED_GRANT_TYPES = {"refresh_token", "client_credentials", "password"}
# The connector matches authenticator names case-insensitively, but the hooks compare these exactly.
LOWERCASE_AUTHENTICATORS = {"oauth", "programmatic_access_token", "workload_identity"}
LOGOUT_AUTO_DETECTION_PARAM = "enable_server_session_keep_alive_auto_detection"
# Logout behaviour of connectors before 5.0: keep the server session while async queries
# started on the connection are still running. Connector 5 plans to change its default.
LOGOUT_AUTO_DETECTION_DEFAULT = True

T = TypeVar("T")


if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
    from snowflake.connector import SnowflakeConnection

    from airflow.providers.openlineage.extractors import OperatorLineage
    from airflow.providers.openlineage.sqlparser import DatabaseInfo


def _try_to_boolean(value: Any):
    if isinstance(value, (str, type(None))):
        return to_boolean(value)
    return value


def _try_to_int(value: Any, field_name: str) -> int:
    error_message = f"`{field_name}` must be a whole number of seconds (0 or more), got {value!r}."
    if isinstance(value, str):
        try:
            value = int(value)
        except ValueError:
            raise ValueError(error_message) from None
    # bool is a subclass of int, so reject it explicitly along with floats and other types.
    elif isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(error_message)
    if value < 0:
        raise ValueError(error_message)
    return value


def _is_connector_5_or_later() -> bool:
    """
    Return True when the installed ``snowflake-connector-python`` is 5.0 or later.

    Connector 5 no longer accepts ``region`` and is the first to accept
    ``enable_server_session_keep_alive_auto_detection``. Remove this and the pre-5 branches
    once the provider requires ``snowflake-connector-python>=5.0``.
    """
    # Lazy: importing snowflake.connector loads the whole connector.
    from snowflake.connector.version import VERSION

    return VERSION >= (5,)


def _is_retryable_oauth_error(exception: BaseException) -> bool:
    """Return True if exception is retryable for OAuth token request."""
    if isinstance(exception, (ConnectionError, Timeout)):
        return True

    # Retry only on server-side HTTP errors (5xx).
    # Client-side errors (4xx) indicate misconfiguration or invalid credentials
    # and should fail fast without retrying.
    if isinstance(exception, HTTPError):
        response = exception.response
        if response is not None and 500 <= response.status_code < 600:
            return True

    return False


_ACCOUNT_COMPONENT_PATTERN = re.compile(r"\A[A-Za-z0-9._-]+\Z")


def _validate_account_component(value: Any, field_name: str) -> str:
    """
    Check that an account or region value is a bare Snowflake identifier.

    These values are interpolated into the Snowflake REST URLs, so a value carrying
    characters that are significant in a URL would change which host the request is
    addressed to. Snowflake account and region identifiers are made up of letters,
    digits, dots, underscores and hyphens, so anything else is rejected rather than sent.
    """
    if not isinstance(value, str) or not _ACCOUNT_COMPONENT_PATTERN.fullmatch(value):
        raise ValueError(
            f"Invalid Snowflake {field_name} {value!r}: only letters, digits, '.', '_' and '-' are allowed."
        )
    return value


class _SnowflakeOAuthManager:
    """Encapsulates OAuth token lifecycle management for Snowflake authentication."""

    def __init__(self):
        self._oauth_token: str | None = None
        self._oauth_token_expires_at: datetime | None = None

    def validate_grant_type(self, grant_type: str | None) -> str:
        """Validate OAuth grant_type."""
        if not grant_type:
            raise ValueError("Grant type must be provided for OAuth authentication.")

        if grant_type not in SUPPORTED_GRANT_TYPES:
            supported = ", ".join(sorted(SUPPORTED_GRANT_TYPES))

            raise ValueError(f"Unsupported grant_type '{grant_type}'. Supported values: {supported}")

        return grant_type

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(3),
        wait=tenacity.wait_exponential(multiplier=1, min=0, max=10),
        retry=tenacity.retry_if_exception(_is_retryable_oauth_error),
        reraise=True,
    )
    def request_oauth_token(
        self,
        *,
        url: str,
        data: dict[str, Any],
        client_id: str,
        client_secret: str,
    ):
        """
        Execute an OAuth token request.

        Retries automatically on transient failures (ConnectionError, Timeout, 5xx)
        via the @tenacity.retry decorator above.
        """
        response = requests.post(
            url,
            data=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            auth=HTTPBasicAuth(client_id, client_secret),
            timeout=OAUTH_REQUEST_TIMEOUT,
        )

        # Raise HTTPError for non-success responses so retry logic can decide
        # whether the failure is retryable.
        response.raise_for_status()
        return response

    def get_valid_oauth_token(
        self,
        *,
        conn_config: dict[str, Any],
        token_endpoint: str | None,
        grant_type: str,
    ) -> str:
        """
        Return a valid OAuth access token.

        This also updates the internal OAuth token cache and token expiry timestamp.
        """
        # Check validity using current timestamp.
        now = timezone.utcnow()

        if (
            self._oauth_token is not None
            and self._oauth_token_expires_at is not None
            and now < self._oauth_token_expires_at
        ):
            return self._oauth_token

        if token_endpoint:
            url = token_endpoint
        else:
            account = _validate_account_component(conn_config["account"], "account")
            url = f"https://{account}.snowflakecomputing.com/oauth/token-request"

        data = {
            "grant_type": grant_type,
            "redirect_uri": conn_config.get("redirect_uri", "https://localhost.com"),
        }

        scope = conn_config.get("scope")

        if scope:
            data["scope"] = scope

        grant_type = self.validate_grant_type(grant_type)

        if grant_type == "refresh_token":
            data |= {
                "refresh_token": conn_config["refresh_token"],
            }

        if grant_type == "password":
            data |= {"username": conn_config["oauth_username"], "password": conn_config["oauth_password"]}

        response = self.request_oauth_token(
            url=url,
            data=data,
            client_id=conn_config["client_id"],
            client_secret=conn_config["client_secret"],
        )

        token = response.json()["access_token"]
        expires_in = int(response.json()["expires_in"])

        # Capture issue timestamp after access token is retrieved.
        issued_at = timezone.utcnow()

        # Persist retrieved access token and expiration timestamp.
        self._oauth_token = token
        self._oauth_token_expires_at = issued_at + timedelta(seconds=max(expires_in - OAUTH_EXPIRY_BUFFER, 0))

        return token


class SnowflakeHook(DbApiHook):
    """
    A client to interact with Snowflake.

    This hook requires the snowflake_conn_id connection. The snowflake account, login,
    and, password field must be setup in the connection. Other inputs can be defined
    in the connection or hook instantiation.

    :param snowflake_conn_id: Reference to
        :ref:`Snowflake connection id<howto/connection:snowflake>`
    :param account: snowflake account name
    :param authenticator: authenticator for Snowflake.
        'snowflake' (default) to use the internal Snowflake authenticator
        'oauth' to authenticate with an OAuth token fetched using the
        connection's grant type or ``azure_conn_id``
        'programmatic_access_token' to authenticate with a Programmatic Access Token
        'workload_identity' to authenticate with Workload Identity Federation;
        the connection extra must also set ``workload_identity_provider``
        'externalbrowser' to authenticate using your web browser and
        Okta, ADFS or any other SAML 2.0-compliant identify provider
        (IdP) that has been defined for your account
        ``https://<your_okta_account_name>.okta.com`` to authenticate
        through native Okta.
    :param warehouse: name of snowflake warehouse
    :param database: name of snowflake database
    :param region: name of snowflake region
    :param role: name of snowflake role
    :param schema: name of snowflake schema
    :param session_parameters: You can set session-level parameters at
        the time you connect to Snowflake
    :param insecure_mode: Turns off OCSP certificate checks.
        For details, see: `How To: Turn Off OCSP Checking in Snowflake Client Drivers - Snowflake Community
        <https://community.snowflake.com/s/article/How-to-turn-off-OCSP-checking-in-Snowflake-client-drivers>`__

    .. note::
        ``get_sqlalchemy_engine()`` depends on ``snowflake-sqlalchemy``

    """

    conn_name_attr = "snowflake_conn_id"
    default_conn_name = "snowflake_default"
    conn_type = "snowflake"
    hook_name = "Snowflake"
    supports_autocommit = True
    _test_connection_sql = "select 1"
    default_azure_oauth_scope = "api://snowflake_oauth_server/.default"

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        from flask_appbuilder.fieldwidgets import (
            BS3PasswordFieldWidget,
            BS3TextFieldWidget,
        )
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, IntegerField, PasswordField, StringField
        from wtforms.validators import Optional

        return {
            "account": StringField(lazy_gettext("Account"), widget=BS3TextFieldWidget()),
            "warehouse": StringField(lazy_gettext("Warehouse"), widget=BS3TextFieldWidget()),
            "database": StringField(lazy_gettext("Database"), widget=BS3TextFieldWidget()),
            "region": StringField(lazy_gettext("Region"), widget=BS3TextFieldWidget()),
            "role": StringField(lazy_gettext("Role"), widget=BS3TextFieldWidget()),
            "authenticator": StringField(lazy_gettext("Authenticator"), widget=BS3TextFieldWidget()),
            "private_key_file": StringField(lazy_gettext("Private key (Path)"), widget=BS3TextFieldWidget()),
            "private_key_content": PasswordField(
                lazy_gettext("Private key (Text)"), widget=BS3PasswordFieldWidget()
            ),
            "workload_identity_provider": StringField(
                lazy_gettext("Workload Identity Provider"), widget=BS3TextFieldWidget()
            ),
            "insecure_mode": BooleanField(
                label=lazy_gettext("Insecure mode"), description="Turns off OCSP certificate checks"
            ),
            LOGOUT_AUTO_DETECTION_PARAM: BooleanField(
                label=lazy_gettext("Keep session while async queries run"),
                description="Skip logout on close while async queries are running "
                "(snowflake-connector-python 5.0+)",
                default=True,
            ),
            "proxy_host": StringField(lazy_gettext("Proxy Host"), widget=BS3TextFieldWidget()),
            "proxy_port": IntegerField(
                lazy_gettext("Proxy Port"),
                widget=BS3TextFieldWidget(),
                validators=[Optional()],
            ),
            "proxy_user": StringField(lazy_gettext("Proxy User"), widget=BS3TextFieldWidget()),
            "proxy_password": PasswordField(lazy_gettext("Proxy Password"), widget=BS3PasswordFieldWidget()),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        import json

        return {
            "hidden_fields": ["port", "host"],
            "relabeling": {},
            "placeholders": {
                "extra": json.dumps(
                    {
                        "private_key_file": "private key",
                        "session_parameters": "session parameters",
                        "client_request_mfa_token": "client request mfa token",
                        "client_store_temporary_credential": "client store temporary credential (externalbrowser mode)",
                        "grant_type": "refresh_token client_credentials",
                        "token_endpoint": "token endpoint",
                        "refresh_token": "refresh token",
                        "scope": "scope",
                        "oauth_username": "IdP resource owner user name (password grant type)",
                        "oauth_password": "IdP resource owner user password (password grant type)",
                        "proxy_host": "proxy.example.com",
                        "proxy_port": "8080",
                        "proxy_user": "proxy_username",
                        "proxy_password": "proxy_password",
                    },
                    indent=1,
                ),
                "schema": "snowflake schema",
                "login": "snowflake username",
                "password": "snowflake password",
                "account": "snowflake account name",
                "warehouse": "snowflake warehouse name",
                "database": "snowflake db name",
                "region": "snowflake hosted region",
                "role": "snowflake role",
                "authenticator": "snowflake (default), oauth, programmatic_access_token, workload_identity",
                "private_key_file": "Path of snowflake private key (PEM Format)",
                "private_key_content": "Content to snowflake private key (PEM format)",
                "workload_identity_provider": "AWS, AZURE, GCP or OIDC",
                "insecure_mode": "insecure mode",
                "proxy_host": "Proxy server hostname",
                "proxy_port": "Proxy server port",
                "proxy_user": "Proxy username (optional)",
                "proxy_password": "Proxy password (optional)",
            },
        }

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.account = kwargs.pop("account", None)
        self.warehouse = kwargs.pop("warehouse", None)
        self.database = kwargs.pop("database", None)
        self.region = kwargs.pop("region", None)
        self.role = kwargs.pop("role", None)
        self.schema = kwargs.pop("schema", None)
        self.authenticator = kwargs.pop("authenticator", None)
        self.session_parameters = kwargs.pop("session_parameters", None)
        self.client_request_mfa_token = kwargs.pop("client_request_mfa_token", None)
        self.client_store_temporary_credential = kwargs.pop("client_store_temporary_credential", None)
        self.query_ids: list[str] = []

        self._oauth = _SnowflakeOAuthManager()

    def _get_field(self, extra_dict, field_name):
        backcompat_prefix = "extra__snowflake__"
        backcompat_key = f"{backcompat_prefix}{field_name}"
        if field_name.startswith("extra__"):
            raise ValueError(
                f"Got prefixed name {field_name}; please remove the '{backcompat_prefix}' prefix "
                f"when using this method."
            )
        if field_name in extra_dict:
            import warnings

            if backcompat_key in extra_dict:
                warnings.warn(
                    f"Conflicting params `{field_name}` and `{backcompat_key}` found in extras. "
                    f"Using value for `{field_name}`.  Please ensure this is the correct "
                    f"value and remove the backcompat key `{backcompat_key}`.",
                    UserWarning,
                    stacklevel=2,
                )
            return extra_dict[field_name] or None
        return extra_dict.get(backcompat_key) or None

    @property
    def account_identifier(self) -> str:
        """Get snowflake account identifier."""
        conn_config = self._get_conn_params()
        account = _validate_account_component(conn_config["account"], "account")
        account_identifier = f"https://{account}"

        if conn_config["region"]:
            region = _validate_account_component(conn_config["region"], "region")
            account_identifier += f".{region}"

        return account_identifier

    def get_oauth_token(
        self,
        conn_config: dict | None = None,
        token_endpoint: str | None = None,
        grant_type: str = "refresh_token",
    ) -> str:
        """
        Generate temporary OAuth access token using refresh token in connection details.

        Transient network and server-side errors are retried automatically.
        """
        if conn_config is None:
            conn_config = self._get_static_conn_params

        if token_endpoint is None:
            token_endpoint = conn_config.get("token_endpoint")

        return self._oauth.get_valid_oauth_token(
            conn_config=conn_config, token_endpoint=token_endpoint, grant_type=grant_type
        )

    def get_azure_oauth_token(self, azure_conn_id: str) -> str:
        """
        Generate OAuth access token using Azure connection id.

        This uses AzureBaseHook on the connection id to retrieve the token. Scope for the OAuth token can be
        set in the config option ``azure_oauth_scope`` under the section ``[snowflake]``.

        :param azure_conn_id: The connection id for the Azure connection that will be used to fetch the token.
        :raises AttributeError: If AzureBaseHook does not have a get_token method which happens when
            package apache-airflow-providers-microsoft-azure<12.8.0.
        :returns: The OAuth access token string.
        """
        if TYPE_CHECKING:
            from airflow.providers.microsoft.azure.hooks.azure_base import AzureBaseHook

        try:
            azure_conn = Connection.get(azure_conn_id)
        except AttributeError:
            azure_conn = Connection.get_connection_from_secrets(azure_conn_id)  # type: ignore[attr-defined]
        try:
            azure_base_hook: AzureBaseHook = azure_conn.get_hook()
        except TypeError as e:
            if "required positional argument: 'sdk_client'" in str(e):
                raise AirflowOptionalProviderFeatureException(
                    "Getting azure token is not supported by current version of 'AzureBaseHook'. "
                    "Please upgrade apache-airflow-providers-microsoft-azure>=12.8.0"
                ) from e
            raise
        scope = conf.get("snowflake", "azure_oauth_scope", fallback=self.default_azure_oauth_scope)
        token = azure_base_hook.get_token(scope).token
        return token

    def _get_conn_params(self) -> dict[str, str | None]:
        """
        Fetch connection params as a dict.

        This is used in ``get_uri()`` and ``get_conn()``.
        """
        static_config = self._get_static_conn_params
        conn_config: dict[str, Any] = dict(static_config)
        # snowflake-connector-python < 5 merges the server's session parameters, AUTOCOMMIT among them, into
        # the dict it is given, and _has_autocommit_session_parameter() reads that dict, hence the copy.
        # Connector 5 leaves the dict alone, so the copy can go once the minimum version is 5.
        if isinstance(conn_config.get("session_parameters"), dict):
            conn_config["session_parameters"] = dict(conn_config["session_parameters"])

        if conn_config.get("authenticator") == "oauth":
            azure_conn_id = conn_config.get("azure_conn_id")
            if azure_conn_id:
                conn_config["token"] = self.get_azure_oauth_token(azure_conn_id)
            else:
                grant_type = self._oauth.validate_grant_type(conn_config.get("grant_type"))

                conn_config["token"] = self._oauth.get_valid_oauth_token(
                    conn_config=conn_config,
                    token_endpoint=conn_config.get("token_endpoint"),
                    grant_type=grant_type,
                )

            conn_config.pop("login", None)
            conn_config.pop("user", None)
            conn_config.pop("password", None)
            conn_config.pop("oauth_username", None)
            conn_config.pop("oauth_password", None)
        return conn_config

    def _build_base_conn_config(
        self,
        conn: Connection,
        extra_dict: dict[str, Any],
    ) -> dict[str, Any]:

        account = self._get_field(extra_dict, "account") or ""
        warehouse = self._get_field(extra_dict, "warehouse") or ""
        database = self._get_field(extra_dict, "database") or ""
        region = self._get_field(extra_dict, "region") or ""
        role = self._get_field(extra_dict, "role") or ""

        schema = conn.schema or ""

        authenticator = (
            self.authenticator or self._get_field(extra_dict, "authenticator") or ""
        ).strip() or "snowflake"
        if authenticator.lower() in LOWERCASE_AUTHENTICATORS:
            authenticator = authenticator.lower()
        # session_parameters never supported long name
        session_parameters = extra_dict.get("session_parameters")

        return {
            "user": conn.login,
            "password": conn.password or "",
            "schema": self.schema or schema,
            "database": self.database or database,
            "account": self.account or account,
            "warehouse": self.warehouse or warehouse,
            "region": self.region or region,
            "role": self.role or role,
            "authenticator": authenticator,
            "session_parameters": self.session_parameters or session_parameters,
            "application": os.environ.get("AIRFLOW_SNOWFLAKE_PARTNER", "AIRFLOW"),
        }

    def _add_connector_options(
        self,
        conn_config: dict[str, Any],
        extra_dict: dict[str, Any],
    ) -> None:
        insecure_mode = _try_to_boolean(self._get_field(extra_dict, "insecure_mode"))

        json_result_force_utf8_decoding = _try_to_boolean(
            self._get_field(extra_dict, "json_result_force_utf8_decoding")
        )

        client_request_mfa_token = _try_to_boolean(self._get_field(extra_dict, "client_request_mfa_token"))

        client_store_temporary_credential = _try_to_boolean(
            self._get_field(extra_dict, "client_store_temporary_credential")
        )

        if insecure_mode:
            conn_config["insecure_mode"] = insecure_mode

        if json_result_force_utf8_decoding:
            conn_config["json_result_force_utf8_decoding"] = json_result_force_utf8_decoding

        if client_request_mfa_token:
            conn_config["client_request_mfa_token"] = client_request_mfa_token

        if client_store_temporary_credential:
            conn_config["client_store_temporary_credential"] = client_store_temporary_credential

        ocsp_fail_open = extra_dict.get("ocsp_fail_open")

        if ocsp_fail_open is not None:
            conn_config["ocsp_fail_open"] = _try_to_boolean(ocsp_fail_open)

        logout_auto_detection = extra_dict.get(LOGOUT_AUTO_DETECTION_PARAM)

        if logout_auto_detection is not None:
            conn_config[LOGOUT_AUTO_DETECTION_PARAM] = _try_to_boolean(logout_auto_detection)

        login_timeout = extra_dict.get("login_timeout")
        if login_timeout is not None:
            conn_config["login_timeout"] = _try_to_int(login_timeout, "login_timeout")

        network_timeout = extra_dict.get("network_timeout")
        if network_timeout is not None:
            conn_config["network_timeout"] = _try_to_int(network_timeout, "network_timeout")

        socket_timeout = extra_dict.get("socket_timeout")
        if socket_timeout is not None:
            conn_config["socket_timeout"] = _try_to_int(socket_timeout, "socket_timeout")

    def _add_workload_identity_config(
        self,
        conn_config: dict[str, Any],
        extra_dict: dict[str, Any],
    ) -> None:
        workload_identity_provider = self._get_field(
            extra_dict,
            "workload_identity_provider",
        )

        if not workload_identity_provider:
            return

        conn_config["workload_identity_provider"] = workload_identity_provider

        token = self._get_field(extra_dict, "token")
        token_file_path = self._get_field(
            extra_dict,
            "token_file_path",
        )

        if token:
            conn_config["token"] = token

        if token_file_path:
            conn_config["token_file_path"] = token_file_path

    def _add_authentication_config(
        self,
        conn_config: dict[str, Any],
        conn: Connection,
        extra_dict: dict[str, Any],
    ) -> None:
        p_key = self.get_private_key()

        if p_key:
            pkb = p_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption(),
            )

            conn_config["private_key"] = pkb
            conn_config.pop("password", None)

        refresh_token = (
            self._get_field(
                extra_dict,
                "refresh_token",
            )
            or ""
        )

        if refresh_token:
            conn_config["refresh_token"] = refresh_token
            conn_config["authenticator"] = "oauth"

        grant_type = (
            self._get_field(
                extra_dict,
                "grant_type",
            )
            or ""
        )

        if grant_type:
            conn_config["grant_type"] = grant_type
        elif refresh_token:
            conn_config["grant_type"] = "refresh_token"

        if conn_config.get("authenticator") != "oauth":
            return

        conn_config["azure_conn_id"] = extra_dict.get("azure_conn_id")

        if not extra_dict.get("azure_conn_id"):
            conn_config["token_endpoint"] = self._get_field(extra_dict, "token_endpoint") or ""

            conn_config["scope"] = self._get_field(
                extra_dict,
                "scope",
            )

            if conn_config.get("grant_type") == "password":
                conn_config["oauth_username"] = (
                    self._get_field(
                        extra_dict,
                        "oauth_username",
                    )
                    or ""
                )

                if len(conn_config["oauth_username"]) == 0:
                    raise ValueError("Resource owner user name must be provided for password grant type")

                conn_config["oauth_password"] = (
                    self._get_field(
                        extra_dict,
                        "oauth_password",
                    )
                    or ""
                )

                if len(conn_config["oauth_password"]) == 0:
                    raise ValueError("Resource owner user password must be provided for password grant type")

                if len(conn_config["token_endpoint"]) == 0:
                    raise ValueError("Token endpoint must be provided for password grant type")

            conn_config["client_id"] = conn.login
            conn_config["client_secret"] = conn.password

    def _add_programmatic_access_token_config(self, conn_config: dict[str, Any]) -> None:
        # The connector's PAT authenticator reads only ``token``; REST hooks read ``password``, so keep both.
        if conn_config.get("authenticator") != "programmatic_access_token":
            return

        if conn_config.get("password"):
            conn_config["token"] = conn_config["password"]

    def _add_network_config(
        self,
        conn_config: dict[str, Any],
        extra_dict: dict[str, Any],
    ) -> None:
        snowflake_host = extra_dict.get("host")
        snowflake_port = extra_dict.get("port")

        if snowflake_host:
            conn_config["host"] = snowflake_host

        if snowflake_port:
            conn_config["port"] = snowflake_port

        proxy_host = self._get_field(extra_dict, "proxy_host")
        proxy_port = self._get_field(extra_dict, "proxy_port")
        proxy_user = self._get_field(extra_dict, "proxy_user")
        proxy_password = self._get_field(extra_dict, "proxy_password")

        if proxy_host:
            conn_config["proxy_host"] = proxy_host

        if proxy_port:
            conn_config["proxy_port"] = int(proxy_port) if isinstance(proxy_port, str) else proxy_port

        if proxy_user:
            conn_config["proxy_user"] = proxy_user

        if proxy_password:
            conn_config["proxy_password"] = proxy_password

    @cached_property
    def _get_static_conn_params(self) -> dict[str, str | None]:
        """
        Return static Snowflake connection parameters.

        These parameters are cached for the lifetime of the hook and exclude
        time-sensitive values such as OAuth access tokens.
        """
        conn = self.get_connection(self.get_conn_id())
        extra_dict = conn.extra_dejson

        conn_config = self._build_base_conn_config(
            conn,
            extra_dict,
        )

        self._add_connector_options(
            conn_config,
            extra_dict,
        )

        self._add_workload_identity_config(
            conn_config,
            extra_dict,
        )

        self._add_authentication_config(
            conn_config,
            conn,
            extra_dict,
        )

        self._add_programmatic_access_token_config(conn_config)

        self._add_network_config(
            conn_config,
            extra_dict,
        )

        return conn_config

    def get_private_key(self) -> PrivateKeyTypes | None:
        """Get the private key from snowflake connection."""
        conn = self.get_connection(self.get_conn_id())
        extra_dict = conn.extra_dejson

        # If private_key_file is specified in the extra json, load the contents of the file as a private key.
        # If private_key_content is specified in the extra json, use it as a private key.
        # As a next step, specify this private key in the connection configuration.
        # The connection password then becomes the passphrase for the private key.
        # If your private key is not encrypted (not recommended), then leave the password empty.

        private_key_file = self._get_field(extra_dict, "private_key_file")
        private_key_content = self._get_field(extra_dict, "private_key_content")

        passphrase = None
        if conn.password:
            passphrase = conn.password.strip().encode()

        private_key_pem = None
        p_key = None

        if private_key_content and private_key_file:
            raise ValueError(
                "The private_key_file and private_key_content extra fields are mutually exclusive. "
                "Please remove one."
            )
        if private_key_file:
            private_key_file_path = Path(private_key_file)
            if not private_key_file_path.is_file() or private_key_file_path.stat().st_size == 0:
                raise ValueError("The private_key_file path points to an empty or invalid file.")
            if private_key_file_path.stat().st_size > 4096:
                raise ValueError("The private_key_file size is too big. Please keep it less than 4 KB.")
            private_key_pem = Path(private_key_file_path).read_bytes()
        elif private_key_content:
            try:
                p_key = serialization.load_pem_private_key(
                    private_key_content.encode(), password=passphrase, backend=default_backend()
                )
            except (TypeError, ValueError):
                # Assume base64 encoding if string is not valid private key
                private_key_pem = base64.b64decode(private_key_content)

        if private_key_pem:
            p_key = serialization.load_pem_private_key(
                private_key_pem, password=passphrase, backend=default_backend()
            )

        return p_key

    def get_uri(self) -> str:
        """Override DbApiHook get_uri method for get_sqlalchemy_engine()."""
        conn_params = self._get_conn_params()
        return self._conn_params_to_sqlalchemy_uri(conn_params)

    def _conn_params_to_sqlalchemy_uri(self, conn_params: dict) -> str:
        from snowflake.sqlalchemy import URL

        return URL(
            **{
                k: v
                for k, v in conn_params.items()
                if v
                and k
                not in [
                    "session_parameters",
                    "insecure_mode",
                    "private_key",
                    "client_request_mfa_token",
                    "client_store_temporary_credential",
                    "json_result_force_utf8_decoding",
                    "ocsp_fail_open",
                    LOGOUT_AUTO_DETECTION_PARAM,
                    "login_timeout",
                    "network_timeout",
                    "socket_timeout",
                    "proxy_host",
                    "proxy_port",
                    "proxy_user",
                    "proxy_password",
                ]
            }
        )

    def _get_connector_params(self) -> dict[str, Any]:
        """
        Return ``_get_conn_params()`` in the form the installed ``snowflake-connector-python`` accepts.

        Connector 5 ignores ``region`` and builds the host from ``account`` alone, so the hook
        passes the host earlier connectors built from the region instead. It also warns on every
        connection unless ``enable_server_session_keep_alive_auto_detection`` is set, which earlier
        connectors don't accept.
        """
        conn_params: dict[str, Any] = self._get_conn_params()

        if not _is_connector_5_or_later():
            conn_params.pop(LOGOUT_AUTO_DETECTION_PARAM, None)
            return conn_params

        region = conn_params.pop("region", None)
        # Same host as construct_hostname() in earlier connectors: "us-west-2" is the default
        # deployment and adds nothing, and the region replaces any region in the account.
        if region and region != "us-west-2" and "host" not in conn_params:
            account = _validate_account_component(conn_params["account"].split(".")[0], "account")
            region = _validate_account_component(region, "region")
            top_level_domain = "cn" if region.lower().startswith("cn-") else "com"
            conn_params["account"] = account
            conn_params["host"] = f"{account}.{region}.snowflakecomputing.{top_level_domain}"
        conn_params.setdefault(LOGOUT_AUTO_DETECTION_PARAM, LOGOUT_AUTO_DETECTION_DEFAULT)
        return conn_params

    def get_conn(self) -> SnowflakeConnection:
        """Return a snowflake.connection object."""
        from snowflake.connector import connect

        conn_config = self._get_connector_params()
        conn = connect(**conn_config)
        return conn

    def get_sqlalchemy_engine(self, engine_kwargs=None):
        """
        Get an sqlalchemy_engine object.

        :param engine_kwargs: Kwargs used in :func:`~sqlalchemy.create_engine`.
        :return: the created engine.
        """
        engine_kwargs = engine_kwargs or {}
        conn_params = self._get_conn_params()
        if "insecure_mode" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["insecure_mode"] = True
        if "json_result_force_utf8_decoding" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["json_result_force_utf8_decoding"] = True
        if "ocsp_fail_open" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["ocsp_fail_open"] = conn_params["ocsp_fail_open"]
        if "login_timeout" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["login_timeout"] = conn_params["login_timeout"]
        if "network_timeout" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["network_timeout"] = conn_params["network_timeout"]
        if "socket_timeout" in conn_params:
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"]["socket_timeout"] = conn_params["socket_timeout"]
        if _is_connector_5_or_later():
            engine_kwargs.setdefault("connect_args", {})
            engine_kwargs["connect_args"].setdefault(
                LOGOUT_AUTO_DETECTION_PARAM,
                conn_params.get(LOGOUT_AUTO_DETECTION_PARAM, LOGOUT_AUTO_DETECTION_DEFAULT),
            )
        for key in ["session_parameters", "private_key"]:
            if conn_params.get(key):
                engine_kwargs.setdefault("connect_args", {})
                engine_kwargs["connect_args"][key] = conn_params[key]
        return create_engine(self._conn_params_to_sqlalchemy_uri(conn_params), **engine_kwargs)

    def get_snowpark_session(self):
        """
        Get a Snowpark session object.

        :return: the created session.
        """
        from snowflake.snowpark import Session

        from airflow import __version__ as airflow_version
        from airflow.providers.snowflake import __version__ as provider_version

        conn_config = self._get_connector_params()
        session = Session.builder.configs(conn_config).create()
        # add query tag for observability
        session.update_query_tag(
            {
                "airflow_version": airflow_version,
                "airflow_provider_version": provider_version,
            }
        )
        return session

    def set_autocommit(self, conn, autocommit: Any) -> None:
        conn.autocommit(autocommit)
        conn.autocommit_mode = autocommit

    def get_autocommit(self, conn):
        return getattr(conn, "autocommit_mode", False)

    @staticmethod
    def _session_params_has_autocommit(session_params: Any) -> bool:
        """Check if AUTOCOMMIT is present in a session_parameters dict (case-insensitive)."""
        if not isinstance(session_params, dict):
            return False
        return any(k.upper() == "AUTOCOMMIT" for k in session_params)

    def _has_autocommit_session_parameter(self) -> bool:
        """Check if AUTOCOMMIT is configured in session_parameters."""
        # Check hook-level session_parameters first (avoids connection lookup)
        if isinstance(self.session_parameters, dict):
            return self._session_params_has_autocommit(self.session_parameters)
        # Fall back to connection-level session_parameters using the cached
        # static config to avoid triggering OAuth token refresh.
        try:
            static_config = self._get_static_conn_params
        except Exception:
            self.log.debug("Could not read connection params to check AUTOCOMMIT session parameter")
            return False
        return self._session_params_has_autocommit(static_config.get("session_parameters"))

    def _run_command(self, cur, sql_statement, parameters, *, num_statements=None):
        """
        Run a statement using an already open cursor.

        Extends the base implementation to support Snowflake's ``num_statements``
        parameter for multi-statement execution.

        :param cur: The database cursor.
        :param sql_statement: The SQL statement to execute.
        :param parameters: The parameters to bind to the SQL statement.
        :param num_statements: Number of statements for Snowflake multi-statement
            execution. Set to 0 to auto-detect. None means single-statement mode.
        """
        if self.log_sql:
            self.log.info("Running statement: %s, parameters: %s", sql_statement, parameters)

        execute_kwargs: dict[str, Any] = {}
        if num_statements is not None:
            execute_kwargs["num_statements"] = num_statements

        if parameters:
            cur.execute(sql_statement, parameters, **execute_kwargs)
        else:
            cur.execute(sql_statement, **execute_kwargs)

        send_sql_hook_lineage(
            context=self,
            sql=sql_statement,
            sql_parameters=parameters,
            cur=cur,
        )

        if (row_count := sql_handlers.get_row_count(cur)) is not None:
            self.log.info("Rows affected: %s", row_count)

    @overload
    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = ...,
        parameters: Iterable | Mapping[str, Any] | None = ...,
        handler: None = ...,
        split_statements: bool = ...,
        return_last: bool = ...,
        return_dictionaries: bool = ...,
    ) -> None: ...

    @overload
    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = ...,
        parameters: Iterable | Mapping[str, Any] | None = ...,
        handler: Callable[[Any], T] = ...,
        split_statements: bool = ...,
        return_last: bool = ...,
        return_dictionaries: bool = ...,
    ) -> tuple | list[tuple] | list[list[tuple] | tuple | None] | None: ...

    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = False,
        parameters: Iterable | Mapping[str, Any] | None = None,
        handler: Callable[[Any], T] | None = None,
        split_statements: bool = True,
        return_last: bool = True,
        return_dictionaries: bool = False,
    ) -> tuple | list[tuple] | list[list[tuple] | tuple | None] | None:
        """
        Run a command or list of commands.

        Pass a list of SQL statements to the SQL parameter to get them to
        execute sequentially. The result of the queries is returned if the
        ``handler`` callable is set.

        :param sql: The SQL string to be executed with possibly multiple
            statements, or a list of sql statements to execute
        :param autocommit: What to set the connection's autocommit setting to
            before executing the query.
        :param parameters: The parameters to render the SQL query with.
        :param handler: The result handler which is called with the result of
            each statement.
        :param split_statements: Whether to split a single SQL string into
            statements and run separately. When False and sql is a string,
            the entire SQL block is sent to Snowflake in a single execute()
            call with ``num_statements=0`` (auto-detect), enabling
            multi-statement execution (e.g., ``BEGIN; INSERT ...; COMMIT;``
            transaction blocks). Note that the handler only receives the
            first result set, and a single query ID is recorded for the
            entire block.
        :param return_last: Whether to return result for only last statement or
            for all after split.
        :param return_dictionaries: Whether to return dictionaries rather than
            regular DBAPI sequences as rows in the result. The dictionaries are
            of form ``{ 'column1_name': value1, 'column2_name': value2 ... }``.
        :return: Result of the last SQL statement if *handler* is set.
            *None* otherwise.
        """
        from snowflake.connector import util_text

        self.query_ids = []
        self.descriptions = []

        if isinstance(sql, str):
            if split_statements:
                split_statements_tuple = util_text.split_statements(StringIO(sql))
                sql_list: Iterable[str] = [
                    sql_string for sql_string, _ in split_statements_tuple if sql_string
                ]
            else:
                sql_list = [self.strip_sql_string(sql)]
        else:
            sql_list = sql

        if sql_list:
            self.log.debug("Executing following statements against Snowflake DB: %s", sql_list)
        else:
            raise ValueError("List of SQL statements is empty")

        # When split_statements=False and sql is a string, the entire SQL
        # block is sent as one cursor.execute() call. Snowflake requires
        # num_statements to be set for multi-statement execution.
        # See: https://github.com/apache/airflow/issues/48233
        is_multi_statement = isinstance(sql, str) and not split_statements

        with closing(self.get_conn()) as conn:
            # Respect AUTOCOMMIT in session_parameters when autocommit is
            # False (the default). When autocommit=True, always override.
            # See: https://github.com/apache/airflow/issues/30236
            if autocommit or not self._has_autocommit_session_parameter():
                self.set_autocommit(conn, autocommit)
            else:
                # AUTOCOMMIT is set in session_parameters and was applied
                # during connect(). Record the mode so get_autocommit()
                # returns True and we skip the redundant conn.commit().
                setattr(conn, "autocommit_mode", True)

            with self._get_cursor(conn, return_dictionaries) as cur:
                results = []
                for sql_statement in sql_list:
                    self._run_command(
                        cur,
                        sql_statement,
                        parameters,
                        num_statements=0 if is_multi_statement else None,
                    )

                    if handler is not None:
                        result = self._make_common_data_structure(handler(cur))
                        if return_single_query_results(sql, return_last, split_statements):
                            _last_result = result
                            _last_description = cur.description
                        else:
                            results.append(result)
                            self.descriptions.append(cur.description)

                    query_id = cur.sfqid
                    self.log.info("Snowflake query id: %s", query_id)
                    self.query_ids.append(query_id)

            # If autocommit was set to False or db does not support autocommit, we do a manual commit.
            if not self.get_autocommit(conn):
                conn.commit()

        if handler is None:
            return None
        if return_single_query_results(sql, return_last, split_statements):
            self.descriptions = [_last_description]
            return _last_result
        return results

    @contextmanager
    def _get_cursor(self, conn: Any, return_dictionaries: bool):
        from snowflake.connector import DictCursor

        cursor = None
        try:
            if return_dictionaries:
                cursor = conn.cursor(DictCursor)
            else:
                cursor = conn.cursor()
            yield cursor
        finally:
            if cursor is not None:
                cursor.close()

    def get_openlineage_database_info(self, connection) -> DatabaseInfo:
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        database = self._get_conn_params()["database"]

        return DatabaseInfo(
            scheme=self.get_openlineage_database_dialect(connection),
            authority=self._get_openlineage_authority(connection),
            information_schema_columns=[
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "data_type",
                "table_catalog",
            ],
            database=database or None,
            is_information_schema_cross_db=True,
            is_uppercase_names=True,
        )

    def get_openlineage_database_dialect(self, _) -> str:
        return "snowflake"

    def get_openlineage_default_schema(self) -> str | None:
        return self._get_conn_params()["schema"] or None

    def _get_openlineage_authority(self, _) -> str | None:
        uri = fix_snowflake_sqlalchemy_uri(self.get_uri())
        return urlparse(uri).hostname

    def get_openlineage_database_specific_lineage(self, task_instance) -> OperatorLineage | None:
        """
        Emit separate OpenLineage events for each Snowflake query, based on executed query IDs.

        If a single query ID is present, also add an `ExternalQueryRunFacet` to the returned lineage metadata.

        Note that `get_openlineage_database_specific_lineage` is usually called after task's execution,
        so if multiple query IDs are present, both START and COMPLETE event for each query will be emitted
        after task's execution. If we are able to query Snowflake for query execution metadata,
        query event times will correspond to actual query's start and finish times.

        Args:
            task_instance: The Airflow TaskInstance object for which lineage is being collected.

        Returns:
            An `OperatorLineage` object if a single query ID is found; otherwise `None`.
        """
        from airflow.providers.common.compat.openlineage.facet import ExternalQueryRunFacet
        from airflow.providers.openlineage.extractors import OperatorLineage
        from airflow.providers.openlineage.sqlparser import SQLParser
        from airflow.providers.snowflake.utils.openlineage import (
            emit_openlineage_events_for_snowflake_queries,
        )

        if not self.query_ids:
            self.log.info("OpenLineage could not find snowflake query ids.")
            return None

        self.log.debug("openlineage: getting connection to get database info")
        connection = self.get_connection(self.get_conn_id())
        database_info = self.get_openlineage_database_info(connection)
        namespace = SQLParser.create_namespace(database_info)

        self.log.info("Separate OpenLineage events will be emitted for each query_id.")
        emit_openlineage_events_for_snowflake_queries(
            task_instance=task_instance,
            hook=self,
            query_ids=self.query_ids,
            query_for_extra_metadata=True,
            query_source_namespace=namespace,
            default_database=database_info.database,
            default_schema=self.get_openlineage_default_schema(),
        )

        if len(self.query_ids) == 1:
            self.log.debug("Attaching ExternalQueryRunFacet with single query_id to OpenLineage event.")
            return OperatorLineage(
                run_facets={
                    "externalQuery": ExternalQueryRunFacet(
                        externalQueryId=self.query_ids[0], source=namespace
                    )
                }
            )

        return None
