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
"""
Databricks hook.

This hook enable the submitting and running of jobs to the Databricks platform. Internally the
operators talk to the ``api/2.0/jobs/runs/submit``
`endpoint <https://docs.databricks.com/api/latest/jobs.html#runs-submit>`_.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import json
import platform
import ssl
import time
from asyncio.exceptions import TimeoutError
from functools import cached_property
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode, urlsplit

import aiohttp
import requests
from aiohttp.client_exceptions import ClientConnectorError
from requests import PreparedRequest, exceptions as requests_exceptions
from requests.auth import AuthBase, HTTPBasicAuth
from requests.exceptions import JSONDecodeError
from tenacity import (
    AsyncRetrying,
    RetryError,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from airflow import __version__
from airflow.providers.common.compat.connection import get_async_connection
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException
from airflow.providers.databricks.exceptions import DatabricksApiError
from airflow.providers_manager import ProvidersManager

try:
    from airflow.sdk import BaseHook
except ImportError:
    from airflow.hooks.base import BaseHook as BaseHook  # type: ignore

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.models import Connection

# https://docs.microsoft.com/en-us/azure/active-directory/managed-identities-azure-resources/how-to-use-vm-token
AZURE_METADATA_SERVICE_TOKEN_URL = "http://169.254.169.254/metadata/identity/oauth2/token"
AZURE_METADATA_SERVICE_INSTANCE_URL = "http://169.254.169.254/metadata/instance"

TOKEN_REFRESH_LEAD_TIME = 120
DEFAULT_SERVICE_PRINCIPAL_OAUTH_SCOPE = "all-apis"
AZURE_MANAGEMENT_ENDPOINT = "https://management.core.windows.net/"
DEFAULT_DATABRICKS_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
OIDC_TOKEN_SERVICE_URL = "{}/oidc/v1/token"

DEFAULT_AZURE_CREDENTIAL_SETTING_KEY = "use_default_azure_credential"

GOOGLE_ID_TOKEN_SETTING_KEY = "use_google_id_token"
DEFAULT_GCP_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]
GOOGLE_IMPERSONATED_ID_TOKEN_URL = (
    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{service_account}:generateIdToken"
)

# Kubernetes OIDC token federation
K8S_TOKEN_SERVICE_URL = "https://kubernetes.default.svc"
DEFAULT_K8S_AUDIENCE = "https://kubernetes.default.svc"
DEFAULT_K8S_SERVICE_ACCOUNT_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
DEFAULT_K8S_NAMESPACE_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
K8S_CA_CERT_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

# AWS IAM OIDC token federation (STS Outbound Identity Federation)
# https://docs.databricks.com/aws/en/dev-tools/auth/provider-aws-iam
DEFAULT_AWS_JWT_AUDIENCE = "databricks"
DEFAULT_AWS_WEB_IDENTITY_TOKEN_DURATION = 300

# RFC 8693 token exchange data template
TOKEN_EXCHANGE_DATA = {
    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
    "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
    "scope": "all-apis",
}


class DatabricksProxyConfigurationError(AirflowException):
    """Raised when Databricks connection proxy configuration is invalid."""


def _describe_last_retry_error(retry_error: RetryError) -> str:
    """Best-effort description of a RetryError last exception, some exceptions raise from __str__ when partially initialized."""
    last_exc = retry_error.last_attempt.exception()
    try:
        return str(last_exc)
    except Exception:
        return repr(last_exc)


class BaseDatabricksHook(BaseHook):
    """
    Base for interaction with Databricks.

    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
    :param timeout_seconds: The amount of time in seconds the requests library
        will wait before timing-out.
    :param retry_limit: The number of times to retry the connection in case of
        service outages.
    :param retry_delay: Minimum wait in seconds between retryable attempts when using the
        default retry strategy. The wait uses exponential backoff (doubling after each
        failure, capped at ``2 ** retry_limit`` seconds). May be a floating point number.
    :param retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param caller: The name of the operator that is calling the hook.
    """

    conn_name_attr: str = "databricks_conn_id"
    default_conn_name = "databricks_default"
    conn_type = "databricks"

    extra_parameters = [
        "token",
        "host",
        "use_azure_managed_identity",
        DEFAULT_AZURE_CREDENTIAL_SETTING_KEY,
        "azure_managed_identity_client_id",
        "azure_ad_endpoint",
        "azure_resource_id",
        "azure_tenant_id",
        GOOGLE_ID_TOKEN_SETTING_KEY,
        "google_id_token_audience",
        "google_impersonated_service_account",
        "proxies",
        "service_principal_oauth",
        "service_principal_oauth_scope",
        "federated_k8s",
        "federated_token_provider",
        "federated_aws",
        "aws_conn_id",
        "aws_jwt_audience",
        "aws_web_identity_token_duration",
        "k8s_token_path",
        "k8s_namespace_path",
        "k8s_projected_volume_token_path",
    ]

    def __init__(
        self,
        databricks_conn_id: str = default_conn_name,
        timeout_seconds: int = 180,
        retry_limit: int = 3,
        retry_delay: float = 1.0,
        retry_args: dict[Any, Any] | None = None,
        caller: str = "Unknown",
    ) -> None:
        super().__init__()
        self.databricks_conn_id = databricks_conn_id
        self.timeout_seconds = timeout_seconds
        if retry_limit < 1:
            raise ValueError("Retry limit must be greater than or equal to 1")
        self.retry_limit = retry_limit
        self.retry_delay = retry_delay
        self.oauth_tokens: dict[str, dict] = {}
        self.jwt_tokens: dict[str, str] = {}
        self.token_timeout_seconds = 10
        self.caller = caller
        self._metadata_cache: dict[str, Any] = {}
        self._metadata_expiry: float = 0
        self._metadata_ttl: int = 300

        def my_after_func(retry_state):
            self._log_request_error(retry_state.attempt_number, retry_state.outcome)

        if retry_args:
            self.retry_args = copy.copy(retry_args)
            self.retry_args["retry"] = retry_if_exception(self._retryable_error)
            self.retry_args["after"] = my_after_func
        else:
            self.retry_args = {
                "stop": stop_after_attempt(self.retry_limit),
                "wait": wait_exponential(min=self.retry_delay, max=(2**retry_limit)),
                "retry": retry_if_exception(self._retryable_error),
                "after": my_after_func,
            }

    @cached_property
    def databricks_conn(self) -> Connection:
        return self.get_connection(self.databricks_conn_id)  # type: ignore[return-value]

    def get_conn(self) -> Connection:
        return self.databricks_conn

    async def _a_cache_databricks_conn(self) -> None:
        # The sync ``get_connection`` cannot run on the triggerer's event loop on Airflow 3.0, so fill
        # the ``databricks_conn`` cache asynchronously and let the sync helpers read it from there.
        if "databricks_conn" not in self.__dict__:
            self.__dict__["databricks_conn"] = await get_async_connection(self.databricks_conn_id, hook=self)

    @cached_property
    def user_agent_header(self) -> dict[str, str]:
        return {"user-agent": self.user_agent_value}

    @cached_property
    def user_agent_value(self) -> str:
        manager = ProvidersManager()
        package_name = manager.hooks[BaseDatabricksHook.conn_type].package_name  # type: ignore[union-attr]
        provider = manager.providers[package_name]
        version = provider.version
        python_version = platform.python_version()
        system = platform.system().lower()
        ua_string = (
            f"databricks-airflow/{version} _/0.0.0 python/{python_version} os/{system} "
            f"airflow/{__version__} operator/{self.caller}"
        )
        return ua_string

    @cached_property
    def host(self) -> str | None:
        host = None
        if "host" in self.databricks_conn.extra_dejson:
            host = self._parse_host(self.databricks_conn.extra_dejson["host"])
        elif self.databricks_conn.host:
            host = self._parse_host(self.databricks_conn.host)
        return host

    async def __aenter__(self):
        self._session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, *err):
        await self._session.close()
        self._session = None

    @staticmethod
    def _parse_host(host: str) -> str:
        """
        Parse host field data; this function is resistant to incorrect connection settings provided by users.

        For example -- when users supply ``https://xx.cloud.databricks.com`` as the
        host, we must strip out the protocol to get the host.::

            h = DatabricksHook()
            assert h._parse_host('https://xx.cloud.databricks.com') == \
                'xx.cloud.databricks.com'

        In the case where users supply the correct ``xx.cloud.databricks.com`` as the
        host, this function is a no-op.::

            assert h._parse_host('xx.cloud.databricks.com') == 'xx.cloud.databricks.com'

        """
        host = host.rstrip("/")  # Remove trailing slashes
        urlparse_host = urlsplit(host).hostname
        if urlparse_host:
            # In this case, host = https://xx.cloud.databricks.com
            return urlparse_host
        # In this case, host = xx.cloud.databricks.com
        return host

    def _get_connection_attr(self, attr_name: str) -> str:
        if not (attr := getattr(self.databricks_conn, attr_name)):
            raise ValueError(f"`{attr_name}` must be present in Connection")
        return attr

    @cached_property
    def proxies(self) -> dict[str, str] | None:
        """Return validated proxy configuration from connection extras."""
        extra_dejson = self.databricks_conn.extra_dejson
        if not isinstance(extra_dejson, dict):
            return None

        proxies = extra_dejson.get("proxies")
        if proxies is None:
            return None
        if not isinstance(proxies, dict):
            raise DatabricksProxyConfigurationError("Connection extra 'proxies' must be a JSON object.")

        invalid_keys = set(proxies) - {"http", "https"}
        if invalid_keys:
            invalid_keys_str = ", ".join(sorted(invalid_keys))
            raise DatabricksProxyConfigurationError(
                f"Connection extra 'proxies' only supports 'http' and 'https' keys. Got: {invalid_keys_str}."
            )

        for proxy_scheme, proxy_url in proxies.items():
            if not isinstance(proxy_url, str) or not proxy_url:
                raise DatabricksProxyConfigurationError(
                    "Connection extra 'proxies' values must be non-empty strings. "
                    f"Invalid value for '{proxy_scheme}'."
                )

        return proxies or None

    @cached_property
    def _sp_token_request_data(self) -> str:
        scope = self.databricks_conn.extra_dejson.get(
            "service_principal_oauth_scope", DEFAULT_SERVICE_PRINCIPAL_OAUTH_SCOPE
        )
        if not isinstance(scope, str) or not scope.strip():
            raise ValueError(
                "Connection extra 'service_principal_oauth_scope' must be a non-empty string "
                "of space-separated OAuth scopes."
            )
        return urlencode({"grant_type": "client_credentials", "scope": scope.strip()})

    def _get_requests_kwargs(self) -> dict[str, Any]:
        return {"proxies": self.proxies} if self.proxies else {}

    def _get_aiohttp_kwargs(self, url: str) -> dict[str, str]:
        if not self.proxies:
            return {}
        proxy = self.proxies.get(urlsplit(url).scheme)
        return {"proxy": proxy} if proxy else {}

    def _get_azure_credential_kwargs(self) -> dict[str, dict[str, str]]:
        return {"proxies": self.proxies} if self.proxies else {}

    def _get_retry_object(self) -> Retrying:
        """
        Instantiate a retry object.

        :return: instance of Retrying class
        """
        return Retrying(**self.retry_args)

    def _a_get_retry_object(self) -> AsyncRetrying:
        """
        Instantiate an async retry object.

        :return: instance of AsyncRetrying class
        """
        return AsyncRetrying(**self.retry_args)

    def _get_sp_token(self, resource: str) -> str:
        """Get Service Principal token."""
        sp_token = self.oauth_tokens.get(resource)
        if sp_token and self._is_oauth_token_valid(sp_token):
            return sp_token["access_token"]

        self.log.info("Existing Service Principal token is expired, or going to expire soon. Refreshing...")
        try:
            for attempt in self._get_retry_object():
                with attempt:
                    resp = requests.post(
                        resource,
                        auth=HTTPBasicAuth(self._get_connection_attr("login"), self.databricks_conn.password),
                        data=self._sp_token_request_data,
                        headers={
                            **self.user_agent_header,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=self.token_timeout_seconds,
                        **self._get_requests_kwargs(),
                    )

                    resp.raise_for_status()
                    jsn = resp.json()
                    jsn["expires_on"] = int(time.time() + jsn["expires_in"])

                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except RetryError as e:
            raise AirflowException(
                f"API requests to Databricks failed {self.retry_limit} times "
                f"(last error: {_describe_last_retry_error(e)}). Giving up."
            ) from e
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return jsn["access_token"]

    async def _a_get_sp_token(self, resource: str) -> str:
        """Async version of `_get_sp_token()`."""
        sp_token = self.oauth_tokens.get(resource)
        if sp_token and self._is_oauth_token_valid(sp_token):
            return sp_token["access_token"]

        self.log.info("Existing Service Principal token is expired, or going to expire soon. Refreshing...")
        try:
            async for attempt in self._a_get_retry_object():
                with attempt:
                    async with self._session.post(
                        resource,
                        auth=aiohttp.BasicAuth(
                            self._get_connection_attr("login"), self.databricks_conn.password
                        ),
                        data=self._sp_token_request_data,
                        headers={
                            **self.user_agent_header,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=self.token_timeout_seconds,
                        **self._get_aiohttp_kwargs(resource),
                    ) as resp:
                        resp.raise_for_status()
                        jsn = await resp.json()
                        jsn["expires_on"] = int(time.time() + jsn["expires_in"])

                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except RetryError as e:
            raise AirflowException(
                f"API requests to Databricks failed {self.retry_limit} times "
                f"(last error: {_describe_last_retry_error(e)}). Giving up."
            ) from e
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return jsn["access_token"]

    def _get_aad_token(self, resource: str) -> str:
        """
        Get AAD token for given resource.

        Supports managed identity or service principal auth.
        :param resource: resource to issue token to
        :return: AAD token, or raise an exception
        """
        aad_token = self.oauth_tokens.get(resource)
        if aad_token and self._is_oauth_token_valid(aad_token):
            return aad_token["access_token"]

        self.log.info("Existing AAD token is expired, or going to expire soon. Refreshing...")
        try:
            from azure.identity import ClientSecretCredential, ManagedIdentityCredential

            for attempt in self._get_retry_object():
                with attempt:
                    if self.databricks_conn.extra_dejson.get("use_azure_managed_identity", False):
                        client_id = self.databricks_conn.extra_dejson.get(
                            "azure_managed_identity_client_id", None
                        )
                        # Managed identity authenticates against the link-local IMDS endpoint
                        # (169.254.169.254), which must be reached directly and is unsupported behind a
                        # proxy, so the `proxies` extra is intentionally not forwarded here (unlike the
                        # ClientSecretCredential / DefaultAzureCredential paths, which call the public
                        # Entra ID endpoint and do receive the proxy kwargs).
                        token = ManagedIdentityCredential(client_id=client_id).get_token(
                            f"{resource}/.default"
                        )
                    else:
                        credential = ClientSecretCredential(
                            client_id=self._get_connection_attr("login"),
                            client_secret=self.databricks_conn.password,
                            tenant_id=self.databricks_conn.extra_dejson["azure_tenant_id"],
                            **self._get_azure_credential_kwargs(),
                        )
                        token = credential.get_token(f"{resource}/.default")
                    jsn = {
                        "access_token": token.token,
                        "token_type": "Bearer",
                        "expires_on": token.expires_on,
                    }
                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)
        except RetryError:
            raise AirflowException(f"API requests to Azure failed {self.retry_limit} times. Giving up.")
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return jsn["access_token"]

    async def _a_get_aad_token(self, resource: str) -> str:
        """
        Async version of `_get_aad_token()`.

        :param resource: resource to issue token to
        :return: AAD token, or raise an exception
        """
        aad_token = self.oauth_tokens.get(resource)
        if aad_token and self._is_oauth_token_valid(aad_token):
            return aad_token["access_token"]

        self.log.info("Existing AAD token is expired, or going to expire soon. Refreshing...")
        try:
            from azure.identity.aio import (
                ClientSecretCredential as AsyncClientSecretCredential,
                ManagedIdentityCredential as AsyncManagedIdentityCredential,
            )

            async for attempt in self._a_get_retry_object():
                with attempt:
                    if self.databricks_conn.extra_dejson.get("use_azure_managed_identity", False):
                        client_id = self.databricks_conn.extra_dejson.get(
                            "azure_managed_identity_client_id", None
                        )
                        # Managed identity authenticates against the link-local IMDS endpoint
                        # (169.254.169.254), which must be reached directly and is unsupported behind a
                        # proxy, so the `proxies` extra is intentionally not forwarded here (unlike the
                        # ClientSecretCredential / DefaultAzureCredential paths, which call the public
                        # Entra ID endpoint and do receive the proxy kwargs).
                        async with AsyncManagedIdentityCredential(client_id=client_id) as credential:
                            token = await credential.get_token(f"{resource}/.default")
                    else:
                        async with AsyncClientSecretCredential(
                            client_id=self._get_connection_attr("login"),
                            client_secret=self.databricks_conn.password,
                            tenant_id=self.databricks_conn.extra_dejson["azure_tenant_id"],
                            **self._get_azure_credential_kwargs(),
                        ) as credential:
                            token = await credential.get_token(f"{resource}/.default")
                    jsn = {
                        "access_token": token.token,
                        "token_type": "Bearer",
                        "expires_on": token.expires_on,
                    }
                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)
        except RetryError:
            raise AirflowException(f"API requests to Azure failed {self.retry_limit} times. Giving up.")
        except aiohttp.ClientResponseError as err:
            raise AirflowException(f"Response: {err.message}, Status Code: {err.status}")

        return jsn["access_token"]

    def _get_aad_token_for_default_az_credential(self, resource: str) -> str:
        """
        Get AAD token for given resource for workload identity.

        Supports managed identity or service principal auth.
        :param resource: resource to issue token to
        :return: AAD token, or raise an exception
        """
        aad_token = self.oauth_tokens.get(resource)
        if aad_token and self._is_oauth_token_valid(aad_token):
            return aad_token["access_token"]

        self.log.info("Existing AAD token is expired, or going to expire soon. Refreshing...")
        try:
            from azure.identity import DefaultAzureCredential

            for attempt in self._get_retry_object():
                with attempt:
                    # This only works in an Azure Kubernetes Service Cluster given the following environment variables:
                    # AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_FEDERATED_TOKEN_FILE
                    #
                    # While there is a WorkloadIdentityCredential class, the below class is advised by Microsoft
                    # https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview
                    token = DefaultAzureCredential(**self._get_azure_credential_kwargs()).get_token(
                        f"{resource}/.default"
                    )

                    jsn = {
                        "access_token": token.token,
                        "token_type": "Bearer",
                        "expires_on": token.expires_on,
                    }
                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)
        except RetryError:
            raise AirflowException(f"API requests to Azure failed {self.retry_limit} times. Giving up.")
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return token.token

    async def _a_get_aad_token_for_default_az_credential(self, resource: str) -> str:
        """
        Get AAD token for given resource for workload identity.

        Supports managed identity or service principal auth.
        :param resource: resource to issue token to
        :return: AAD token, or raise an exception
        """
        aad_token = self.oauth_tokens.get(resource)
        if aad_token and self._is_oauth_token_valid(aad_token):
            return aad_token["access_token"]

        self.log.info("Existing AAD token is expired, or going to expire soon. Refreshing...")
        try:
            from azure.identity.aio import (
                DefaultAzureCredential as AsyncDefaultAzureCredential,
            )

            for attempt in self._get_retry_object():
                with attempt:
                    # This only works in an Azure Kubernetes Service Cluster given the following environment variables:
                    # AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_FEDERATED_TOKEN_FILE
                    #
                    # While there is a WorkloadIdentityCredential class, the below class is advised by Microsoft
                    # https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview
                    token = await AsyncDefaultAzureCredential(
                        **self._get_azure_credential_kwargs()
                    ).get_token(f"{resource}/.default")

                    jsn = {
                        "access_token": token.token,
                        "token_type": "Bearer",
                        "expires_on": token.expires_on,
                    }
                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)
        except RetryError:
            raise AirflowException(f"API requests to Azure failed {self.retry_limit} times. Giving up.")
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return token.token

    @staticmethod
    def _is_jwt_token_valid(token: str) -> bool:
        """
        Check if a JWT token hasn't expired yet.

        Only the ``exp`` claim of the payload is inspected; the signature is not verified
        here because this check only decides whether the cached token can be reused --
        the token itself is verified by Databricks.

        :param token: JWT token string
        :return: true if the token is well-formed and expires later than the refresh
            lead time, false otherwise
        """
        try:
            payload = token.split(".")[1]
            payload += "=" * (-len(payload) % 4)
            decoded = json.loads(base64.urlsafe_b64decode(payload))
            return int(decoded["exp"]) > (int(time.time()) + TOKEN_REFRESH_LEAD_TIME)
        except (IndexError, KeyError, TypeError, ValueError):
            return False

    def _get_google_id_token(self) -> str:
        """
        Get a Google-signed OpenID Connect ID token.

        The token is issued for the audience configured in the ``google_id_token_audience``
        connection extra. If ``google_impersonated_service_account`` is set, the default
        credentials (e.g. from ``GOOGLE_APPLICATION_CREDENTIALS``) impersonate that service
        account through the IAM Credentials API; otherwise the token is fetched for the
        default credentials themselves.

        :return: Google ID token, or raise an exception
        """
        audience = self.databricks_conn.extra_dejson.get("google_id_token_audience")
        if not audience:
            raise AirflowException(
                "`google_id_token_audience` must be present in Connection extra "
                "when `use_google_id_token` is enabled"
            )
        impersonated_service_account = self.databricks_conn.extra_dejson.get(
            "google_impersonated_service_account"
        )
        resource = f"{audience}-{impersonated_service_account}"

        google_id_token = self.jwt_tokens.get(resource)
        if google_id_token and self._is_jwt_token_valid(google_id_token):
            return google_id_token

        self.log.info("Existing Google ID token is expired, or going to expire soon. Refreshing...")
        try:
            import google.auth
            from google.auth.transport.requests import AuthorizedSession, Request
            from google.oauth2 import id_token

            for attempt in self._get_retry_object():
                with attempt:
                    if impersonated_service_account:
                        credentials, _ = google.auth.default(scopes=DEFAULT_GCP_SCOPES)
                        authed_session = AuthorizedSession(credentials)
                        resp = authed_session.post(
                            GOOGLE_IMPERSONATED_ID_TOKEN_URL.format(
                                service_account=impersonated_service_account
                            ),
                            json={"audience": audience, "includeEmail": True},
                            timeout=self.token_timeout_seconds,
                        )
                        resp.raise_for_status()
                        google_id_token = resp.json().get("token")
                    else:
                        google_id_token = id_token.fetch_id_token(Request(), audience)
                    if not google_id_token:
                        raise AirflowException("Google ID token couldn't be obtained")
                    self.jwt_tokens[resource] = google_id_token
                    break
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(
                "The 'google-auth' library is required for Google ID token authentication. "
                "Install it with: pip install 'apache-airflow-providers-databricks[google]'"
            ) from e
        except RetryError:
            raise AirflowException(f"API requests to Google failed {self.retry_limit} times. Giving up.")
        except requests_exceptions.HTTPError as e:
            msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return google_id_token

    async def _a_get_google_id_token(self) -> str:
        """
        Async version of `_get_google_id_token()`.

        The Google auth libraries expose ID token fetching as blocking calls (their
        async helpers are not public API), so the synchronous implementation is
        offloaded to a worker thread -- the same approach used for supplied
        federation subject tokens in `_a_get_federation_subject_token()`.

        :return: Google ID token, or raise an exception
        """
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._get_google_id_token)

    def _get_aad_headers(self) -> dict:
        """
        Fill AAD headers if necessary (SPN is outside of the workspace).

        :return: dictionary with filled AAD headers
        """
        headers = {}
        if "azure_resource_id" in self.databricks_conn.extra_dejson:
            mgmt_token = self._get_aad_token(AZURE_MANAGEMENT_ENDPOINT)
            headers["X-Databricks-Azure-Workspace-Resource-Id"] = self.databricks_conn.extra_dejson[
                "azure_resource_id"
            ]
            headers["X-Databricks-Azure-SP-Management-Token"] = mgmt_token
        return headers

    async def _a_get_aad_headers(self) -> dict:
        """
        Async version of `_get_aad_headers()`.

        :return: dictionary with filled AAD headers
        """
        headers = {}
        if "azure_resource_id" in self.databricks_conn.extra_dejson:
            mgmt_token = await self._a_get_aad_token(AZURE_MANAGEMENT_ENDPOINT)
            headers["X-Databricks-Azure-Workspace-Resource-Id"] = self.databricks_conn.extra_dejson[
                "azure_resource_id"
            ]
            headers["X-Databricks-Azure-SP-Management-Token"] = mgmt_token
        return headers

    @staticmethod
    def _is_oauth_token_valid(token: dict, time_key="expires_on") -> bool:
        """
        Check if an OAuth token is valid and hasn't expired yet.

        :param sp_token: dict with properties of OAuth token
        :param time_key: name of the key that holds the time of expiration
        :return: true if token is valid, false otherwise
        """
        if "access_token" not in token or token.get("token_type", "") != "Bearer" or time_key not in token:
            raise AirflowException(f"Can't get necessary data from OAuth token: {token}")

        return int(token[time_key]) > (int(time.time()) + TOKEN_REFRESH_LEAD_TIME)

    def _get_k8s_jwt_token(self) -> str:
        """
        Get JWT token from Kubernetes.

        Supports two methods:
        1. Projected volume: reads token directly from configured path
        2. TokenRequest API: dynamically requests token from K8s API

        :return: JWT Service Account token string
        """
        if "k8s_projected_volume_token_path" in self.databricks_conn.extra_dejson:
            self.log.info("Using Kubernetes projected volume token")
            return self._get_k8s_projected_volume_token()

        self.log.info("Using Kubernetes TokenRequest API")
        return self._get_k8s_token_request_api()

    async def _a_get_k8s_jwt_token(self) -> str:
        """Async version of _get_k8s_jwt_token()."""
        if "k8s_projected_volume_token_path" in self.databricks_conn.extra_dejson:
            self.log.info("Using Kubernetes projected volume token")
            return await self._a_get_k8s_projected_volume_token()

        self.log.info("Using Kubernetes TokenRequest API")
        return await self._a_get_k8s_token_request_api()

    def _get_k8s_projected_volume_token(self) -> str:
        """
        Get JWT token from Kubernetes projected volume.

        Reads a pre-configured service account token from a projected volume.
        The token should be configured in the Pod spec with the desired audience
        and expiration settings.

        :return: JWT Service Account token string
        """
        projected_token_path: str = self.databricks_conn.extra_dejson["k8s_projected_volume_token_path"]

        try:
            with open(projected_token_path) as f:
                token = f.read().strip()

            if not token:
                raise AirflowException(f"Token file at {projected_token_path} is empty")

            self.log.debug("Successfully read token from projected volume at %s", projected_token_path)
            return token
        except FileNotFoundError as e:
            raise AirflowException(
                f"Kubernetes projected volume token not found at {projected_token_path}. "
                "Ensure your Pod has a projected volume configured with serviceAccountToken."
            ) from e
        except PermissionError as e:
            raise AirflowException(f"Permission denied reading token from {projected_token_path}") from e

    @staticmethod
    def _get_aiofiles():
        """
        Lazy-import aiofiles for async Kubernetes in-cluster authentication.

        :return: The aiofiles module.
        :raises AirflowOptionalProviderFeatureException: If aiofiles is not installed.
        """
        try:
            import aiofiles

            return aiofiles
        except ImportError as err:
            raise AirflowOptionalProviderFeatureException(
                "The 'aiofiles' library is required for async Kubernetes in-cluster authentication. "
                "Please install it with: pip install 'apache-airflow-providers-cncf-kubernetes'"
            ) from err

    async def _a_get_k8s_projected_volume_token(self) -> str:
        """Async version of _get_k8s_projected_volume_token()."""
        aiofiles = self._get_aiofiles()

        projected_token_path: str = self.databricks_conn.extra_dejson["k8s_projected_volume_token_path"]

        try:
            async with aiofiles.open(projected_token_path) as f:
                token = (await f.read()).strip()

            if not token:
                raise AirflowException(f"Token file at {projected_token_path} is empty")

            self.log.debug("Successfully read token from projected volume at %s", projected_token_path)
            return token
        except FileNotFoundError as e:
            raise AirflowException(
                f"Kubernetes projected volume token not found at {projected_token_path}. "
                "Ensure your Pod has a projected volume configured with serviceAccountToken."
            ) from e
        except PermissionError as e:
            raise AirflowException(f"Permission denied reading token from {projected_token_path}") from e

    @staticmethod
    def _build_k8s_token_request_payload(audience: str, expiration_seconds: int) -> dict[str, Any]:
        """
        Build the JSON payload for Kubernetes TokenRequest API.

        :param audience: The audience value for the JWT token
        :param expiration_seconds: Token expiration in seconds
        :return: TokenRequest API payload dictionary
        """
        return {
            "apiVersion": "authentication.k8s.io/v1",
            "kind": "TokenRequest",
            "spec": {
                "audiences": [audience],
                "expirationSeconds": expiration_seconds,
            },
        }

    def _get_k8s_token_request_api(self) -> str:
        """
        Get JWT token using Kubernetes TokenRequest API.

        Dynamically requests a service account token from the Kubernetes API server
        with custom audience and expiration settings.

        :return: JWT Service Account token string
        """
        audience = self.databricks_conn.extra_dejson.get("audience", DEFAULT_K8S_AUDIENCE)
        expiration_seconds = self.databricks_conn.extra_dejson.get("expiration_seconds", 3600)
        token_path = self.databricks_conn.extra_dejson.get(
            "k8s_token_path", DEFAULT_K8S_SERVICE_ACCOUNT_TOKEN_PATH
        )
        namespace_path = self.databricks_conn.extra_dejson.get(
            "k8s_namespace_path", DEFAULT_K8S_NAMESPACE_PATH
        )

        try:
            with open(token_path) as f:
                in_cluster_token = f.read().strip()

            with open(namespace_path) as f:
                namespace = f.read().strip()

            # Call Kubernetes TokenRequest API with the in-cluster token
            token_request_url = (
                f"{K8S_TOKEN_SERVICE_URL}/api/v1/namespaces/{namespace}/serviceaccounts/default/token"
            )

            for attempt in self._get_retry_object():
                with attempt:
                    resp = requests.post(
                        token_request_url,
                        headers={
                            "Authorization": f"Bearer {in_cluster_token}",
                            "Content-Type": "application/json",
                        },
                        json=self._build_k8s_token_request_payload(audience, expiration_seconds),
                        verify=K8S_CA_CERT_PATH,
                        timeout=self.token_timeout_seconds,
                    )
                    resp.raise_for_status()
                    try:
                        response_json = resp.json()
                        return response_json["status"]["token"]
                    except (JSONDecodeError, ValueError) as e:
                        raise AirflowException(
                            f"Invalid JSON response from Kubernetes API. Response: {resp.text[:500]}"
                        ) from e
                    except KeyError as e:
                        raise AirflowException(
                            f"Malformed Kubernetes token response: missing key '{e}'. "
                            f"Response: {resp.text[:500]}"
                        ) from e
        except FileNotFoundError as e:
            raise AirflowException(
                "Kubernetes service account token not found. "
                "This authentication method only works when running inside a Kubernetes cluster."
            ) from e
        except RetryError:
            raise AirflowException(
                f"Failed to get Kubernetes JWT token after {self.retry_limit} retries. Giving up."
            )
        except requests_exceptions.HTTPError as e:
            msg = f"Failed to get Kubernetes JWT token. Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        raise RuntimeError("Failed to get JWT token")

    async def _a_get_k8s_token_request_api(self) -> str:
        """Async version of _get_k8s_token_request_api()."""
        aiofiles = self._get_aiofiles()

        audience = self.databricks_conn.extra_dejson.get("audience", DEFAULT_K8S_AUDIENCE)
        expiration_seconds = self.databricks_conn.extra_dejson.get("expiration_seconds", 3600)
        token_path = self.databricks_conn.extra_dejson.get(
            "k8s_token_path", DEFAULT_K8S_SERVICE_ACCOUNT_TOKEN_PATH
        )
        namespace_path = self.databricks_conn.extra_dejson.get(
            "k8s_namespace_path", DEFAULT_K8S_NAMESPACE_PATH
        )

        try:
            async with aiofiles.open(token_path) as f:
                in_cluster_token = (await f.read()).strip()

            async with aiofiles.open(namespace_path) as f:
                namespace = (await f.read()).strip()

            # Call Kubernetes TokenRequest API with the in-cluster token
            token_request_url = (
                f"{K8S_TOKEN_SERVICE_URL}/api/v1/namespaces/{namespace}/serviceaccounts/default/token"
            )
            ssl_ctx = ssl.create_default_context(cafile=K8S_CA_CERT_PATH)

            async for attempt in self._a_get_retry_object():
                with attempt:
                    async with self._session.post(
                        token_request_url,
                        headers={
                            "Authorization": f"Bearer {in_cluster_token}",
                            "Content-Type": "application/json",
                        },
                        json=self._build_k8s_token_request_payload(audience, expiration_seconds),
                        ssl=ssl_ctx,
                        timeout=self.token_timeout_seconds,
                    ) as resp:
                        resp.raise_for_status()
                        try:
                            jsn = await resp.json()
                            return jsn["status"]["token"]
                        except (aiohttp.ContentTypeError, ValueError) as e:
                            # Try to read response text if JSON parsing failed
                            try:
                                response_text = await resp.text()
                            except Exception:
                                response_text = "unable to read response"
                            raise AirflowException(
                                f"Invalid JSON response from Kubernetes API. Response: {response_text[:500]}"
                            ) from e
                        except KeyError as e:
                            # Response body already consumed, use the parsed JSON for error message
                            raise AirflowException(
                                f"Malformed Kubernetes token response: missing key '{e}'. "
                                f"Response structure: {jsn}"
                            ) from e
        except FileNotFoundError as e:
            raise AirflowException(
                "Kubernetes service account token not found. "
                "This authentication method only works when running inside a Kubernetes cluster."
            ) from e
        except RetryError:
            raise AirflowException(
                f"Failed to get Kubernetes JWT token after {self.retry_limit} retries. Giving up."
            )
        except aiohttp.ClientResponseError as err:
            raise AirflowException(
                f"Failed to get Kubernetes JWT token. Response: {err.message}, Status Code: {err.status}"
            )
        raise RuntimeError("Failed to get JWT token")

    def _get_required_client_id(self) -> str:
        """
        Get and validate client_id for Kubernetes OIDC token federation.

        :return: Service principal client ID
        :raises AirflowException: If client_id is not provided
        """
        client_id = self.databricks_conn.extra_dejson.get("client_id")
        if not client_id:
            # see: https://github.com/kubernetes/kubernetes/issues/116638
            raise AirflowException(
                "client_id is required for Kubernetes OIDC token federation. "
                "Kubernetes service account tokens do not support custom claims, "
                "so service principal-level federation must be used. "
                "Please provide client_id in the connection extra parameters."
            )
        return client_id

    def _get_federation_subject_token(self) -> tuple[str, str | None]:
        """
        Resolve the OIDC JWT to exchange for a Databricks token (RFC 8693 ``subject_token``).

        Three subject-token sources are supported:

        * ``federated_token_provider`` -- a dotted path to a ``Callable[[], str]`` that returns
          the JWT. The token is obtained in-process and never written to disk, so a control
          plane can vend a short-lived, per-workload identity token for the exchange. ``client_id``
          is optional here: supply it in the extra for a service principal federation policy, or
          omit it for an account-wide federation policy.
        * AWS IAM (``federated_aws``) -- mint an AWS-signed OIDC JWT via AWS STS
          ``GetWebIdentityToken``, configured entirely from the connection extra
          (``aws_conn_id``/``aws_jwt_audience``/``aws_web_identity_token_duration``). ``client_id`` is
          optional, as with a supplied provider.
        * Kubernetes service account (default) -- read from the pod. ``client_id`` is required
          because Kubernetes service account tokens cannot carry custom claims, so only
          service-principal-level federation is possible; it is validated before the token is read.

        If more than one is configured, precedence is: supplied provider, then AWS, then Kubernetes
        (matching the dispatch order in :meth:`_get_token`).

        :return: a ``(subject_token, client_id)`` tuple; ``client_id`` is ``None`` when the exchange
            should omit it (account-wide federation policy).
        """
        provider = self.databricks_conn.extra_dejson.get("federated_token_provider")
        if provider:
            return self._resolve_supplied_subject_token(provider), self.databricks_conn.extra_dejson.get(
                "client_id"
            )
        if self._is_aws_federation():
            return self._get_aws_subject_token(), self.databricks_conn.extra_dejson.get("client_id")
        client_id = self._get_required_client_id()
        return self._get_k8s_jwt_token(), client_id

    async def _a_get_federation_subject_token(self) -> tuple[str, str | None]:
        """Async version of :meth:`_get_federation_subject_token`."""
        provider = self.databricks_conn.extra_dejson.get("federated_token_provider")
        if provider:
            # The provider is a synchronous callable that typically makes a blocking network call to
            # mint the token. Offload it to a worker thread so it can't stall the triggerer event loop.
            loop = asyncio.get_running_loop()
            subject_token = await loop.run_in_executor(None, self._resolve_supplied_subject_token, provider)
            return subject_token, self.databricks_conn.extra_dejson.get("client_id")
        if self._is_aws_federation():
            loop = asyncio.get_running_loop()
            subject_token = await loop.run_in_executor(None, self._get_aws_subject_token)
            return subject_token, self.databricks_conn.extra_dejson.get("client_id")
        client_id = self._get_required_client_id()
        return await self._a_get_k8s_jwt_token(), client_id

    def _is_aws_federation(self) -> bool:
        """Return whether the connection is configured for AWS IAM OIDC token federation."""
        return self.databricks_conn.login == "federated_aws" or self.databricks_conn.extra_dejson.get(
            "federated_aws", False
        )

    def _get_aws_subject_token(self) -> str:
        """
        Mint an AWS-signed OIDC JWT for the exchange via AWS STS ``GetWebIdentityToken``.

        Reads ``aws_conn_id``/``aws_jwt_audience``/``aws_web_identity_token_duration`` from the connection
        extra. The minted JWT's ``sub`` claim is the caller's IAM role ARN, matching the Databricks
        federation policy. See https://docs.databricks.com/aws/en/dev-tools/auth/provider-aws-iam.
        """
        try:
            from airflow.providers.amazon.aws.hooks.sts import StsHook
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(
                "The 'apache-airflow-providers-amazon' package (>=9.22.0) is required for AWS OIDC "
                "token federation. Install it with: pip install 'apache-airflow-providers-amazon>=9.22.0'"
            ) from e

        extra = self.databricks_conn.extra_dejson
        aws_conn_id = extra.get("aws_conn_id", "aws_default")
        audience = extra.get("aws_jwt_audience", DEFAULT_AWS_JWT_AUDIENCE)
        duration_seconds = int(
            extra.get("aws_web_identity_token_duration", DEFAULT_AWS_WEB_IDENTITY_TOKEN_DURATION)
        )

        sts_client = StsHook(aws_conn_id=aws_conn_id).get_conn()
        if not hasattr(sts_client, "get_web_identity_token"):
            raise AirflowOptionalProviderFeatureException(
                "The installed AWS SDK does not support 'sts:GetWebIdentityToken'. AWS IAM outbound "
                "identity federation requires boto3>=1.41.0 / botocore>=1.41.0 "
                "(apache-airflow-providers-amazon>=9.22.0)."
            )

        response = sts_client.get_web_identity_token(
            Audience=[audience],
            SigningAlgorithm="RS256",
            DurationSeconds=duration_seconds,
        )
        return response["WebIdentityToken"]

    def _resolve_supplied_subject_token(self, provider: str) -> str:
        """
        Import and invoke the ``federated_token_provider`` callable, returning its OIDC JWT.

        The dotted path is resolved and executed in-process; its return value is the RFC 8693
        ``subject_token`` and is never written to disk. Surrounding whitespace is stripped (matching
        the Kubernetes path), and a value that is not a non-empty string raises, so a misconfigured
        provider fails with a clear error rather than posting a blank or newline-padded
        ``subject_token`` to the exchange.
        """
        token_provider: Callable[[], str] = import_string(provider)
        token = token_provider()
        if not isinstance(token, str) or not token.strip():
            raise ValueError(f"federated_token_provider {provider!r} must return a non-empty string token.")
        return token.strip()

    def _build_federation_exchange_data(self, subject_token: str, client_id: str | None) -> dict[str, str]:
        """
        Build the RFC 8693 token-exchange form data.

        ``client_id`` is included when set -- required for Kubernetes/service principal federation,
        optional for a supplied provider -- and omitted for an account-wide federation policy.
        """
        data = {**TOKEN_EXCHANGE_DATA, "subject_token": subject_token}
        if client_id:
            data["client_id"] = client_id
        return data

    def _get_federated_databricks_token(self, resource: str) -> str:
        """
        Get a Databricks OAuth token by exchanging a federated OIDC JWT.

        Uses RFC 8693 token exchange to convert an OIDC subject token -- supplied by a
        ``federated_token_provider`` callable, AWS STS (``federated_aws``), or the pod's Kubernetes
        service account (see :meth:`_get_federation_subject_token`) -- into a Databricks OAuth token.

        :param resource: Databricks OIDC token exchange URL
        :return: Databricks OAuth access token
        """
        federated_token = self.oauth_tokens.get(resource)
        if federated_token and self._is_oauth_token_valid(federated_token):
            return federated_token["access_token"]

        self.log.info("Existing federated token is expired or missing. Fetching new token...")

        subject_token, client_id = self._get_federation_subject_token()

        # Prepare token exchange request following RFC 8693. The subject token is never logged --
        # it is a short-lived credential.
        token_exchange_url = resource
        data = self._build_federation_exchange_data(subject_token, client_id)

        try:
            for attempt in self._get_retry_object():
                with attempt:
                    resp = requests.post(
                        token_exchange_url,
                        data=data,
                        headers={
                            **self.user_agent_header,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=self.token_timeout_seconds,
                        **self._get_requests_kwargs(),
                    )
                    resp.raise_for_status()
                    jsn = resp.json()
                    jsn["expires_on"] = int(time.time() + jsn["expires_in"])

                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except RetryError:
            raise AirflowException(
                f"Failed to exchange the federated OIDC token for a Databricks token after {self.retry_limit} retries. Giving up."
            )
        except requests_exceptions.HTTPError as e:
            msg = f"Failed to exchange the federated OIDC token for a Databricks token. Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
            raise AirflowException(msg)

        return jsn["access_token"]

    async def _a_get_federated_databricks_token(self, resource: str) -> str:
        """Async version of _get_federated_databricks_token()."""
        federated_token = self.oauth_tokens.get(resource)
        if federated_token and self._is_oauth_token_valid(federated_token):
            return federated_token["access_token"]

        self.log.info("Existing federated token is expired or missing. Fetching new token...")

        subject_token, client_id = await self._a_get_federation_subject_token()

        # Prepare token exchange request following RFC 8693. The subject token is never logged --
        # it is a short-lived credential.
        token_exchange_url = resource
        data = self._build_federation_exchange_data(subject_token, client_id)

        try:
            async for attempt in self._a_get_retry_object():
                with attempt:
                    async with self._session.post(
                        token_exchange_url,
                        data=data,
                        headers={
                            **self.user_agent_header,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=self.token_timeout_seconds,
                        **self._get_aiohttp_kwargs(token_exchange_url),
                    ) as resp:
                        resp.raise_for_status()
                        jsn = await resp.json()
                        jsn["expires_on"] = int(time.time() + jsn["expires_in"])

                    self._is_oauth_token_valid(jsn)
                    self.oauth_tokens[resource] = jsn
                    break
        except RetryError:
            raise AirflowException(
                f"Failed to exchange the federated OIDC token for a Databricks token after {self.retry_limit} retries. Giving up."
            )
        except aiohttp.ClientResponseError as err:
            raise AirflowException(
                f"Failed to exchange the federated OIDC token for a Databricks token. Response: {err.message}, Status Code: {err.status}"
            )

        return jsn["access_token"]

    def _check_azure_metadata_service(self) -> None:
        """
        Check for Azure Metadata Service (with caching).

        https://docs.microsoft.com/en-us/azure/virtual-machines/linux/instance-metadata-service
        """
        if self._metadata_cache and time.time() < self._metadata_expiry:
            return
        try:
            for attempt in self._get_retry_object():
                with attempt:
                    response = requests.get(
                        AZURE_METADATA_SERVICE_INSTANCE_URL,
                        params={"api-version": "2021-02-01"},
                        headers={"Metadata": "true"},
                        timeout=2,
                    )
                    response.raise_for_status()
                    response_json = response.json()

                    self._validate_azure_metadata_service(response_json)
                    self._metadata_cache = response_json
                    self._metadata_expiry = time.time() + self._metadata_ttl
                    break
        except RetryError:
            raise ConnectionError(f"Failed to reach Azure Metadata Service after {self.retry_limit} retries.")
        except (requests_exceptions.RequestException, ValueError) as e:
            raise ConnectionError(f"Can't reach Azure Metadata Service: {e}")

    async def _a_check_azure_metadata_service(self):
        """Async version of `_check_azure_metadata_service()`."""
        if self._metadata_cache and time.time() < self._metadata_expiry:
            return
        try:
            async for attempt in self._a_get_retry_object():
                with attempt:
                    async with self._session.get(
                        url=AZURE_METADATA_SERVICE_INSTANCE_URL,
                        params={"api-version": "2021-02-01"},
                        headers={"Metadata": "true"},
                        timeout=2,
                    ) as resp:
                        resp.raise_for_status()
                        response_json = await resp.json()
                    self._validate_azure_metadata_service(response_json)
                    self._metadata_cache = response_json
                    self._metadata_expiry = time.time() + self._metadata_ttl
                    break
        except RetryError:
            raise ConnectionError(f"Failed to reach Azure Metadata Service after {self.retry_limit} retries.")
        except (aiohttp.ClientError, ValueError) as e:
            raise ConnectionError(f"Can't reach Azure Metadata Service: {e}")

    def _validate_azure_metadata_service(self, response_json: dict) -> None:
        if "compute" not in response_json or "azEnvironment" not in response_json["compute"]:
            raise ValueError(
                f"Was able to fetch some metadata, but it doesn't look like Azure Metadata: {response_json}"
            )

    def _get_token(self, raise_error: bool = False) -> str | None:
        if "token" in self.databricks_conn.extra_dejson:
            self.log.info(
                "Using token auth. For security reasons, please set token in Password field instead of extra"
            )
            return self.databricks_conn.extra_dejson["token"]
        if not self.databricks_conn.login and self.databricks_conn.password:
            self.log.debug("Using token auth.")
            return self.databricks_conn.password
        if "azure_tenant_id" in self.databricks_conn.extra_dejson:
            if self.databricks_conn.login == "" or self.databricks_conn.password == "":
                raise AirflowException("Azure SPN credentials aren't provided")
            self.log.debug("Using AAD Token for SPN.")
            return self._get_aad_token(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get("use_azure_managed_identity", False):
            self.log.debug("Using AAD Token for managed identity.")
            self._check_azure_metadata_service()
            return self._get_aad_token(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get(DEFAULT_AZURE_CREDENTIAL_SETTING_KEY, False):
            self.log.debug("Using default Azure Credential authentication.")
            return self._get_aad_token_for_default_az_credential(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get(GOOGLE_ID_TOKEN_SETTING_KEY, False):
            self.log.debug("Using Google ID Token.")
            return self._get_google_id_token()
        if self.databricks_conn.extra_dejson.get("service_principal_oauth", False):
            if self.databricks_conn.login == "" or self.databricks_conn.password == "":
                raise AirflowException("Service Principal credentials aren't provided")
            self.log.debug("Using Service Principal Token.")
            return self._get_sp_token(self._get_oidc_token_service_url())
        if self.databricks_conn.extra_dejson.get("federated_token_provider"):
            self.log.debug("Using OIDC token federation with a supplied token provider.")
            return self._get_federated_databricks_token(self._get_oidc_token_service_url())
        if self._is_aws_federation():
            self.log.debug("Using AWS IAM OIDC token federation.")
            return self._get_federated_databricks_token(self._get_oidc_token_service_url())
        if self.databricks_conn.login == "federated_k8s" or self.databricks_conn.extra_dejson.get(
            "federated_k8s", False
        ):
            self.log.debug("Using Kubernetes OIDC token federation.")
            return self._get_federated_databricks_token(self._get_oidc_token_service_url())
        if raise_error:
            raise AirflowException("Token authentication isn't configured")

        return None

    async def _a_get_token(self, raise_error: bool = False) -> str | None:
        if "token" in self.databricks_conn.extra_dejson:
            self.log.info(
                "Using token auth. For security reasons, please set token in Password field instead of extra"
            )
            return self.databricks_conn.extra_dejson["token"]
        if not self.databricks_conn.login and self.databricks_conn.password:
            self.log.debug("Using token auth.")
            return self.databricks_conn.password
        if "azure_tenant_id" in self.databricks_conn.extra_dejson:
            if self.databricks_conn.login == "" or self.databricks_conn.password == "":
                raise AirflowException("Azure SPN credentials aren't provided")
            self.log.debug("Using AAD Token for SPN.")
            return await self._a_get_aad_token(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get("use_azure_managed_identity", False):
            self.log.debug("Using AAD Token for managed identity.")
            await self._a_check_azure_metadata_service()
            return await self._a_get_aad_token(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get(DEFAULT_AZURE_CREDENTIAL_SETTING_KEY, False):
            self.log.debug("Using AzureDefaultCredential for authentication.")

            return await self._a_get_aad_token_for_default_az_credential(DEFAULT_DATABRICKS_SCOPE)
        if self.databricks_conn.extra_dejson.get(GOOGLE_ID_TOKEN_SETTING_KEY, False):
            self.log.debug("Using Google ID Token.")
            return await self._a_get_google_id_token()
        if self.databricks_conn.extra_dejson.get("service_principal_oauth", False):
            if self.databricks_conn.login == "" or self.databricks_conn.password == "":
                raise AirflowException("Service Principal credentials aren't provided")
            self.log.debug("Using Service Principal Token.")
            return await self._a_get_sp_token(self._get_oidc_token_service_url())
        if self.databricks_conn.extra_dejson.get("federated_token_provider"):
            self.log.debug("Using OIDC token federation with a supplied token provider.")
            return await self._a_get_federated_databricks_token(self._get_oidc_token_service_url())
        if self._is_aws_federation():
            self.log.debug("Using AWS IAM OIDC token federation.")
            return await self._a_get_federated_databricks_token(self._get_oidc_token_service_url())
        if self.databricks_conn.login == "federated_k8s" or self.databricks_conn.extra_dejson.get(
            "federated_k8s", False
        ):
            self.log.debug("Using Kubernetes OIDC token federation.")
            return await self._a_get_federated_databricks_token(self._get_oidc_token_service_url())
        if raise_error:
            raise AirflowException("Token authentication isn't configured")

        return None

    def _log_request_error(self, attempt_num: int, error: str) -> None:
        self.log.error("Attempt %s API Request to Databricks failed with reason: %s", attempt_num, error)

    def _get_oidc_token_service_url(self) -> str:
        """
        Construct the OIDC token service URL for Databricks.

        :return: Full URL to the OIDC token service endpoint
        """
        return OIDC_TOKEN_SERVICE_URL.format(f"https://{self.host}")

    def _endpoint_url(self, endpoint):
        port = f":{self.databricks_conn.port}" if self.databricks_conn.port else ""
        schema = self.databricks_conn.schema or "https"
        return f"{schema}://{self.host}{port}/{endpoint}"

    def _do_api_call(
        self,
        endpoint_info: tuple[str, str],
        json: dict[str, Any] | None = None,
        wrap_http_errors: bool = True,
    ):
        """
        Perform an API call with retries.

        :param endpoint_info: Tuple of method and endpoint
        :param json: Parameters for this API call.
        :return: If the api call returns a OK status code,
            this function returns the response in JSON. Otherwise,
            we throw an AirflowException.
        """
        method, endpoint = endpoint_info

        # Automatically prepend 'api/' prefix to all endpoint paths
        full_endpoint = f"api/{endpoint}"
        url = self._endpoint_url(full_endpoint)

        aad_headers = self._get_aad_headers()
        headers = {**self.user_agent_header, **aad_headers}

        auth: AuthBase
        token = self._get_token()
        if token:
            auth = _TokenAuth(token)
        else:
            self.log.info("Using basic auth.")
            auth = HTTPBasicAuth(self._get_connection_attr("login"), self.databricks_conn.password)

        request_func: Any
        if method == "GET":
            request_func = requests.get
        elif method == "POST":
            request_func = requests.post
        elif method == "PATCH":
            request_func = requests.patch
        elif method == "DELETE":
            request_func = requests.delete
        else:
            raise AirflowException("Unexpected HTTP Method: " + method)

        try:
            for attempt in self._get_retry_object():
                with attempt:
                    self.log.debug(
                        "Initiating %s request to %s with payload: %s, headers: %s",
                        method,
                        url,
                        json,
                        headers,
                    )
                    response = request_func(
                        url,
                        json=json if method in ("POST", "PATCH") else None,
                        params=json if method == "GET" else None,
                        auth=auth,
                        headers=headers,
                        timeout=self.timeout_seconds,
                        **self._get_requests_kwargs(),
                    )
                    self.log.debug("Response Status Code: %s", response.status_code)
                    self.log.debug("Response text: %s", response.text)
                    response.raise_for_status()
                    return response.json()
        except RetryError as e:
            raise AirflowException(
                f"API requests to Databricks failed {self.retry_limit} times "
                f"(last error: {_describe_last_retry_error(e)}). Giving up."
            ) from e
        except requests_exceptions.HTTPError as e:
            if wrap_http_errors:
                msg = f"Response: {e.response.content.decode()}, Status Code: {e.response.status_code}"
                raise DatabricksApiError(
                    msg,
                    http_status_code=e.response.status_code,
                    error_code=self._get_error_code(e) or None,
                ) from e
            raise

    async def _a_do_api_call(self, endpoint_info: tuple[str, str], json: dict[str, Any] | None = None):
        """
        Async version of `_do_api_call()`.

        :param endpoint_info: Tuple of method and endpoint
        :param json: Parameters for this API call.
        :return: If the api call returns a OK status code,
            this function returns the response in JSON. Otherwise, throw an AirflowException.
        """
        await self._a_cache_databricks_conn()
        method, endpoint = endpoint_info

        full_endpoint = f"api/{endpoint}"
        url = self._endpoint_url(full_endpoint)

        aad_headers = await self._a_get_aad_headers()
        headers = {**self.user_agent_header, **aad_headers}

        auth: aiohttp.BasicAuth
        token = await self._a_get_token()
        if token:
            auth = BearerAuth(token)
        else:
            self.log.info("Using basic auth.")
            auth = aiohttp.BasicAuth(self._get_connection_attr("login"), self.databricks_conn.password)

        request_func: Any
        if method == "GET":
            request_func = self._session.get
        elif method == "POST":
            request_func = self._session.post
        elif method == "PATCH":
            request_func = self._session.patch
        else:
            raise AirflowException("Unexpected HTTP Method: " + method)
        try:
            async for attempt in self._a_get_retry_object():
                with attempt:
                    self.log.debug(
                        "Initiating %s request to %s with payload: %s, headers: %s",
                        method,
                        url,
                        json,
                        headers,
                    )
                    async with request_func(
                        url,
                        json=json,
                        auth=auth,
                        headers={**headers, **self.user_agent_header},
                        timeout=self.timeout_seconds,
                        **self._get_aiohttp_kwargs(url),
                    ) as response:
                        self.log.debug("Response Status Code: %s", response.status)
                        self.log.debug("Response text: %s", response.text)
                        response.raise_for_status()
                        return await response.json()
        except RetryError as e:
            raise AirflowException(
                f"API requests to Databricks failed {self.retry_limit} times "
                f"(last error: {_describe_last_retry_error(e)}). Giving up."
            ) from e
        except aiohttp.ClientResponseError as err:
            raise DatabricksApiError(
                f"Response: {err.message}, Status Code: {err.status}", http_status_code=err.status
            ) from err

    @staticmethod
    def _get_error_code(exception: BaseException) -> str:
        if isinstance(exception, requests_exceptions.HTTPError):
            try:
                jsn = exception.response.json()
                return jsn.get("error_code", "")
            except JSONDecodeError:
                pass

        return ""

    @staticmethod
    def _retryable_error(exception: BaseException) -> bool:
        if isinstance(exception, requests_exceptions.RequestException):
            if isinstance(exception, (requests_exceptions.ConnectionError, requests_exceptions.Timeout)) or (
                exception.response is not None
                and (
                    exception.response.status_code >= 500
                    or exception.response.status_code == 429
                    or (
                        exception.response.status_code == 400
                        and BaseDatabricksHook._get_error_code(exception) == "COULD_NOT_ACQUIRE_LOCK"
                    )
                )
            ):
                return True

        if isinstance(exception, aiohttp.ClientResponseError):
            if exception.status >= 500 or exception.status == 429:
                return True

        if isinstance(exception, (ClientConnectorError, TimeoutError)):
            return True

        return False


class _TokenAuth(AuthBase):
    """
    Helper class for requests Auth field.

    AuthBase requires you to implement the ``__call__``
    magic function.
    """

    def __init__(self, token: str) -> None:
        self.token = token

    def __call__(self, r: PreparedRequest) -> PreparedRequest:
        r.headers["Authorization"] = "Bearer " + self.token
        return r


class BearerAuth(aiohttp.BasicAuth):
    """aiohttp only ships BasicAuth, for Bearer auth we need a subclass of BasicAuth."""

    def __new__(cls, token: str) -> BearerAuth:
        return super().__new__(cls, token)  # type: ignore

    def __init__(self, token: str) -> None:
        self.token = token

    def encode(self) -> str:
        return f"Bearer {self.token}"
