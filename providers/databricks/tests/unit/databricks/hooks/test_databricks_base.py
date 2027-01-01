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

import json
from datetime import datetime, timedelta
from unittest import mock

import aiohttp
import pytest
import requests
import time_machine
from aiohttp.client_exceptions import ClientConnectorError
from aiohttp.client_reqrep import ConnectionKey
from requests import Response, exceptions as requests_exceptions
from requests.auth import HTTPBasicAuth
from tenacity import AsyncRetrying, Future, RetryError, retry_if_exception, stop_after_attempt, wait_fixed

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException
from airflow.providers.databricks.hooks.databricks_base import (
    DEFAULT_AZURE_CREDENTIAL_SETTING_KEY,
    DEFAULT_DATABRICKS_SCOPE,
    K8S_CA_CERT_PATH,
    TOKEN_REFRESH_LEAD_TIME,
    BaseDatabricksHook,
    DatabricksProxyConfigurationError,
)

DEFAULT_CONN_ID = "databricks_default"
PROXIES = {"http": "http://proxy.example.com:8080", "https": "http://proxy.example.com:8443"}

_SUPPLIED_JWT = "supplied_oidc_jwt"


def _supplied_token_provider() -> str:
    """Module-level ``federated_token_provider`` callable used in tests (in-process token source)."""
    return _SUPPLIED_JWT


# Real, importable dotted path to the callable above, resolved the same way ``import_string`` will.
_SUPPLIED_TOKEN_PROVIDER_PATH = (
    f"{_supplied_token_provider.__module__}.{_supplied_token_provider.__qualname__}"
)


def _empty_token_provider() -> str:
    """A misconfigured ``federated_token_provider`` that returns an empty token (tests validation)."""
    return ""


_EMPTY_TOKEN_PROVIDER_PATH = f"{_empty_token_provider.__module__}.{_empty_token_provider.__qualname__}"


def _whitespace_token_provider() -> str:
    """A misconfigured provider that returns a whitespace-only token (tests the strip guard)."""
    return "  \t\n"


_WHITESPACE_TOKEN_PROVIDER_PATH = (
    f"{_whitespace_token_provider.__module__}.{_whitespace_token_provider.__qualname__}"
)


def _padded_token_provider() -> str:
    """A provider that returns a valid token with surrounding whitespace (e.g. a trailing newline)."""
    return f"  {_SUPPLIED_JWT}\n"


_PADDED_TOKEN_PROVIDER_PATH = f"{_padded_token_provider.__module__}.{_padded_token_provider.__qualname__}"


def _build_async_context_manager(value):
    return mock.MagicMock(
        __aenter__=mock.AsyncMock(spec=["__call__"], return_value=value),
        __aexit__=mock.AsyncMock(spec=["__call__"], return_value=None),
        spec=["__aenter__", "__aexit__"],
    )


def _create_aiohttp_response_mock():
    response = mock.create_autospec(aiohttp.ClientResponse, instance=True)
    response.__aenter__.return_value = response
    return response


def _build_sync_context_manager():
    context_manager = mock.MagicMock(spec=["__enter__", "__exit__"])
    context_manager.__enter__.return_value = None
    context_manager.__exit__.return_value = None
    return context_manager


class TestBaseDatabricksHook:
    def test_init_exception(self):
        """
        Tests handling incorrect parameters passed to ``__init__``
        """
        with pytest.raises(ValueError, match="Retry limit must be greater than or equal to 1"):
            BaseDatabricksHook(databricks_conn_id=DEFAULT_CONN_ID, retry_limit=0)

    def test_init_with_custom_params(self):
        custom_conn_id = "custom_databricks_conn"
        custom_timeout = 300
        custom_retry_limit = 5
        custom_retry_delay = 2.5
        custom_retry_args = {"stop": "custom_stop", "wait": "custom_wait"}
        custom_caller = "CustomOperator"

        hook = BaseDatabricksHook(
            databricks_conn_id=custom_conn_id,
            timeout_seconds=custom_timeout,
            retry_limit=custom_retry_limit,
            retry_delay=custom_retry_delay,
            retry_args=custom_retry_args,
            caller=custom_caller,
        )

        assert hook.databricks_conn_id == custom_conn_id
        assert hook.timeout_seconds == custom_timeout
        assert hook.retry_limit == custom_retry_limit
        assert hook.retry_delay == custom_retry_delay
        assert hook.caller == custom_caller
        assert hook.oauth_tokens == {}
        assert hook.token_timeout_seconds == 10
        assert "stop" in hook.retry_args
        assert "wait" in hook.retry_args
        assert "retry" in hook.retry_args
        assert "after" in hook.retry_args

    def test_init_with_default_params(self):
        hook = BaseDatabricksHook()

        assert hook.databricks_conn_id == "databricks_default"
        assert hook.timeout_seconds == 180
        assert hook.retry_limit == 3
        assert hook.retry_delay == 1.0
        assert hook.caller == "Unknown"
        assert hook.oauth_tokens == {}
        assert hook.token_timeout_seconds == 10
        assert "stop" in hook.retry_args
        assert "wait" in hook.retry_args
        assert "retry" in hook.retry_args
        assert "after" in hook.retry_args

    @pytest.mark.parametrize(
        ("input_url", "expected_host"),
        [
            ("https://xx.cloud.databricks.com", "xx.cloud.databricks.com"),
            ("http://xx.cloud.databricks.com", "xx.cloud.databricks.com"),
            ("xx.cloud.databricks.com", "xx.cloud.databricks.com"),
            ("https://my-workspace.cloud.databricks.com", "my-workspace.cloud.databricks.com"),
            ("http://my-workspace.cloud.databricks.com", "my-workspace.cloud.databricks.com"),
            ("https://xx.cloud.databricks.com:443", "xx.cloud.databricks.com"),
            ("http://xx.cloud.databricks.com:80", "xx.cloud.databricks.com"),
            ("https://xx.cloud.databricks.com/path", "xx.cloud.databricks.com"),
        ],
    )
    def test_parse_host(self, input_url, expected_host):
        assert BaseDatabricksHook._parse_host(input_url) == expected_host

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_proxies_from_extra(self, mock_conn):
        mock_conn.return_value = Connection(extra={"proxies": PROXIES})
        hook = BaseDatabricksHook()

        assert hook.proxies == PROXIES
        assert hook._get_requests_kwargs() == {"proxies": PROXIES}
        assert hook._get_azure_credential_kwargs() == {"proxies": PROXIES}

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_aiohttp_proxy_uses_request_scheme(self, mock_conn):
        mock_conn.return_value = Connection(extra={"proxies": PROXIES})
        hook = BaseDatabricksHook()

        assert hook._get_aiohttp_kwargs("https://example.databricks.com/api") == {"proxy": PROXIES["https"]}
        assert hook._get_aiohttp_kwargs("http://example.databricks.com/api") == {"proxy": PROXIES["http"]}

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_aiohttp_proxy_returns_empty_kwargs_without_matching_scheme(self, mock_conn):
        mock_conn.return_value = Connection(extra={"proxies": {"http": PROXIES["http"]}})
        hook = BaseDatabricksHook()

        assert hook._get_aiohttp_kwargs("https://example.databricks.com/api") == {}

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @pytest.mark.parametrize(
        ("proxies", "message"),
        [
            ("http://proxy.example.com:8080", "must be a JSON object"),
            ({"ftp": "http://proxy.example.com:8080"}, "only supports 'http' and 'https' keys"),
            ({"https": ""}, "values must be non-empty strings"),
            ({"https": 8080}, "values must be non-empty strings"),
        ],
    )
    def test_proxies_invalid_extra_raises(self, mock_conn, proxies, message):
        mock_conn.return_value = Connection(extra={"proxies": proxies})
        hook = BaseDatabricksHook()

        with pytest.raises(DatabricksProxyConfigurationError, match=message):
            hook.proxies

    @mock.patch("requests.post", autospec=True)
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_get_sp_token(self, mock_post):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        mock_response.json.return_value = {
            "access_token": "test_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        mock_response.raise_for_status.return_value = None
        mock_post.return_value = mock_response
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.login = "client_id"
        mock_conn.password = "client_secret"
        mock_conn.extra_dejson = {}
        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        resource = ""
        token = hook._get_sp_token(resource)

        assert token == "test_token"
        assert resource in hook.oauth_tokens
        assert hook.oauth_tokens[resource]["access_token"] == "test_token"
        assert hook.oauth_tokens[resource]["expires_on"] == expiry_date
        mock_post.assert_called_once_with(
            resource,
            auth=HTTPBasicAuth("client_id", "client_secret"),
            data="grant_type=client_credentials&scope=all-apis",
            headers={
                "User-Agent": "test-agent",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            timeout=hook.token_timeout_seconds,
        )

    @pytest.mark.parametrize(
        ("scope", "expected_data"),
        [
            ("jobs", "grant_type=client_credentials&scope=jobs"),
            ("  jobs  ", "grant_type=client_credentials&scope=jobs"),
            ("jobs clusters", "grant_type=client_credentials&scope=jobs+clusters"),
        ],
    )
    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_with_configured_scope(self, mock_post, scope, expected_data):
        mock_post.return_value.json.return_value = {
            "access_token": "test_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        hook = BaseDatabricksHook()
        hook.databricks_conn = Connection(
            login="client_id", password="client_secret", extra={"service_principal_oauth_scope": scope}
        )
        hook.user_agent_header = {"User-Agent": "test-agent"}

        assert hook._get_sp_token("") == "test_token"
        assert mock_post.call_args.kwargs["data"] == expected_data

    @pytest.mark.parametrize("scope", ["", "   ", ["jobs"], None])
    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_invalid_scope_raises(self, mock_post, scope):
        hook = BaseDatabricksHook()
        hook.databricks_conn = Connection(
            login="client_id", password="client_secret", extra={"service_principal_oauth_scope": scope}
        )

        with pytest.raises(ValueError, match="'service_principal_oauth_scope' must be a non-empty string"):
            hook._get_sp_token("")
        mock_post.assert_not_called()

    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_rejected_scope_does_not_fall_back(self, mock_post):
        mock_response = mock.Mock(spec=requests.Response)
        mock_response.status_code = 403
        mock_response.content.decode.return_value = "access_denied"
        http_error = requests_exceptions.HTTPError()
        http_error.response = mock_response
        mock_post.side_effect = http_error
        hook = BaseDatabricksHook()
        hook.databricks_conn = Connection(
            login="client_id", password="client_secret", extra={"service_principal_oauth_scope": "jobs"}
        )
        hook.user_agent_header = {"User-Agent": "test-agent"}

        with pytest.raises(AirflowException, match="Response: access_denied, Status Code: 403"):
            hook._get_sp_token("")
        mock_post.assert_called_once()
        assert mock_post.call_args.kwargs["data"] == "grant_type=client_credentials&scope=jobs"

    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_cached_valid(self, mock_post):
        hook = BaseDatabricksHook()
        resource = ""
        hook.oauth_tokens[resource] = {"access_token": "cached_token", "expires_on": 10}
        with mock.patch.object(hook, "_is_oauth_token_valid", return_value=True, autospec=True):
            token = hook._get_sp_token(resource)
        assert token == "cached_token"
        mock_post.assert_not_called()

    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_http_error(self, mock_post):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.status_code = 401
        mock_response.content.decode.return_value = "Unauthorized"
        http_error = requests_exceptions.HTTPError()
        http_error.response = mock_response
        mock_post.side_effect = http_error
        hook = BaseDatabricksHook()
        hook.databricks_conn = mock.Mock(spec=Connection)
        hook.databricks_conn.login = "client_id"
        hook.databricks_conn.password = "client_secret"
        hook.databricks_conn.extra_dejson = {}
        hook.user_agent_header = {"User-Agent": "test-agent"}
        resource = ""
        with pytest.raises(AirflowException, match="Response: Unauthorized, Status Code: 401"):
            hook._get_sp_token(resource)

    @mock.patch("requests.post", autospec=True)
    def test_get_sp_token_retry_error(self, mock_post):
        mock_post.side_effect = requests_exceptions.ConnectionError("Connection failed")
        hook = BaseDatabricksHook(retry_limit=2)
        hook.databricks_conn = mock.Mock(spec=Connection)
        hook.databricks_conn.login = "client_id"
        hook.databricks_conn.password = "client_secret"
        hook.databricks_conn.extra_dejson = {}
        hook.user_agent_header = {"User-Agent": "test-agent"}
        resource = ""

        with pytest.raises(
            AirflowException,
            match=r"API requests to Databricks failed 2 times \(last error: Connection failed\)\. Giving up\.",
        ):
            hook._get_sp_token(resource)

    @pytest.mark.asyncio
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_get_sp_token(self, mock_post):
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        mock_response = mock.create_autospec(aiohttp.ClientResponse, instance=True)
        mock_response.raise_for_status.return_value = None
        mock_response.json.return_value = {
            "access_token": "async_test_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        mock_post.return_value = _build_async_context_manager(mock_response)
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.login = "client_id"
        mock_conn.password = "client_secret"
        mock_conn.extra_dejson = {}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10
        async with aiohttp.ClientSession() as session:
            hook._session = session

            async def mock_retry_generator():
                yield _build_sync_context_manager()

            hook._a_get_retry_object = mock.Mock(
                return_value=mock_retry_generator(), spec=hook._a_get_retry_object
            )
            hook._is_oauth_token_valid = mock.Mock(return_value=False, spec=hook._is_oauth_token_valid)
            resource = ""
            token = await hook._a_get_sp_token(resource)
            assert token == "async_test_token"
            assert resource in hook.oauth_tokens
            assert hook.oauth_tokens[resource]["access_token"] == "async_test_token"
            assert hook.oauth_tokens[resource]["expires_on"] == expiry_date

            mock_post.assert_called_once_with(
                resource,
                auth=aiohttp.BasicAuth("client_id", "client_secret"),
                data="grant_type=client_credentials&scope=all-apis",
                headers={
                    "User-Agent": "test-agent",
                    "Content-Type": "application/x-www-form-urlencoded",
                },
                timeout=10,
            )

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", autospec=True)
    async def test_a_get_sp_token_with_configured_scope(self, mock_post):
        mock_response = mock.AsyncMock(spec=aiohttp.ClientResponse)
        mock_response.__aenter__.return_value = mock_response
        mock_response.raise_for_status.return_value = None
        mock_response.json.return_value = {
            "access_token": "async_test_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        mock_post.return_value = mock_response
        hook = BaseDatabricksHook()
        hook.databricks_conn = Connection(
            login="client_id", password="client_secret", extra={"service_principal_oauth_scope": "jobs"}
        )
        hook.user_agent_header = {"User-Agent": "test-agent"}
        async with aiohttp.ClientSession() as session:
            hook._session = session
            assert await hook._a_get_sp_token("") == "async_test_token"

        assert mock_post.call_args.kwargs["data"] == "grant_type=client_credentials&scope=jobs"

    @pytest.mark.asyncio
    @mock.patch("time.time", return_value=0, autospec=True)
    async def test_a_get_sp_token_retry_error(self, mock_time):
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.login = "client_id"
        mock_conn.password = "client_secret"
        mock_conn.extra_dejson = {}
        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10
        hook.retry_limit = 3
        if not hasattr(hook, "oauth_tokens"):
            hook.oauth_tokens = {}
        hook._is_oauth_token_valid = mock.Mock(return_value=False, spec=hook._is_oauth_token_valid)
        mock_session = mock.AsyncMock(spec=aiohttp.ClientSession)
        hook._session = mock_session

        async def patched_method(resource: str) -> str:
            sp_token = hook.oauth_tokens.get(resource)
            if sp_token and hook._is_oauth_token_valid(sp_token):
                return sp_token["access_token"]
            try:
                future = Future(attempt_number=3)
                raise RetryError(future)
            except RetryError:
                raise AirflowException(
                    f"API requests to Databricks failed {hook.retry_limit} times. Giving up."
                )

        hook._a_get_sp_token = patched_method
        resource = ""
        with pytest.raises(AirflowException) as exc_info:
            await hook._a_get_sp_token(resource)
        assert "API requests to Databricks failed 3 times. Giving up." in str(exc_info.value)

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_get_sp_token_cached_valid_token(self, mock_post):
        hook = BaseDatabricksHook()
        resource = "https://test.databricks.com/oidc/v1/token"
        hook.oauth_tokens = {resource: {"access_token": "cached_token", "expires_on": 2000}}
        async with aiohttp.ClientSession() as session:
            hook._session = session
            with mock.patch.object(hook, "_is_oauth_token_valid", return_value=True, autospec=True):
                token = await hook._a_get_sp_token(resource)
            assert token == "cached_token"
            mock_post.assert_not_called()

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_valid_token_not_expired(self):
        expiry_data = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "token_type": "Bearer", "expires_on": expiry_data}
        hook = BaseDatabricksHook()
        assert hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_valid_token_expired(self):
        expiry_data = int((datetime(2025, 7, 12, 12, 0, 0) - timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "token_type": "Bearer", "expires_on": expiry_data}
        hook = BaseDatabricksHook()
        assert not hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_token_expires_within_lead_time(self):
        expires_on = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(seconds=60)).timestamp())
        token = {
            "access_token": "valid_token",
            "token_type": "Bearer",
            "expires_on": expires_on,
        }
        hook = BaseDatabricksHook()
        assert hook._is_oauth_token_valid(token) is False

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_missing_access_token_raises_exception(self):
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"token_type": "Bearer", "expires_on": expiry_date}
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Can't get necessary data from OAuth token"):
            hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_wrong_token_type_raises_exception(self):
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "token_type": "Basic", "expires_on": expiry_date}
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Can't get necessary data from OAuth token"):
            hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_missing_token_type_raises_exception(self):
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "expires_on": expiry_date}
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Can't get necessary data from OAuth token"):
            hook._is_oauth_token_valid(token)

    def test_missing_expires_on_raises_exception(self):
        token = {"access_token": "valid_token", "token_type": "Bearer"}
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Can't get necessary data from OAuth token"):
            hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_custom_time_key(self):
        expiry_data = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "token_type": "Bearer", "custom_expires": expiry_data}
        hook = BaseDatabricksHook()
        assert hook._is_oauth_token_valid(token, time_key="custom_expires")

    def test_empty_token_dict_raises_exception(self):
        token = {}
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Can't get necessary data from OAuth token"):
            hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_string_expiration_time(self):
        expiry_data = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        token = {"access_token": "valid_token", "token_type": "Bearer", "expires_on": expiry_data}
        hook = BaseDatabricksHook()
        assert hook._is_oauth_token_valid(token)

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_exact_boundary_conditions(self):
        expiry_data = int((datetime(2025, 7, 12, 12, 0, 0)).timestamp())
        hook = BaseDatabricksHook()
        token = {
            "access_token": "valid_token",
            "token_type": "Bearer",
            "expires_on": expiry_data + TOKEN_REFRESH_LEAD_TIME,
        }
        assert not hook._is_oauth_token_valid(token)

        token["expires_on"] = expiry_data + TOKEN_REFRESH_LEAD_TIME + 1
        assert hook._is_oauth_token_valid(token)

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_get_token_from_extra_dejson(self, mock_conn):
        extra = {"token": "test_token"}
        mock_conn.return_value = Connection(extra=extra)
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "info", autospec=True) as mock_log_info:
            token = hook._get_token()
            assert token == "test_token"
            mock_log_info.assert_called_once_with(
                "Using token auth. For security reasons, please set token in Password field instead of extra"
            )

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_token_from_password_when_login_missing(self, mock_conn):
        mock_conn.return_value = Connection(login=None, password="pw-token")
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            password = hook._get_token()
            assert password == "pw-token"
            mock_log_debug.assert_called_once_with("Using token auth.")

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @mock.patch.object(BaseDatabricksHook, "_get_sp_token", new_callable=mock.MagicMock, spec=["__call__"])
    def test_get_token_service_principal_oauth_success(self, mock_get_sp_token, mock_conn):
        mock_conn.return_value = Connection(
            host="example.databricks.com",
            login="spn_user",
            password="spn_pass",
            extra={"service_principal_oauth": True},
        )
        mock_get_sp_token.return_value = "spn_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = hook._get_token()
            assert token == "spn_token"
            mock_get_sp_token.assert_called_once_with("https://example.databricks.com/oidc/v1/token")
            mock_log_debug.assert_called_once_with("Using Service Principal Token.")

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @mock.patch.object(BaseDatabricksHook, "_get_aad_token", new_callable=mock.MagicMock, spec=["__call__"])
    def test_get_token_azure_spn_success(self, mock_get_aad_token, mock_conn):
        extra = {"azure_tenant_id": "tenant_id"}
        mock_conn.return_value = Connection(login="spn_client_id", password="spn_client_secret", extra=extra)
        mock_get_aad_token.return_value = "aad_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = hook._get_token()
            assert token == "aad_token"
            mock_get_aad_token.assert_called_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using AAD Token for SPN.")

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_get_token_azure_spn_missing_credentials_raises(self, mock_conn):
        extra = {"azure_tenant_id": "tenant_id"}
        mock_conn.return_value = Connection(login="", password="", extra=extra)
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Azure SPN credentials aren't provided"):
            hook._get_token()

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @mock.patch.object(BaseDatabricksHook, "_get_aad_token", new_callable=mock.MagicMock, spec=["__call__"])
    @mock.patch.object(
        BaseDatabricksHook,
        "_check_azure_metadata_service",
        new_callable=mock.MagicMock,
        spec=["__call__"],
    )
    def test_get_token_managed_identity(self, mock_check_metadata, mock_get_aad_token, mock_conn):
        extra = {"use_azure_managed_identity": True}
        mock_conn.return_value = Connection(extra=extra)
        mock_get_aad_token.return_value = "mi_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = hook._get_token()
            assert token == "mi_token"
            mock_check_metadata.assert_called_once()
            mock_get_aad_token.assert_called_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using AAD Token for managed identity.")

    @mock.patch("azure.identity.ManagedIdentityCredential", autospec=True)
    def test_get_aad_token_with_managed_identity_client_id(
        self,
        mock_credential,
    ):
        conn = Connection(
            host="example.databricks.com",
            extra=json.dumps(
                {
                    "use_azure_managed_identity": True,
                    "azure_managed_identity_client_id": "cli-id-abc",
                }
            ),
        )

        token_mock = mock.Mock(spec=["token", "expires_on"])
        token_mock.token = "the-token"
        token_mock.expires_on = 8888888888
        mock_credential.return_value.get_token.return_value = token_mock

        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.oauth_tokens = {}
        hook._get_retry_object = lambda: [_build_sync_context_manager()]

        token = hook._get_aad_token("https://databricks.azure.com")

        assert token == "the-token"
        mock_credential.assert_called_once_with(client_id="cli-id-abc")

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @mock.patch.object(
        BaseDatabricksHook,
        "_get_aad_token_for_default_az_credential",
        new_callable=mock.MagicMock,
        spec=["__call__"],
    )
    def test_get_token_default_azure_credential(self, mock_get_default_cred_token, mock_conn):
        extra = {DEFAULT_AZURE_CREDENTIAL_SETTING_KEY: True}
        mock_conn.return_value = Connection(extra=extra)
        mock_get_default_cred_token.return_value = "default_cred_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = hook._get_token()
            assert token == "default_cred_token"
            mock_get_default_cred_token.assert_called_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using default Azure Credential authentication.")

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_get_token_service_principal_oauth_missing_credentials(self, mock_conn):
        mock_conn.return_value = Connection(
            host="adb-host", login="", password="", extra={"service_principal_oauth": True}
        )
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Service Principal credentials aren't provided"):
            hook._get_token()

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    def test_get_token_not_configured_raises(self, mock_conn):
        mock_conn.return_value = Connection(host="adb-host", login="", password="", extra={})
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Token authentication isn't configured"):
            hook._get_token(raise_error=True)

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_from_extra_dejson(self, mock_conn):
        extra = {"token": "test_token"}
        mock_conn.return_value = Connection(extra=extra)
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "info", autospec=True) as mock_log_info:
            token = await hook._a_get_token()
            assert token == "test_token"
            mock_log_info.assert_called_once_with(
                "Using token auth. For security reasons, please set token in Password field instead of extra"
            )

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_token_from_password_when_login_missing(self, mock_conn):
        mock_conn.return_value = Connection(login=None, password="pw-token")
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            password = await hook._a_get_token()
            assert password == "pw-token"
            mock_log_debug.assert_called_once_with("Using token auth.")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook._a_get_sp_token",
        new_callable=mock.AsyncMock,
        spec=["__call__"],
    )
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_service_principal_oauth_success(self, mock_conn, mock_get_sp_token):
        mock_conn.return_value = Connection(
            host="example.databricks.com",
            login="spn_user",
            password="spn_pass",
            extra={"service_principal_oauth": True},
        )
        mock_get_sp_token.return_value = "spn_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = await hook._a_get_token()
            assert token == "spn_token"
            mock_get_sp_token.assert_awaited_once_with("https://example.databricks.com/oidc/v1/token")
            mock_log_debug.assert_called_once_with("Using Service Principal Token.")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook._a_get_aad_token",
        new_callable=mock.AsyncMock,
        spec=["__call__"],
    )
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_azure_spn_success(self, mock_conn, mock_get_aad_token):
        extra = {"azure_tenant_id": "tenant_id"}
        mock_conn.return_value = Connection(login="spn_client_id", password="spn_client_secret", extra=extra)
        mock_get_aad_token.return_value = "aad_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = await hook._a_get_token()
            assert token == "aad_token"
            mock_get_aad_token.assert_awaited_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using AAD Token for SPN.")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_azure_spn_missing_credentials_raises(self, mock_conn):
        mock_conn.return_value = Connection(login="", password="", extra={"azure_tenant_id": "tenant_id"})
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Azure SPN credentials aren't provided"):
            await hook._a_get_token()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook._a_check_azure_metadata_service",
        new_callable=mock.AsyncMock,
        spec=["__call__"],
    )
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook._a_get_aad_token",
        new_callable=mock.AsyncMock,
        spec=["__call__"],
    )
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_managed_identity(self, mock_conn, mock_get_aad_token, mock_check_metadata):
        mock_conn.return_value = Connection(extra={"use_azure_managed_identity": True})
        mock_get_aad_token.return_value = "mi_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = await hook._a_get_token()
            assert token == "mi_token"
            mock_check_metadata.assert_awaited_once()
            mock_get_aad_token.assert_awaited_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using AAD Token for managed identity.")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook._a_get_aad_token_for_default_az_credential",
        new_callable=mock.AsyncMock,
        spec=["__call__"],
    )
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_default_azure_credential(self, mock_conn, mock_get_default_cred_token):
        extra = {DEFAULT_AZURE_CREDENTIAL_SETTING_KEY: True}
        mock_conn.return_value = Connection(extra=extra)
        mock_get_default_cred_token.return_value = "default_cred_token"
        hook = BaseDatabricksHook()
        with mock.patch.object(hook.log, "debug", autospec=True) as mock_log_debug:
            token = await hook._a_get_token()
            assert token == "default_cred_token"
            mock_get_default_cred_token.assert_awaited_once_with(DEFAULT_DATABRICKS_SCOPE)
            mock_log_debug.assert_called_once_with("Using AzureDefaultCredential for authentication.")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_service_principal_oauth_missing_credentials(self, mock_conn):
        mock_conn.return_value = Connection(
            host="host", login="", password="", extra={"service_principal_oauth": True}
        )
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Service Principal credentials aren't provided"):
            await hook._a_get_token()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    async def test_a_get_token_not_configured_raises(self, mock_conn):
        mock_conn.return_value = Connection(
            host="host",
            login="",
            password="",
        )
        hook = BaseDatabricksHook()
        with pytest.raises(AirflowException, match="Token authentication isn't configured"):
            await hook._a_get_token(raise_error=True)

    @mock.patch(
        "airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook.databricks_conn",
        new_callable=mock.PropertyMock,
        return_value=mock.Mock(spec=Connection),
    )
    @pytest.mark.parametrize(
        ("schema", "port", "host", "endpoint", "expected_url"),
        [
            ("https", 443, "example.com", "api/2.2/jobs/list", "https://example.com:443/api/2.2/jobs/list"),
            ("http", 8080, "localhost", "status", "http://localhost:8080/status"),
            (None, None, "my.db.net", "api", "https://my.db.net/api"),
            ("https", None, "myhost", "v1/info", "https://myhost/v1/info"),
            ("https", 443, "host.com", "api", "https://host.com:443/api"),
        ],
    )
    def test_endpoint_url(self, mock_conn, schema, port, host, endpoint, expected_url):
        mock_conn.return_value = Connection(
            host=host,
            schema=schema,
            port=port,
        )
        hook = BaseDatabricksHook()
        assert hook._endpoint_url(endpoint) == expected_url

    def test_requests_connection_error_is_retryable(self):
        exception = requests_exceptions.ConnectionError()
        assert BaseDatabricksHook._retryable_error(exception)

    def test_requests_timeout_is_retryable(self):
        exception = requests_exceptions.Timeout()
        assert BaseDatabricksHook._retryable_error(exception)

    def test_requests_exception_with_500_status_is_retryable(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.status_code = 500
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        assert BaseDatabricksHook._retryable_error(exception)

    def test_requests_exception_with_400_and_lock_error_is_retryable(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.status_code = 400
        mock_response.json.return_value = {"error_code": "COULD_NOT_ACQUIRE_LOCK"}
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        assert BaseDatabricksHook._retryable_error(exception)

    def test_requests_exception_with_400_and_other_error_is_not_retryable(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.status_code = 400
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        assert not BaseDatabricksHook._retryable_error(exception)

    def test_requests_exception_with_300_status_is_not_retryable(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.status_code = 301
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        assert not BaseDatabricksHook._retryable_error(exception)

    def test_requests_exception_with_no_response_is_not_retryable(self):
        exception = requests_exceptions.HTTPError()
        exception.response = None
        assert not BaseDatabricksHook._retryable_error(exception)

    def test_aiohttp_client_response_error_with_500_is_retryable(self):
        exception = aiohttp.ClientResponseError(
            request_info=mock.Mock(spec=aiohttp.RequestInfo), status=500, history=()
        )
        assert BaseDatabricksHook._retryable_error(exception)

    def test_aiohttp_client_response_error_with_429_is_retryable(self):
        exception = aiohttp.ClientResponseError(
            request_info=mock.Mock(spec=aiohttp.RequestInfo), status=429, history=()
        )
        assert BaseDatabricksHook._retryable_error(exception)

    def test_aiohttp_client_response_error_with_404_is_not_retryable(self):
        exception = aiohttp.ClientResponseError(
            request_info=mock.Mock(spec=aiohttp.RequestInfo), status=404, history=()
        )
        assert not BaseDatabricksHook._retryable_error(exception)

    def test_aiohttp_client_connector_error_is_retryable(self):
        exception = ClientConnectorError(connection_key=mock.Mock(spec=ConnectionKey), os_error=OSError())
        assert BaseDatabricksHook._retryable_error(exception)

    def test_generic_exception_is_not_retryable(self):
        exception = ValueError()
        assert not BaseDatabricksHook._retryable_error(exception)

    def test_get_error_code_with_airflow_exception_returns_empty_string(self):
        exception = AirflowException()
        hook = BaseDatabricksHook()
        assert hook._get_error_code(exception) == ""

    def test_get_error_code_with_http_error_and_empty_json_returns_empty_string(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.json.return_value = {}
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        hook = BaseDatabricksHook()
        assert hook._get_error_code(exception) == ""

    def test_get_error_code_with_http_error_and_valid_error_code(self):
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.json.return_value = {"error_code": "INVALID_REQUEST"}
        exception = requests_exceptions.HTTPError()
        exception.response = mock_response
        hook = BaseDatabricksHook()
        assert hook._get_error_code(exception) == "INVALID_REQUEST"

    @mock.patch("requests.get", autospec=True)
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_check_azure_metadata_service_normal(self, mock_get):
        travel_time = int(datetime(2025, 7, 12, 12, 0, 0).timestamp())
        hook = BaseDatabricksHook()
        mock_response = {"compute": {"azEnvironment": "AzurePublicCloud"}}
        mock_get.return_value.json.return_value = mock_response

        hook._check_azure_metadata_service()

        assert hook._metadata_cache == mock_response
        assert int(hook._metadata_expiry) == travel_time + hook._metadata_ttl

    @mock.patch("requests.get", autospec=True)
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_check_azure_metadata_service_cached(self, mock_get):
        travel_time = int(datetime(2025, 7, 12, 12, 0, 0).timestamp())
        hook = BaseDatabricksHook()
        mock_response = {"compute": {"azEnvironment": "AzurePublicCloud"}}
        hook._metadata_cache = mock_response
        hook._metadata_expiry = travel_time + 1000

        hook._check_azure_metadata_service()
        mock_get.assert_not_called()

    @mock.patch("requests.get", autospec=True)
    def test_check_azure_metadata_service_http_error(self, mock_get):
        hook = BaseDatabricksHook()
        mock_get.side_effect = requests_exceptions.RequestException("Fail")

        with pytest.raises(ConnectionError, match="Can't reach Azure Metadata Service"):
            hook._check_azure_metadata_service()
        assert hook._metadata_cache == {}
        assert hook._metadata_expiry == 0

    @mock.patch("requests.get", autospec=True)
    def test_check_azure_metadata_service_retry_error(self, mock_get):
        hook = BaseDatabricksHook()

        resp_429 = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        resp_429.status_code = 429
        resp_429.content = b"Too many requests"
        http_error = requests_exceptions.HTTPError(response=resp_429)
        mock_get.side_effect = http_error

        with pytest.raises(ConnectionError, match="Failed to reach Azure Metadata Service after 3 retries."):
            hook._check_azure_metadata_service()
        assert mock_get.call_count == 3

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_check_azure_metadata_service_normal(self, mock_get):
        hook = BaseDatabricksHook()

        async_mock = _create_aiohttp_response_mock()
        async_mock.json.return_value = {"compute": {"azEnvironment": "AzurePublicCloud"}}

        mock_get.return_value = async_mock

        async with aiohttp.ClientSession() as session:
            hook._session = session

            async def mock_retry_generator():
                yield _build_sync_context_manager()

            hook._a_get_retry_object = mock.Mock(
                return_value=mock_retry_generator(), spec=hook._a_get_retry_object
            )
            await hook._a_check_azure_metadata_service()

            assert hook._metadata_cache["compute"]["azEnvironment"] == "AzurePublicCloud"
            assert hook._metadata_expiry > 0

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.MagicMock, spec=["__call__"])
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    async def test_a_check_azure_metadata_service_cached(self, mock_get):
        travel_time = int(datetime(2025, 7, 12, 12, 0, 0).timestamp())
        hook = BaseDatabricksHook()
        hook._metadata_cache = {"compute": {"azEnvironment": "AzurePublicCloud"}}
        hook._metadata_expiry = travel_time + 1000

        async with aiohttp.ClientSession() as session:
            hook._session = session
            await hook._a_check_azure_metadata_service()
            mock_get.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_check_azure_metadata_service_http_error(self, mock_get):
        hook = BaseDatabricksHook()

        async_mock = mock.AsyncMock(spec=["__aenter__", "__aexit__"])
        async_mock.__aenter__.side_effect = aiohttp.ClientError("Fail")
        async_mock.__aexit__.return_value = None
        mock_get.return_value = async_mock

        async with aiohttp.ClientSession() as session:
            hook._session = session
            mock_attempt = mock.MagicMock(spec=["__enter__", "__exit__"])
            mock_attempt.__enter__.return_value = None
            mock_attempt.__exit__.return_value = None

            async def mock_retry_generator():
                yield mock_attempt

            hook._a_get_retry_object = mock.Mock(
                return_value=mock_retry_generator(), spec=hook._a_get_retry_object
            )

            with pytest.raises(ConnectionError, match="Can't reach Azure Metadata Service"):
                await hook._a_check_azure_metadata_service()
            assert hook._metadata_cache == {}
            assert hook._metadata_expiry == 0

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_check_azure_metadata_service_retry_error(self, mock_get):
        hook = BaseDatabricksHook()

        mock_get.side_effect = aiohttp.ClientResponseError(
            request_info=mock.Mock(spec=aiohttp.RequestInfo),
            history=(),
            status=429,
            message="429 Too Many Requests",
        )

        async with aiohttp.ClientSession() as session:
            hook._session = session

            hook._a_get_retry_object = lambda: AsyncRetrying(
                stop=stop_after_attempt(hook.retry_limit),
                wait=wait_fixed(0),
                retry=retry_if_exception(hook._retryable_error),
            )

            hook._validate_azure_metadata_service = mock.Mock(spec=hook._validate_azure_metadata_service)

            with pytest.raises(
                ConnectionError, match="Failed to reach Azure Metadata Service after 3 retries."
            ):
                await hook._a_check_azure_metadata_service()
            assert mock_get.call_count == 3

    @mock.patch(
        "builtins.open",
        side_effect=[
            mock.mock_open(read_data="in_cluster_token").return_value,
            mock.mock_open(read_data="default").return_value,
        ],
        autospec=True,
    )
    @mock.patch("requests.post", autospec=True)
    @time_machine.travel(
        "2025-07-12 12:00:00", tick=False
    )  # mock current timestamp for token expiry calculation
    def test_get_federated_token(self, mock_post, mock_file):
        """Test Kubernetes OIDC token federation flow."""
        # Mock K8s TokenRequest API response
        k8s_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}
        k8s_response.raise_for_status.return_value = None

        # Mock Databricks token exchange response
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        db_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None

        mock_post.side_effect = [k8s_response, db_response]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        token = hook._get_federated_databricks_token(resource)

        assert token == "databricks_token"
        assert resource in hook.oauth_tokens
        assert hook.oauth_tokens[resource]["access_token"] == "databricks_token"
        assert hook.oauth_tokens[resource]["expires_on"] == expiry_date

        # Verify both K8s and Databricks calls were made
        assert mock_post.call_count == 2

        # Verify K8s TokenRequest API call
        k8s_call_args = mock_post.call_args_list[0]
        assert (
            "https://kubernetes.default.svc/api/v1/namespaces/default/serviceaccounts/default/token"
            in k8s_call_args[0]
        )

        # Verify K8s request headers
        assert k8s_call_args[1]["headers"]["Authorization"] == "Bearer in_cluster_token"
        assert k8s_call_args[1]["headers"]["Content-Type"] == "application/json"

        # Verify K8s TokenRequest JSON payload
        k8s_json = k8s_call_args[1]["json"]
        assert k8s_json["apiVersion"] == "authentication.k8s.io/v1"
        assert k8s_json["kind"] == "TokenRequest"
        assert k8s_json["spec"]["audiences"] == ["https://kubernetes.default.svc"]
        assert k8s_json["spec"]["expirationSeconds"] == 3600

        # Verify TLS is verified using the in-cluster CA bundle
        assert k8s_call_args[1]["verify"] == K8S_CA_CERT_PATH

        # Verify Databricks token exchange call
        db_call_args = mock_post.call_args_list[1]
        assert "https://my-workspace.cloud.databricks.com/oidc/v1/token" in db_call_args[0]
        assert db_call_args[1]["data"]["grant_type"] == "urn:ietf:params:oauth:grant-type:token-exchange"
        assert db_call_args[1]["data"]["subject_token"] == "k8s_jwt_token"
        assert db_call_args[1]["data"]["subject_token_type"] == "urn:ietf:params:oauth:token-type:jwt"
        assert db_call_args[1]["data"]["scope"] == "all-apis"
        assert db_call_args[1]["data"]["client_id"] == "test-client-id"

    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_get_federated_token_cached_valid(self):
        """Test that cached valid token is returned without fetching new one."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        # Set expiration far in the future
        future_expiry = int(datetime(2025, 7, 12, 12, 0, 0).timestamp()) + 10000
        hook.oauth_tokens[resource] = {
            "access_token": "cached_token",
            "expires_on": future_expiry,
            "token_type": "Bearer",
        }

        with mock.patch.object(hook, "_is_oauth_token_valid", return_value=True, autospec=True):
            token = hook._get_federated_databricks_token(resource)

        assert token == "cached_token"

    @mock.patch("builtins.open", side_effect=FileNotFoundError(), autospec=True)
    def test_get_federated_token_k8s_not_available(self, mock_file):
        """Test error when Kubernetes service account token is not available."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        with pytest.raises(AirflowException, match="Kubernetes service account token not found"):
            hook._get_federated_databricks_token(resource)

    def test_get_federated_token_missing_client_id(self):
        """Test error when client_id is missing from connection extra."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {}  # Missing client_id

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        with pytest.raises(
            AirflowException, match="client_id is required for Kubernetes OIDC token federation"
        ):
            hook._get_federated_databricks_token(resource)

    @mock.patch(
        "builtins.open",
        side_effect=[
            mock.mock_open(read_data="in_cluster_token").return_value,
            mock.mock_open(read_data="default").return_value,
        ],
        autospec=True,
    )
    @mock.patch("requests.post", autospec=True)
    def test_get_federated_token_databricks_error(self, mock_post, mock_file):
        """Test error handling when Databricks token exchange fails."""
        # K8s call succeeds
        k8s_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}
        k8s_response.raise_for_status.return_value = None

        # Databricks call fails
        db_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        db_response.status_code = 401
        db_response.content.decode.return_value = "Unauthorized: Invalid JWT"
        http_error = requests_exceptions.HTTPError()
        http_error.response = db_response

        mock_post.side_effect = [k8s_response, http_error]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        with pytest.raises(
            AirflowException, match="Failed to exchange the federated OIDC token for a Databricks token"
        ):
            hook._get_federated_databricks_token(resource)

    @pytest.mark.parametrize(
        "client_id",
        [
            pytest.param(None, id="account-wide-policy"),
            pytest.param("sp-client-id", id="service-principal-policy"),
        ],
    )
    @mock.patch("requests.post", autospec=True)
    def test_get_token_with_supplied_provider(self, mock_post, client_id):
        """Provider supplies the subject token in-process; client_id is sent only when configured."""
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        extra = {"federated_token_provider": _SUPPLIED_TOKEN_PROVIDER_PATH}
        if client_id:
            extra["client_id"] = client_id
        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps(extra),
        )

        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        with mock.patch.object(hook, "_get_k8s_jwt_token", autospec=True) as mock_k8s:
            token = hook._get_token()

        assert token == "databricks_token"
        # Routed through _get_token to the exchange, never touching the Kubernetes (disk) path.
        mock_k8s.assert_not_called()
        assert mock_post.call_count == 1
        assert mock_post.call_args.args[0] == "https://my-workspace.cloud.databricks.com/oidc/v1/token"
        data = mock_post.call_args.kwargs["data"]
        assert data["subject_token"] == _SUPPLIED_JWT
        assert data["subject_token_type"] == "urn:ietf:params:oauth:token-type:jwt"
        assert data["grant_type"] == "urn:ietf:params:oauth:grant-type:token-exchange"
        assert data["scope"] == "all-apis"
        if client_id:
            assert data["client_id"] == client_id  # service principal federation policy
        else:
            assert "client_id" not in data  # account-wide federation policy

    @pytest.mark.parametrize(
        "provider_path",
        [
            pytest.param(_EMPTY_TOKEN_PROVIDER_PATH, id="empty"),
            pytest.param(_WHITESPACE_TOKEN_PROVIDER_PATH, id="whitespace-only"),
        ],
    )
    def test_get_token_supplied_provider_invalid_return(self, provider_path):
        """A provider returning an empty or whitespace-only token fails clearly, before any exchange."""
        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps({"federated_token_provider": provider_path}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn

        with mock.patch("requests.post", autospec=True) as mock_post:
            with pytest.raises(ValueError, match="must return a non-empty string token"):
                hook._get_token()
            mock_post.assert_not_called()

    @mock.patch("requests.post", autospec=True)
    def test_get_token_supplied_provider_strips_token(self, mock_post):
        """A token returned with surrounding whitespace is stripped before it is exchanged."""
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps({"federated_token_provider": _PADDED_TOKEN_PROVIDER_PATH}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        assert hook._get_token() == "databricks_token"
        # The newline-padded token is stripped -- the raw value is never posted to the exchange.
        assert mock_post.call_args.kwargs["data"]["subject_token"] == _SUPPLIED_JWT

    @mock.patch("requests.post", autospec=True)
    def test_supplied_provider_takes_precedence_over_federated_k8s(self, mock_post):
        """With both configured, the supplied provider wins and the Kubernetes disk path is never used."""
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps(
                {
                    "federated_token_provider": _SUPPLIED_TOKEN_PROVIDER_PATH,
                    "federated_k8s": True,
                    "client_id": "sp-client-id",
                }
            ),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        with mock.patch.object(hook, "_get_k8s_jwt_token", autospec=True) as mock_k8s:
            assert hook._get_token() == "databricks_token"
        mock_k8s.assert_not_called()
        assert mock_post.call_args.kwargs["data"]["subject_token"] == _SUPPLIED_JWT

    @mock.patch("airflow.providers.amazon.aws.hooks.sts.StsHook", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_federated_aws_takes_precedence_over_federated_k8s(self, mock_post, mock_sts_hook):
        """With both configured, the AWS path wins and the Kubernetes disk path is never used."""
        mock_sts_hook.return_value.get_conn.return_value.get_web_identity_token.return_value = {
            "WebIdentityToken": "aws_signed_jwt"
        }
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps(
                {
                    "federated_aws": True,
                    "federated_k8s": True,
                    "client_id": "sp-client-id",
                }
            ),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        with mock.patch.object(hook, "_get_k8s_jwt_token", autospec=True) as mock_k8s:
            assert hook._get_token() == "databricks_token"
        mock_k8s.assert_not_called()
        assert mock_post.call_args.kwargs["data"]["subject_token"] == "aws_signed_jwt"

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    async def test_a_get_token_with_supplied_provider(self, mock_post):
        """Async _get_token resolves the provider off the event loop and exchanges the token."""
        db_response = mock.AsyncMock(spec=aiohttp.ClientResponse)
        db_response.__aenter__.return_value = db_response
        db_response.__aexit__.return_value = None
        db_response.raise_for_status.return_value = None
        db_response.json.return_value = {
            "access_token": "async_databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps({"federated_token_provider": _SUPPLIED_TOKEN_PROVIDER_PATH}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10

        with mock.patch.object(hook, "_a_get_k8s_jwt_token", autospec=True) as mock_k8s:
            async with aiohttp.ClientSession() as session:
                hook._session = session
                token = await hook._a_get_token()

        mock_k8s.assert_not_called()
        assert token == "async_databricks_token"
        data = mock_post.call_args.kwargs["data"]
        assert data["subject_token"] == _SUPPLIED_JWT
        assert "client_id" not in data

    @mock.patch("builtins.open", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_k8s_jwt_token_with_custom_extra_settings(self, mock_post, mock_open):
        """Test fetching K8s JWT with custom audience, expiration, and file paths via TokenRequest API."""
        # Mock file reads for custom paths
        mock_token_file = mock.mock_open(read_data="custom_in_cluster_token")
        mock_namespace_file = mock.mock_open(read_data="custom-namespace")
        mock_open.side_effect = [
            mock_token_file.return_value,
            mock_namespace_file.return_value,
        ]

        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.json.return_value = {"status": {"token": "custom_settings_jwt"}}
        mock_response.raise_for_status.return_value = None
        mock_post.return_value = mock_response

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {
            "audience": "custom-audience",
            "expiration_seconds": 7200,
            "k8s_token_path": "/custom/path/token",
            "k8s_namespace_path": "/custom/path/namespace",
        }

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        jwt_token = hook._get_k8s_jwt_token()

        assert jwt_token == "custom_settings_jwt"

        # Verify custom file paths were opened
        assert mock_open.call_count == 2
        mock_open.assert_any_call("/custom/path/token")
        mock_open.assert_any_call("/custom/path/namespace")

        # Verify TokenRequest API was called with correct namespace
        assert mock_post.call_count == 1
        call_args = mock_post.call_args
        assert (
            "https://kubernetes.default.svc/api/v1/namespaces/custom-namespace/serviceaccounts/default/token"
            in call_args[0]
        )

        # Verify custom audience and expiration were used
        assert call_args[1]["json"]["spec"]["audiences"] == ["custom-audience"]
        assert call_args[1]["json"]["spec"]["expirationSeconds"] == 7200

        # Verify Authorization header uses custom token
        assert call_args[1]["headers"]["Authorization"] == "Bearer custom_in_cluster_token"

    @mock.patch("builtins.open", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_k8s_token_request_api_uses_ca_cert_for_tls(self, mock_post, mock_open):
        """Verify TokenRequest API call uses the in-cluster CA bundle for TLS verification."""
        mock_open.side_effect = [
            mock.mock_open(read_data="in_cluster_token").return_value,
            mock.mock_open(read_data="default").return_value,
        ]
        mock_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.json.return_value = {"status": {"token": "jwt_token"}}
        mock_response.raise_for_status.return_value = None
        mock_post.return_value = mock_response

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {}
        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        hook._get_k8s_token_request_api()

        call_kwargs = mock_post.call_args[1]
        assert call_kwargs["verify"] == K8S_CA_CERT_PATH

    @mock.patch("builtins.open", mock.mock_open(read_data="projected_token_content"))
    def test_get_k8s_projected_volume_token_success(self):
        """Test successfully reading token from Kubernetes projected volume."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        token = hook._get_k8s_projected_volume_token()

        assert token == "projected_token_content"

    @mock.patch("builtins.open", side_effect=FileNotFoundError(), autospec=True)
    def test_get_k8s_projected_volume_token_file_not_found(self, mock_open):
        """Test error when projected volume token file is not found."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with pytest.raises(
            AirflowException,
            match="Kubernetes projected volume token not found at /var/run/secrets/databricks/token",
        ):
            hook._get_k8s_projected_volume_token()

    @mock.patch("builtins.open", side_effect=PermissionError(), autospec=True)
    def test_get_k8s_projected_volume_token_permission_denied(self, mock_open):
        """Test error when permission denied reading projected volume token."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with pytest.raises(
            AirflowException, match="Permission denied reading token from /var/run/secrets/databricks/token"
        ):
            hook._get_k8s_projected_volume_token()

    @mock.patch("builtins.open", mock.mock_open(read_data=""))
    def test_get_k8s_projected_volume_token_empty_file(self):
        """Test error when projected volume token file is empty."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with pytest.raises(
            AirflowException, match="Token file at /var/run/secrets/databricks/token is empty"
        ):
            hook._get_k8s_projected_volume_token()

    def test_get_k8s_jwt_token_uses_projected_volume_when_configured(self):
        """Test that _get_k8s_jwt_token delegates to projected volume method when configured."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch.object(
            hook, "_get_k8s_projected_volume_token", return_value="projected_volume_token", autospec=True
        ) as mock_projected:
            with mock.patch.object(hook, "_get_k8s_token_request_api", autospec=True) as mock_token_request:
                token = hook._get_k8s_jwt_token()

                assert token == "projected_volume_token"
                mock_projected.assert_called_once()
                mock_token_request.assert_not_called()

    def test_get_k8s_jwt_token_uses_token_request_api_when_no_projected_path(self):
        """Test that _get_k8s_jwt_token delegates to TokenRequest API when no projected path configured."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {}  # No projected volume path

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch.object(hook, "_get_k8s_projected_volume_token", autospec=True) as mock_projected:
            with mock.patch.object(
                hook, "_get_k8s_token_request_api", return_value="token_request_api_token", autospec=True
            ) as mock_token_request:
                token = hook._get_k8s_jwt_token()

                assert token == "token_request_api_token"
                mock_projected.assert_not_called()
                mock_token_request.assert_called_once()

    @mock.patch("builtins.open", mock.mock_open(read_data="projected_k8s_jwt_token"))
    @mock.patch("requests.post", autospec=True)
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    def test_get_federated_token_with_projected_volume(self, mock_post):
        """Test end-to-end federated token flow using projected volume."""
        # Mock Databricks token exchange response
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        db_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {
            "k8s_projected_volume_token_path": "/var/run/secrets/databricks/token",
            "client_id": "test-client-id",
        }

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        token = hook._get_federated_databricks_token(resource)

        assert token == "databricks_token"
        assert resource in hook.oauth_tokens
        assert hook.oauth_tokens[resource]["access_token"] == "databricks_token"
        assert hook.oauth_tokens[resource]["expires_on"] == expiry_date

        # Verify Databricks token exchange was called
        assert mock_post.call_count == 1
        db_call_args = mock_post.call_args
        assert "https://my-workspace.cloud.databricks.com/oidc/v1/token" in db_call_args[0]
        assert db_call_args[1]["data"]["grant_type"] == "urn:ietf:params:oauth:grant-type:token-exchange"
        assert db_call_args[1]["data"]["subject_token"] == "projected_k8s_jwt_token"
        assert db_call_args[1]["data"]["subject_token_type"] == "urn:ietf:params:oauth:token-type:jwt"
        assert db_call_args[1]["data"]["scope"] == "all-apis"
        assert db_call_args[1]["data"]["client_id"] == "test-client-id"

    @mock.patch(
        "builtins.open",
        side_effect=[
            mock.mock_open(read_data="in_cluster_token").return_value,
            mock.mock_open(read_data="default").return_value,
        ],
        autospec=True,
    )
    def test_get_token_with_federated_k8s_login(self, mock_file):
        """Test _get_token with login='federated_k8s'."""
        with mock.patch("requests.post", autospec=True) as mock_post:
            # Mock K8s TokenRequest API response
            k8s_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
            k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}
            k8s_response.raise_for_status.return_value = None

            # Mock Databricks token exchange response
            db_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
            db_response.json.return_value = {
                "access_token": "databricks_token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }
            db_response.raise_for_status.return_value = None

            mock_post.side_effect = [k8s_response, db_response]

            mock_conn = mock.Mock(spec=Connection)
            mock_conn.host = "my-workspace.cloud.databricks.com"
            mock_conn.login = "federated_k8s"
            mock_conn.password = None
            mock_conn.extra_dejson = {"client_id": "test-client-id"}

            hook = BaseDatabricksHook()
            hook.databricks_conn = mock_conn
            hook.user_agent_header = {"User-Agent": "test-agent"}

            token = hook._get_token()

            assert token == "databricks_token"

    @mock.patch(
        "builtins.open",
        side_effect=[
            mock.mock_open(read_data="in_cluster_token").return_value,
            mock.mock_open(read_data="default").return_value,
        ],
        autospec=True,
    )
    def test_get_token_with_federated_k8s_extra(self, mock_file):
        """Test _get_token with federated_k8s in extras."""
        with mock.patch("requests.post", autospec=True) as mock_post:
            # Mock K8s TokenRequest API response
            k8s_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
            k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}
            k8s_response.raise_for_status.return_value = None

            # Mock Databricks token exchange response
            db_response = mock.Mock(spec=["json", "raise_for_status", "status_code", "content"])
            db_response.json.return_value = {
                "access_token": "databricks_token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }
            db_response.raise_for_status.return_value = None

            mock_post.side_effect = [k8s_response, db_response]

            mock_conn = mock.Mock(spec=Connection)
            mock_conn.host = "my-workspace.cloud.databricks.com"
            mock_conn.login = None
            mock_conn.password = None
            mock_conn.extra_dejson = {"federated_k8s": True, "client_id": "test-client-id"}

            hook = BaseDatabricksHook()
            hook.databricks_conn = mock_conn
            hook.user_agent_header = {"User-Agent": "test-agent"}

            token = hook._get_token()

            assert token == "databricks_token"

    @mock.patch("airflow.providers.amazon.aws.hooks.sts.StsHook", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_token_with_federated_aws_login(self, mock_post, mock_sts_hook):
        """_get_token with login='federated_aws' mints an STS token and exchanges it (service principal)."""
        mock_sts_hook.return_value.get_conn.return_value.get_web_identity_token.return_value = {
            "WebIdentityToken": "aws_signed_jwt"
        }
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login="federated_aws",
            password=None,
            extra=json.dumps({"client_id": "test-client-id"}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        assert hook._get_token() == "databricks_token"
        mock_sts_hook.assert_called_once_with(aws_conn_id="aws_default")
        data = mock_post.call_args.kwargs["data"]
        assert data["subject_token"] == "aws_signed_jwt"
        assert data["grant_type"] == "urn:ietf:params:oauth:grant-type:token-exchange"
        assert data["client_id"] == "test-client-id"

    @mock.patch("airflow.providers.amazon.aws.hooks.sts.StsHook", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_token_with_federated_aws_extra_account_wide(self, mock_post, mock_sts_hook):
        """federated_aws via extra flag: custom settings honored, no client_id (account-wide federation)."""
        mock_client = mock_sts_hook.return_value.get_conn.return_value
        mock_client.get_web_identity_token.return_value = {"WebIdentityToken": "aws_signed_jwt"}
        db_response = mock.Mock(spec=Response)
        db_response.json.return_value = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        db_response.raise_for_status.return_value = None
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login=None,
            password=None,
            extra=json.dumps(
                {
                    "federated_aws": True,
                    "aws_conn_id": "aws_prod",
                    "aws_jwt_audience": "databricks-prod",
                    "aws_web_identity_token_duration": 900,
                }
            ),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        assert hook._get_token() == "databricks_token"
        mock_sts_hook.assert_called_once_with(aws_conn_id="aws_prod")
        mock_client.get_web_identity_token.assert_called_once_with(
            Audience=["databricks-prod"], SigningAlgorithm="RS256", DurationSeconds=900
        )
        data = mock_post.call_args.kwargs["data"]
        assert data["subject_token"] == "aws_signed_jwt"
        assert "client_id" not in data

    @mock.patch("airflow.providers.amazon.aws.hooks.sts.StsHook", autospec=True)
    def test_get_aws_subject_token_old_boto3(self, mock_sts_hook):
        """federated_aws errors clearly when the installed AWS SDK lacks GetWebIdentityToken."""
        mock_sts_hook.return_value.get_conn.return_value = mock.Mock(spec=["get_caller_identity"])
        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login="federated_aws",
            password=None,
            extra=json.dumps({"client_id": "test-client-id"}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn

        with pytest.raises(
            AirflowOptionalProviderFeatureException, match="does not support 'sts:GetWebIdentityToken'"
        ):
            hook._get_aws_subject_token()

    def test_get_aws_subject_token_amazon_not_installed(self):
        """federated_aws errors clearly when the amazon provider is not installed."""
        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login="federated_aws",
            password=None,
            extra=json.dumps({"client_id": "test-client-id"}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn

        with mock.patch.dict("sys.modules", {"airflow.providers.amazon.aws.hooks.sts": None}):
            with pytest.raises(
                AirflowOptionalProviderFeatureException, match="apache-airflow-providers-amazon"
            ):
                hook._get_aws_subject_token()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.hooks.sts.StsHook", autospec=True)
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    async def test_a_get_token_with_federated_aws(self, mock_post, mock_sts_hook):
        """Async _a_get_token with federated_aws mints and exchanges the STS token."""
        mock_sts_hook.return_value.get_conn.return_value.get_web_identity_token.return_value = {
            "WebIdentityToken": "aws_signed_jwt"
        }
        db_response = _create_aiohttp_response_mock()
        db_response.json.return_value = {
            "access_token": "async_databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        mock_post.return_value = db_response

        conn = Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="databricks",
            host="my-workspace.cloud.databricks.com",
            login="federated_aws",
            password=None,
            extra=json.dumps({"client_id": "test-client-id"}),
        )
        hook = BaseDatabricksHook()
        hook.databricks_conn = conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        async with aiohttp.ClientSession() as session:
            hook._session = session
            token = await hook._a_get_token()

        assert token == "async_databricks_token"
        assert mock_post.call_args.kwargs["data"]["subject_token"] == "aws_signed_jwt"
        assert mock_post.call_args.kwargs["data"]["client_id"] == "test-client-id"

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    @mock.patch("ssl.create_default_context", autospec=True)
    async def test_a_get_federated_token(self, _mock_ssl_ctx, mock_post):
        """Test async version of federated token exchange."""
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())

        # Mock aiofiles.open for reading K8s token and namespace
        mock_token_file = mock.MagicMock(spec=["read"])
        mock_token_file.read = mock.AsyncMock(return_value="in_cluster_token", spec=["__call__"])

        mock_namespace_file = mock.MagicMock(spec=["read"])
        mock_namespace_file.read = mock.AsyncMock(return_value="default", spec=["__call__"])

        # Mock K8s TokenRequest API response
        k8s_response = _create_aiohttp_response_mock()
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}

        # Mock Databricks token exchange response
        db_response = _create_aiohttp_response_mock()
        db_response.json.return_value = {
            "access_token": "async_databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }

        mock_post.side_effect = [k8s_response, db_response]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10

        with mock.patch(
            "aiofiles.open",
            side_effect=[
                _build_async_context_manager(mock_token_file),
                _build_async_context_manager(mock_namespace_file),
            ],
            autospec=True,
        ):
            async with aiohttp.ClientSession() as session:
                hook._session = session
                resource = f"https://{mock_conn.host}/oidc/v1/token"
                token = await hook._a_get_federated_databricks_token(resource)

        assert token == "async_databricks_token"
        assert resource in hook.oauth_tokens
        assert hook.oauth_tokens[resource]["access_token"] == "async_databricks_token"
        assert hook.oauth_tokens[resource]["expires_on"] == expiry_date

        # Verify both K8s and Databricks calls were made
        assert mock_post.call_count == 2

    @pytest.mark.asyncio
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    async def test_a_get_federated_token_cached_valid(self):
        """Test that async version returns cached valid token without fetching new one."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        # Set expiration far in the future
        future_expiry = int(datetime(2025, 7, 12, 12, 0, 0).timestamp()) + 10000
        hook.oauth_tokens[resource] = {
            "access_token": "cached_async_token",
            "expires_on": future_expiry,
            "token_type": "Bearer",
        }

        with mock.patch.object(hook, "_is_oauth_token_valid", return_value=True, autospec=True):
            token = await hook._a_get_federated_databricks_token(resource)

        assert token == "cached_async_token"

    @pytest.mark.asyncio
    async def test_a_get_federated_token_k8s_not_available(self):
        """Test async error when Kubernetes service account token is not available."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        with mock.patch("aiofiles.open", side_effect=FileNotFoundError(), autospec=True):
            with pytest.raises(AirflowException, match="Kubernetes service account token not found"):
                await hook._a_get_federated_databricks_token(resource)

    @pytest.mark.asyncio
    async def test_a_get_federated_token_missing_client_id(self):
        """Test async error when client_id is missing from connection extra."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {}  # Missing client_id

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        resource = f"https://{mock_conn.host}/oidc/v1/token"
        with pytest.raises(
            AirflowException, match="client_id is required for Kubernetes OIDC token federation"
        ):
            await hook._a_get_federated_databricks_token(resource)

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    @mock.patch("ssl.create_default_context", autospec=True)
    async def test_a_get_federated_token_databricks_error(self, _mock_ssl_ctx, mock_post):
        """Test async error handling when Databricks token exchange fails."""
        # Mock aiofiles.open for reading K8s token and namespace
        mock_token_file = mock.MagicMock(spec=["read"])
        mock_token_file.read = mock.AsyncMock(return_value="in_cluster_token", spec=["__call__"])

        mock_namespace_file = mock.MagicMock(spec=["read"])
        mock_namespace_file.read = mock.AsyncMock(return_value="default", spec=["__call__"])

        # Mock K8s TokenRequest API response (succeeds)
        k8s_response = _create_aiohttp_response_mock()
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}

        # Create ClientResponseError for Databricks call
        request_info = mock.Mock(spec=["url"])
        request_info.url = "https://my-workspace.cloud.databricks.com/oidc/v1/token"
        db_error = aiohttp.ClientResponseError(
            request_info=request_info, history=(), status=401, message="Unauthorized: Invalid JWT"
        )

        # Mock Databricks response (fails)
        db_response = _create_aiohttp_response_mock()
        db_response.raise_for_status.side_effect = db_error

        mock_post.side_effect = [k8s_response, db_response]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10

        with mock.patch(
            "aiofiles.open",
            side_effect=[
                _build_async_context_manager(mock_token_file),
                _build_async_context_manager(mock_namespace_file),
            ],
            autospec=True,
        ):
            async with aiohttp.ClientSession() as session:
                hook._session = session
                resource = f"https://{mock_conn.host}/oidc/v1/token"
                with pytest.raises(
                    AirflowException,
                    match="Failed to exchange the federated OIDC token for a Databricks token",
                ):
                    await hook._a_get_federated_databricks_token(resource)

    @pytest.mark.asyncio
    async def test_a_get_k8s_projected_volume_token_success(self):
        """Test async successfully reading token from Kubernetes projected volume."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        # Mock aiofiles.open
        mock_file = mock.MagicMock(spec=["read"])
        mock_file.read = mock.AsyncMock(return_value="projected_token_content", spec=["__call__"])

        with mock.patch(
            "aiofiles.open",
            return_value=_build_async_context_manager(mock_file),
            autospec=True,
        ):
            token = await hook._a_get_k8s_projected_volume_token()

        assert token == "projected_token_content"

    @pytest.mark.asyncio
    async def test_a_get_k8s_projected_volume_token_file_not_found(self):
        """Test async error when projected volume token file is not found."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch("aiofiles.open", side_effect=FileNotFoundError(), autospec=True):
            with pytest.raises(
                AirflowException,
                match="Kubernetes projected volume token not found at /var/run/secrets/databricks/token",
            ):
                await hook._a_get_k8s_projected_volume_token()

    @pytest.mark.asyncio
    async def test_a_get_k8s_projected_volume_token_permission_denied(self):
        """Test async error when permission denied reading projected volume token."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch("aiofiles.open", side_effect=PermissionError(), autospec=True):
            with pytest.raises(
                AirflowException,
                match="Permission denied reading token from /var/run/secrets/databricks/token",
            ):
                await hook._a_get_k8s_projected_volume_token()

    @pytest.mark.asyncio
    async def test_a_get_k8s_projected_volume_token_empty_file(self):
        """Test async error when projected volume token file is empty."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        # Mock aiofiles.open with empty content
        mock_file = mock.MagicMock(spec=["read"])
        mock_file.read = mock.AsyncMock(return_value="", spec=["__call__"])

        with mock.patch(
            "aiofiles.open",
            return_value=_build_async_context_manager(mock_file),
            autospec=True,
        ):
            with pytest.raises(
                AirflowException, match="Token file at /var/run/secrets/databricks/token is empty"
            ):
                await hook._a_get_k8s_projected_volume_token()

    @pytest.mark.asyncio
    async def test_a_get_k8s_jwt_token_uses_projected_volume_when_configured(self):
        """Test that async _a_get_k8s_jwt_token delegates to projected volume method when configured."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {"k8s_projected_volume_token_path": "/var/run/secrets/databricks/token"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch.object(
            hook,
            "_a_get_k8s_projected_volume_token",
            new_callable=mock.AsyncMock,
            spec=["__call__"],
            return_value="projected_volume_token",
        ) as mock_projected:
            with mock.patch.object(
                hook, "_a_get_k8s_token_request_api", new_callable=mock.AsyncMock, spec=["__call__"]
            ) as mock_token_request:
                token = await hook._a_get_k8s_jwt_token()

                assert token == "projected_volume_token"
                mock_projected.assert_called_once()
                mock_token_request.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_get_k8s_jwt_token_uses_token_request_api_when_no_projected_path(self):
        """Test that async _a_get_k8s_jwt_token delegates to TokenRequest API when no projected path."""
        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {}  # No projected volume path

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        with mock.patch.object(
            hook, "_a_get_k8s_projected_volume_token", new_callable=mock.AsyncMock, spec=["__call__"]
        ) as mock_projected:
            with mock.patch.object(
                hook,
                "_a_get_k8s_token_request_api",
                new_callable=mock.AsyncMock,
                spec=["__call__"],
                return_value="token_request_api_token",
            ) as mock_token_request:
                token = await hook._a_get_k8s_jwt_token()

                assert token == "token_request_api_token"
                mock_projected.assert_not_called()
                mock_token_request.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch("ssl.create_default_context", autospec=True)
    async def test_a_get_k8s_token_request_api_uses_ca_cert_for_tls(self, mock_ssl_ctx):
        """Verify async TokenRequest API call uses the in-cluster CA bundle for TLS verification."""
        import ssl

        fake_ctx = mock.MagicMock(spec=ssl.SSLContext)
        mock_ssl_ctx.return_value = fake_ctx

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.extra_dejson = {}
        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn

        mock_response = _create_aiohttp_response_mock()
        mock_response.json.return_value = {"status": {"token": "jwt_token"}}
        mock_session = mock.MagicMock(spec=aiohttp.ClientSession)
        mock_session.post.return_value = _build_async_context_manager(mock_response)

        mock_token_file = mock.MagicMock(spec=["read"])
        mock_token_file.read = mock.AsyncMock(return_value="in_cluster_token", spec=["__call__"])
        mock_namespace_file = mock.MagicMock(spec=["read"])
        mock_namespace_file.read = mock.AsyncMock(return_value="default", spec=["__call__"])

        hook._session = mock_session
        with mock.patch(
            "aiofiles.open",
            side_effect=[
                _build_async_context_manager(mock_token_file),
                _build_async_context_manager(mock_namespace_file),
            ],
            autospec=True,
        ):
            await hook._a_get_k8s_token_request_api()

        mock_ssl_ctx.assert_called_once_with(cafile=K8S_CA_CERT_PATH)
        call_kwargs = mock_session.post.call_args[1]
        assert call_kwargs["ssl"] is fake_ctx

    @pytest.mark.asyncio
    @time_machine.travel("2025-07-12 12:00:00", tick=False)
    async def test_a_get_federated_token_with_projected_volume(self):
        """Test async end-to-end federated token flow using projected volume."""
        # Mock Databricks token exchange response
        expiry_date = int((datetime(2025, 7, 12, 12, 0, 0) + timedelta(minutes=60)).timestamp())
        db_response_data = {
            "access_token": "databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.extra_dejson = {
            "k8s_projected_volume_token_path": "/var/run/secrets/databricks/token",
            "client_id": "test-client-id",
        }

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}

        # Mock aiofiles.open for projected volume
        mock_file = mock.MagicMock(spec=["read"])
        mock_file.read = mock.AsyncMock(return_value="projected_k8s_jwt_token", spec=["__call__"])

        # Mock aiohttp session
        mock_response = mock.AsyncMock(spec=["json", "raise_for_status", "status_code", "content"])
        mock_response.json = mock.AsyncMock(return_value=db_response_data, spec=["__call__"])
        mock_response.raise_for_status = mock.Mock(spec=["__call__"])

        mock_session = mock.AsyncMock(spec=aiohttp.ClientSession)
        mock_session.post = mock.MagicMock(
            return_value=_build_async_context_manager(mock_response),
            spec=["__call__"],
        )

        async with hook:
            hook._session = mock_session

            with mock.patch(
                "aiofiles.open",
                return_value=_build_async_context_manager(mock_file),
                autospec=True,
            ):
                resource = f"https://{mock_conn.host}/oidc/v1/token"
                token = await hook._a_get_federated_databricks_token(resource)

                assert token == "databricks_token"
                assert resource in hook.oauth_tokens
                assert hook.oauth_tokens[resource]["access_token"] == "databricks_token"
                assert hook.oauth_tokens[resource]["expires_on"] == expiry_date

                # Verify Databricks token exchange was called
                mock_session.post.assert_called_once()
                call_args = mock_session.post.call_args
                assert resource in call_args[0]
                assert call_args[1]["data"]["grant_type"] == "urn:ietf:params:oauth:grant-type:token-exchange"
                assert call_args[1]["data"]["subject_token"] == "projected_k8s_jwt_token"
                assert call_args[1]["data"]["client_id"] == "test-client-id"

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    @mock.patch("ssl.create_default_context", autospec=True)
    async def test_a_get_token_with_federated_k8s_login(self, _mock_ssl_ctx, mock_post):
        """Test async _a_get_token with login='federated_k8s'."""
        # Mock aiofiles.open for reading K8s token and namespace
        mock_token_file = mock.MagicMock(spec=["read"])
        mock_token_file.read = mock.AsyncMock(return_value="in_cluster_token", spec=["__call__"])

        mock_namespace_file = mock.MagicMock(spec=["read"])
        mock_namespace_file.read = mock.AsyncMock(return_value="default", spec=["__call__"])

        # Mock K8s TokenRequest API response
        k8s_response = _create_aiohttp_response_mock()
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}

        # Mock Databricks token exchange response
        db_response = _create_aiohttp_response_mock()
        db_response.json.return_value = {
            "access_token": "async_databricks_token",
            "expires_in": 3600,
            "token_type": "Bearer",
        }

        mock_post.side_effect = [k8s_response, db_response]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = "federated_k8s"
        mock_conn.password = None
        mock_conn.extra_dejson = {"client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10

        with mock.patch(
            "aiofiles.open",
            side_effect=[
                _build_async_context_manager(mock_token_file),
                _build_async_context_manager(mock_namespace_file),
            ],
            autospec=True,
        ):
            async with aiohttp.ClientSession() as session:
                hook._session = session
                token = await hook._a_get_token()

        assert token == "async_databricks_token"

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.post", new_callable=mock.MagicMock, spec=["__call__"])
    @mock.patch("ssl.create_default_context", autospec=True)
    async def test_a_get_token_with_federated_k8s_extra(self, _mock_ssl_ctx, mock_post):
        """Test async _a_get_token with federated_k8s in extras."""
        # Mock aiofiles.open for reading K8s token and namespace
        mock_token_file = mock.MagicMock(spec=["read"])
        mock_token_file.read = mock.AsyncMock(return_value="in_cluster_token", spec=["__call__"])

        mock_namespace_file = mock.MagicMock(spec=["read"])
        mock_namespace_file.read = mock.AsyncMock(return_value="default", spec=["__call__"])

        # Mock K8s TokenRequest API response
        k8s_response = _create_aiohttp_response_mock()
        k8s_response.json.return_value = {"status": {"token": "k8s_jwt_token"}}

        # Mock Databricks token exchange response
        db_response = _create_aiohttp_response_mock()
        db_response.json.return_value = {
            "access_token": "async_databricks_token_extra",
            "expires_in": 3600,
            "token_type": "Bearer",
        }

        mock_post.side_effect = [k8s_response, db_response]

        mock_conn = mock.Mock(spec=Connection)
        mock_conn.host = "my-workspace.cloud.databricks.com"
        mock_conn.login = None
        mock_conn.password = None
        mock_conn.extra_dejson = {"federated_k8s": True, "client_id": "test-client-id"}

        hook = BaseDatabricksHook()
        hook.databricks_conn = mock_conn
        hook.user_agent_header = {"User-Agent": "test-agent"}
        hook.token_timeout_seconds = 10

        with mock.patch(
            "aiofiles.open",
            side_effect=[
                _build_async_context_manager(mock_token_file),
                _build_async_context_manager(mock_namespace_file),
            ],
            autospec=True,
        ):
            async with aiohttp.ClientSession() as session:
                hook._session = session
                token = await hook._a_get_token()

        assert token == "async_databricks_token_extra"
