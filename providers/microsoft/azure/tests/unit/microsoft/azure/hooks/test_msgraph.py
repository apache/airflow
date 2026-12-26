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

import asyncio
import inspect
import json
from base64 import b64encode
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from json import JSONDecodeError
from os.path import dirname
from typing import cast
from unittest.mock import Mock, patch

import pytest
import time_machine
from httpx import AsyncClient, Headers, Response
from httpx._utils import URLPattern
from kiota_abstractions.method import Method
from kiota_abstractions.request_information import RequestInformation
from kiota_http.httpx_request_adapter import HttpxRequestAdapter
from kiota_serialization_json.json_parse_node import JsonParseNode
from kiota_serialization_text.text_parse_node import TextParseNode
from msgraph_core import APIVersion, NationalClouds
from opentelemetry.trace import Span

from airflow.exceptions import AirflowBadRequest, AirflowConfigException, AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException
from airflow.providers.microsoft.azure.exceptions import ThrottledRequestError
from airflow.providers.microsoft.azure.get_provider_info import get_provider_info
from airflow.providers.microsoft.azure.hooks.msgraph import (
    CachedAsyncTokenCredential,
    DefaultResponseHandler,
    KiotaRequestAdapterHook,
    MSGraphMailHook,
    _parse_retry_after,
    execute_callable,
    send_email,
)

from tests_common.test_utils.file_loading import load_file_from_resources, load_json_from_resources
from tests_common.test_utils.providers import get_provider_min_airflow_version
from unit.microsoft.azure.test_utils import (
    get_airflow_connection,
    mock_authentication_provider,
    mock_connection,
    mock_json_response,
    mock_response,
    mock_token_credentials,
    patch_hook,
    patch_hook_and_request_adapter,
)


class TestCachedAsyncTokenCredential:
    @pytest.mark.parametrize(
        ("closed", "expected"),
        (
            pytest.param(None, False),
            pytest.param(False, False),
            pytest.param(True, True),
        ),
    )
    def test_closed(self, closed: bool | None, expected: bool):
        actual = CachedAsyncTokenCredential(credential=mock_token_credentials(closed=closed))

        assert actual.closed == expected

    @pytest.mark.asyncio
    async def test_close(self):
        credential = mock_token_credentials()
        actual = CachedAsyncTokenCredential(credential=credential)

        await actual.close()
        credential.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_token(self):
        credential = mock_token_credentials()
        actual = CachedAsyncTokenCredential(credential=credential)

        await actual.get_token()
        credential.get_token.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_token_info(self):
        credential = mock_token_credentials()
        actual = CachedAsyncTokenCredential(credential=credential)

        await actual.get_token_info()
        credential.get_token_info.assert_called_once()


class TestKiotaRequestAdapterHook:
    def test_get_conn(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.warns(
                DeprecationWarning,
                match="get_conn is deprecated, please use the async get_async_conn method!",
            ):
                actual = hook.get_conn()

            assert isinstance(actual, HttpxRequestAdapter)
            assert actual.base_url == "https://graph.microsoft.com/v1.0/"

    @pytest.mark.asyncio
    async def test_get_async_conn(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = await hook.get_async_conn()

            assert isinstance(actual, HttpxRequestAdapter)
            assert actual.base_url == "https://graph.microsoft.com/v1.0/"

    @pytest.mark.asyncio
    async def test_get_async_conn_builds_one_adapter_for_concurrent_callers(self):
        """Hooks awaiting the same connection for the first time at once share a single request adapter."""
        with (
            patch_hook(),
            patch.object(
                KiotaRequestAdapterHook,
                "_build_request_adapter",
                autospec=True,
                side_effect=KiotaRequestAdapterHook._build_request_adapter,
            ) as mock_build_request_adapter,
        ):
            adapters = await asyncio.gather(
                *(KiotaRequestAdapterHook(conn_id="msgraph_api").get_async_conn() for _ in range(5))
            )

        mock_build_request_adapter.assert_called_once()
        assert all(adapter is adapters[0] for adapter in adapters)
        assert KiotaRequestAdapterHook.cached_request_adapters["msgraph_api"][1] is adapters[0]

    @pytest.mark.asyncio
    async def test_get_async_conn_with_custom_base_url(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                host="api.fabric.microsoft.com",
                api_version="v1",
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = await hook.get_async_conn()

            assert isinstance(actual, HttpxRequestAdapter)
            assert actual.base_url == "https://api.fabric.microsoft.com/v1/"

    @pytest.mark.asyncio
    async def test_get_async_conn_with_proxies_as_string(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                host="api.fabric.microsoft.com",
                api_version="v1",
                proxies="{'http': 'http://proxy:80', 'https': 'https://proxy:80'}",
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = await hook.get_async_conn()

            assert isinstance(actual, HttpxRequestAdapter)
            assert actual._http_client._mounts.get(URLPattern("http://"))
            assert actual._http_client._mounts.get(URLPattern("https://"))

    @pytest.mark.asyncio
    async def test_get_async_conn_with_proxies_as_invalid_string(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                host="api.fabric.microsoft.com",
                api_version="v1",
                proxies='["http://proxy:80", "https://proxy:80"]',
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.raises(AirflowConfigException):
                await hook.get_async_conn()

    @pytest.mark.asyncio
    async def test_get_async_conn_with_proxies_as_json(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                host="api.fabric.microsoft.com",
                api_version="v1",
                proxies='{"http": "http://proxy:80", "https": "https://proxy:80"}',
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = await hook.get_async_conn()

            assert isinstance(actual, HttpxRequestAdapter)
            assert actual._http_client._mounts.get(URLPattern("http://"))
            assert actual._http_client._mounts.get(URLPattern("https://"))

    def test_scopes_when_default(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            assert hook.scopes == [KiotaRequestAdapterHook.DEFAULT_SCOPE]

    def test_scopes_when_passed_as_string(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(
                conn_id="msgraph_api", scopes="https://microsoft.sharepoint.com/.default"
            )

            assert hook.scopes == ["https://microsoft.sharepoint.com/.default"]

    def test_scopes_when_passed_as_list(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(
                conn_id="msgraph_api", scopes=["https://microsoft.sharepoint.com/.default"]
            )

            assert hook.scopes == ["https://microsoft.sharepoint.com/.default"]

    def test_api_version(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", api_version=APIVersion.v1.value)

            assert hook.api_version == APIVersion.v1.value

    def test_api_version_when_none_is_explicitly_passed_as_api_version(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", api_version=None)

            assert not hook.api_version

    def test_get_api_version_when_empty_config_dict(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = hook.get_api_version({})

            assert actual == APIVersion.v1.value

    def test_get_api_version_when_api_version_in_config_dict(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            actual = hook.get_api_version({"api_version": "beta"})

            assert actual == APIVersion.beta.value

    def test_get_api_version_when_custom_api_version_in_config_dict(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", api_version="v1")
            actual = hook.get_api_version({})

            assert actual == "v1"

    def test_get_host_when_connection_has_scheme_and_host(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            connection = mock_connection(schema="https", host="graph.microsoft.de")
            actual = hook.get_host(connection)

            assert actual == NationalClouds.Germany.value

    def test_get_host_when_connection_has_no_scheme_or_host(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            connection = mock_connection()
            actual = hook.get_host(connection)

            assert actual == NationalClouds.Global.value

    def test_get_host_when_connection_has_no_scheme_or_host_but_hook_overrides_host(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(
                conn_id="msgraph_api", host="wabi-north-europe-o-primary-redirect.analysis.windows.net"
            )
            connection = mock_connection(schema="https", host=NationalClouds.Global.value)
            actual = hook.get_host(connection)

            assert actual == "https://wabi-north-europe-o-primary-redirect.analysis.windows.net"

    def test_execute_callable(self):
        response = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

        url, query_parameters = execute_callable(
            KiotaRequestAdapterHook.default_pagination,
            response=response,
        )

        assert url == response["@odata.nextLink"]
        assert not query_parameters

    def test_execute_callable_with_additional_parameters(self):
        response = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

        url, query_parameters = execute_callable(
            KiotaRequestAdapterHook.default_pagination,
            response=response,
            url="users",
            query_parameters={},
            data=None,
        )

        assert url == response["@odata.nextLink"]
        assert query_parameters == {}

    def test_execute_callable_when_required_parameter_is_missing(self):
        with pytest.raises(TypeError):
            execute_callable(KiotaRequestAdapterHook.default_pagination)

    @pytest.mark.asyncio
    async def test_tenant_id(self):
        with patch_hook():
            with patch(
                "airflow.providers.microsoft.azure.hooks.msgraph.ClientSecretCredential",
                autospec=True,
            ) as mock_credential_cls:
                hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
                await hook.get_async_conn()

                mock_credential_cls.assert_called_once()
                assert mock_credential_cls.call_args.kwargs.get("tenant_id") == "tenant-id"

    @pytest.mark.asyncio
    async def test_azure_tenant_id(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                azure_tenant_id="azure-tenant-id",
            )
        ):
            with patch(
                "airflow.providers.microsoft.azure.hooks.msgraph.ClientSecretCredential",
                autospec=True,
            ) as mock_credential_cls:
                hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
                await hook.get_async_conn()

                mock_credential_cls.assert_called_once()
                assert mock_credential_cls.call_args.kwargs.get("tenant_id") == "azure-tenant-id"

    @pytest.mark.asyncio
    async def test_proxies(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                proxies={"http": "http://proxy:80", "https": "https://proxy:80"},
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.warns(AirflowProviderDeprecationWarning):
                actual = hook.get_conn()

            assert actual._http_client._mounts

    @pytest.mark.asyncio
    async def test_proxies_override_with_empty_dict(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                proxies={"http": "http://proxy:80", "https": "https://proxy:80"},
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", proxies={})

            with pytest.warns(AirflowProviderDeprecationWarning):
                actual = hook.get_conn()

            assert not actual._http_client._mounts

    def test_encoded_query_parameters(self):
        actual = KiotaRequestAdapterHook.encoded_query_parameters(
            query_parameters={"$expand": "reports,users,datasets,dataflows,dashboards", "$top": 5000},
        )

        assert actual == {"%24expand": "reports,users,datasets,dataflows,dashboards", "%24top": 5000}

    @pytest.mark.asyncio
    async def test_request_information_with_custom_host(self):
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                host="api.fabric.microsoft.com",
                api_version="v1",
            )
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            request_info = hook.request_information(url="myorg/admin/apps", query_parameters={"$top": 5000})
            request_adapter = await hook.get_async_conn()
            request_adapter.set_base_url_for_request_information(request_info)

            assert isinstance(request_info, RequestInformation)
            assert isinstance(request_adapter, HttpxRequestAdapter)
            assert request_info.url == "https://api.fabric.microsoft.com/v1/myorg/admin/apps?%24top=5000"

    @pytest.mark.asyncio
    async def test_throw_failed_responses_with_text_plain_content_type(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            response = Mock(spec=Response)
            response.headers = {"content-type": "text/plain"}
            response.status_code = 429
            response.content = b"TenantThrottleThresholdExceeded"
            response.is_success = False
            span = Mock(spec=Span)

            conn = await hook.get_async_conn()
            actual = await conn.get_root_parse_node(response, span, span)

            assert isinstance(actual, TextParseNode)
            assert actual.get_str_value() == "TenantThrottleThresholdExceeded"

    @pytest.mark.asyncio
    async def test_throw_failed_responses_with_application_json_content_type(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            response = Mock(spec=Response)
            response.headers = {"content-type": "application/json"}
            response.status_code = 429
            response.content = b'{"error": {"code": "TenantThrottleThresholdExceeded"}}'
            response.is_success = False
            span = Mock(spec=Span)

            conn = await hook.get_async_conn()
            actual = await conn.get_root_parse_node(response, span, span)

            assert isinstance(actual, JsonParseNode)
            error_code = actual.get_child_node("error").get_child_node("code").get_str_value()
            assert error_code == "TenantThrottleThresholdExceeded"

    @pytest.mark.asyncio
    async def test_run(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = await hook.run(url="users")

            assert isinstance(actual, dict)
            assert actual == users

    @pytest.mark.asyncio
    async def test_paginated_run(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = await hook.paginated_run(url="users")

            assert isinstance(actual, list)
            assert actual == [users, next_users]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("query_parameters", "expected_skips"),
        [
            pytest.param(
                {"$top": 12, "$count": True},
                ["", "&%24skip=12", "&%24skip=24"],
                id="from_the_start",
            ),
            pytest.param(
                {"$top": 12, "$count": True, "$skip": 100},
                ["&%24skip=100", "&%24skip=112", "&%24skip=124"],
                id="from_a_user_supplied_offset",
            ),
        ],
    )
    async def test_paginated_run_advances_the_skip_offset_by_a_single_page(
        self, query_parameters, expected_skips
    ):
        messages = load_json_from_resources(dirname(__file__), "..", "resources", "messages.json")
        second_messages = load_json_from_resources(
            dirname(__file__), "..", "resources", "second_messages.json"
        )
        third_messages = load_json_from_resources(dirname(__file__), "..", "resources", "third_messages.json")
        response = mock_json_response(200, messages, second_messages, third_messages)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            # paginated_run mutates the query parameters it is given, so hand it a copy rather than
            # the dict pytest built once at collection time.
            await hook.paginated_run(url="users/messages", query_parameters=dict(query_parameters))

        urls = [call.args[1].url for call in mock_get_http_response.call_args_list]

        assert urls == [f"users/messages?%24top=12&%24count=true{skip}" for skip in expected_skips]

    @pytest.mark.asyncio
    async def test_paginated_run_refuses_cross_host_next_link(self):
        first_page = {
            "@odata.nextLink": "https://attacker.example/v1.0/users?$skiptoken=steal",
            "value": [{"id": "1"}],
        }
        response = mock_json_response(200, first_page)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.raises(ValueError, match="attacker.example"):
                await hook.paginated_run(url="users")

            # The off-host pagination link is refused before it is fetched, so the bearer
            # token is never sent to the attacker host.
            assert mock_get_http_response.call_count == 1

    @pytest.mark.asyncio
    async def test_paginated_run_hands_the_pages_collected_so_far_to_the_pagination_function(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)
        collected: list[list] = []

        def pagination_function(response, responses):
            collected.append(list(responses()))
            return response.get("@odata.nextLink"), None

        with patch_hook_and_request_adapter(response):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = await hook.paginated_run(url="users", pagination_function=pagination_function)

        assert actual == [users, next_users]
        assert collected == [[users], [users, next_users]]

    @pytest.mark.asyncio
    async def test_iter_paginated_run(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = [page async for page in hook.iter_paginated_run(url="users")]

            assert actual == [users, next_users]

    @pytest.mark.asyncio
    async def test_iter_paginated_run_requests_the_next_page_only_when_asked(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            pages = hook.iter_paginated_run(url="users")

            assert await anext(pages) == users
            assert mock_get_http_response.call_count == 1

            assert await anext(pages) == next_users
            assert mock_get_http_response.call_count == 2

            await pages.aclose()

    @pytest.mark.asyncio
    async def test_iter_paginated_run_stops_on_an_empty_response(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        response = mock_json_response(200, users, None)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = [page async for page in hook.iter_paginated_run(url="users")]

            assert actual == [users]
            assert mock_get_http_response.call_count == 2

    @pytest.mark.asyncio
    async def test_iter_paginated_run_refuses_cross_host_next_link(self):
        first_page = {
            "@odata.nextLink": "https://attacker.example/v1.0/users?$skiptoken=steal",
            "value": [{"id": "1"}],
        }
        response = mock_json_response(200, first_page)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.raises(ValueError, match="attacker.example"):
                [page async for page in hook.iter_paginated_run(url="users")]

            # The off-host pagination link is refused before it is fetched, so the bearer
            # token is never sent to the attacker host.
            assert mock_get_http_response.call_count == 1

    @pytest.mark.asyncio
    async def test_iter_paginated_run_does_not_read_a_yielded_page_again(self):
        first_page = {"@odata.count": 4, "value": [{"id": "1"}, {"id": "2"}]}
        second_page = {"@odata.count": 4, "value": [{"id": "3"}, {"id": "4"}]}
        response = mock_json_response(200, first_page, second_page, None)

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            ids = []

            async for page in hook.iter_paginated_run(url="users", query_parameters={"$top": 2}):
                # The consumer owns the page once it is yielded: emptying it must not end the pagination,
                # which ``default_pagination`` decides from ``value`` and ``@odata.count``.
                ids.extend(item["id"] for item in page.pop("value"))

            assert ids == ["1", "2", "3", "4"]
            assert mock_get_http_response.call_count == 3

    @pytest.mark.asyncio
    async def test_iter_paginated_run_with_a_custom_pagination_function(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        response = mock_json_response(200, users, users)
        seen: list[tuple[str, dict | None]] = []

        def skip_once(response, url, query_parameters):
            seen.append((url, query_parameters))
            if query_parameters and query_parameters.get("$skip"):
                return None, query_parameters
            return url, {"$top": 1, "$skip": 1}

        with patch_hook_and_request_adapter(response) as mocks:
            mock_get_http_response = mocks[-1]
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            actual = [
                page
                async for page in hook.iter_paginated_run(
                    url="users", query_parameters={"$top": 1}, pagination_function=skip_once
                )
            ]

            assert actual == [users, users]
            assert seen == [("users", {"$top": 1}), ("users", {"$top": 1, "$skip": 1})]
            assert mock_get_http_response.call_count == 2

    @pytest.mark.asyncio
    async def test_iter_paginated_run_does_not_pass_responses_to_the_pagination_function(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

        def needs_responses(response, responses):
            return None, None

        with patch_hook_and_request_adapter(mock_json_response(200, users)):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.raises(TypeError, match="responses"):
                [
                    page
                    async for page in hook.iter_paginated_run(
                        url="users", pagination_function=needs_responses
                    )
                ]

    @pytest.mark.asyncio
    async def test_assert_allowed_host_refuses_another_host(self):
        with patch_hook_and_request_adapter(mock_json_response(200, {})):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with pytest.raises(ValueError, match="attacker.example"):
                await hook.assert_allowed_host("https://attacker.example/v1.0/users")

    @pytest.mark.asyncio
    async def test_assert_allowed_host_accepts_a_relative_url(self):
        with patch_hook_and_request_adapter(mock_json_response(200, {})):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            await hook.assert_allowed_host("users?$skip=100")

    @pytest.mark.asyncio
    async def test_assert_allowed_host_accepts_a_host_listed_in_the_connection(self):
        with patch_hook_and_request_adapter(
            mock_json_response(200, {}),
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id, allowed_hosts="graph.microsoft.com,other.example"
            ),
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            await hook.assert_allowed_host("https://other.example/v1.0/users")

    @pytest.mark.asyncio
    async def test_get_async_conn_reads_the_extra_with_get_async_extra_dejson(self):
        """The extra comes from the async compat helper, which masks its secrets off the sync Task SDK path."""
        with (
            patch_hook(),
            patch(
                "airflow.providers.microsoft.azure.hooks.msgraph.get_async_extra_dejson",
                autospec=True,
                side_effect=lambda connection: json.loads(connection.extra),
            ) as mock_get_async_extra_dejson,
        ):
            hook = KiotaRequestAdapterHook(conn_id="msgraph_async_extra")
            await hook.get_async_conn()

        mock_get_async_extra_dejson.assert_awaited_once()
        assert mock_get_async_extra_dejson.await_args.args[0].conn_id == "msgraph_async_extra"

    @pytest.mark.asyncio
    async def test_build_request_adapter_masks_secrets(self):
        """Test that sensitive data is masked when building request adapter."""
        with patch_hook(
            side_effect=lambda conn_id: get_airflow_connection(
                conn_id=conn_id,
                password="my_secret_password",
                proxies={"http": "http://user:pass@proxy:3128"},
            )
        ):
            with patch(
                "airflow.providers.microsoft.azure.hooks.msgraph.redact", autospec=True
            ) as mock_redact:
                mock_redact.side_effect = lambda x, name=None: "***" if x else x

                hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
                await hook.get_async_conn()

                assert mock_redact.call_count >= 3
                mock_redact.assert_any_call({"http": "http://user:pass@proxy:3128"}, name="proxies")
                mock_redact.assert_any_call("my_secret_password", name="client_secret")

    def test_msal_returns_none_when_authority_matches_no_proxy(self):
        hook = KiotaRequestAdapterHook(conn_id="msgraph")

        proxies = {"http": "http://proxy", "no": "*.example.com"}
        authority = "api.example.com"

        result = hook.to_msal_proxies(authority, proxies)

        assert result is None

    def test_msal_returns_proxies_when_authority_does_not_match_no_proxy(self):
        hook = KiotaRequestAdapterHook(conn_id="msgraph")

        proxies = {"http": "http://proxy", "no": "*.example.com"}
        authority = "api.other.com"

        result = hook.to_msal_proxies(authority, proxies)

        assert result == proxies

    def test_msal_returns_proxies_when_no_authority_no_proxy_key(self):
        hook = KiotaRequestAdapterHook(conn_id="msgraph")

        proxies = {"no": "*example.com"}
        authority = None

        result = hook.to_msal_proxies(authority, proxies)

        assert result == proxies

    def test_msal_returns_proxies_when_no_authority_with_proxy_key(self):
        hook = KiotaRequestAdapterHook(conn_id="msgraph")

        proxies = {"http": "http://proxy"}
        authority = None

        result = hook.to_msal_proxies(authority, proxies)

        assert result == proxies

    def test_get_credentials_returns_async_client_secret_credential(self):
        """get_credentials must return an async context manager (azure.identity.aio credential)."""
        hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
        config = {"tenant_id": "tenant-id"}

        credentials = hook.get_credentials(
            login="client_id",
            password="client_secret",
            config=config,
            authority=None,
            verify=True,
            proxies=None,
        )

        assert isinstance(credentials, AbstractAsyncContextManager)

    def test_get_credentials_returns_async_certificate_credential(self):
        """get_credentials must return an async context manager when certificate_data is set."""
        import datetime

        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import NameOID

        private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test")])
        cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(private_key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.datetime.now(datetime.UTC))
            .not_valid_after(datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1))
            .sign(private_key, hashes.SHA256())
        )
        pem = private_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        ) + cert.public_bytes(serialization.Encoding.PEM)

        hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
        config = {
            "tenant_id": "tenant-id",
            "certificate_data": pem.decode(),
        }

        credentials = hook.get_credentials(
            login="client_id",
            password=None,
            config=config,
            authority=None,
            verify=True,
            proxies=None,
        )

        assert isinstance(credentials, AbstractAsyncContextManager)

    @pytest.mark.asyncio
    async def test_get_async_conn_uses_async_credentials(self):
        """get_async_conn must build a request adapter backed by async credentials."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            request_adapter = await hook.get_async_conn()

            adapter: HttpxRequestAdapter = cast("HttpxRequestAdapter", request_adapter)
            # Reach into the auth provider chain to retrieve the underlying credential object.
            access_token_provider = adapter._authentication_provider.access_token_provider
            credentials = access_token_provider._credentials

            assert isinstance(credentials, AbstractAsyncContextManager)

    @pytest.mark.asyncio
    async def test_get_async_conn_rebuilds_adapter_when_http_client_is_closed(self):
        """get_async_conn evicts and rebuilds the adapter when the cached HTTP client is already closed."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            stale_adapter = Mock(spec=HttpxRequestAdapter)
            stale_adapter._http_client = Mock(spec=AsyncClient, is_closed=True)
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, stale_adapter)

            fresh_adapter = Mock(spec=HttpxRequestAdapter)
            fresh_adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            fresh_adapter.base_url = "https://graph.microsoft.com/v1.0"

            with patch.object(
                hook, "_build_request_adapter", return_value=("v1.0", fresh_adapter), autospec=True
            ):
                result = await hook.get_async_conn()

            assert result is fresh_adapter
            assert hook.cached_request_adapters[hook.conn_id] == ("v1.0", fresh_adapter)

    @pytest.mark.asyncio
    async def test_get_async_conn_rebuilds_adapter_when_credentials_session_is_closed(self):
        """get_async_conn evicts and rebuilds the adapter when the cached HTTP client is already closed."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            stale_adapter = Mock(spec=HttpxRequestAdapter)
            stale_adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            stale_adapter._authentication_provider = mock_authentication_provider(closed=True)
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, stale_adapter)

            fresh_adapter = Mock(spec=HttpxRequestAdapter)
            fresh_adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            fresh_adapter.base_url = "https://graph.microsoft.com/v1.0"

            with patch.object(
                hook, "_build_request_adapter", return_value=("v1.0", fresh_adapter), autospec=True
            ):
                result = await hook.get_async_conn()

            assert result is fresh_adapter
            assert hook.cached_request_adapters[hook.conn_id] == ("v1.0", fresh_adapter)

    @pytest.mark.asyncio
    async def test_get_async_conn_does_not_rebuild_adapter_when_transport_never_opened(self):
        """get_async_conn must keep the cached adapter when transport has never been opened (session is None)."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
            adapter = Mock(spec=HttpxRequestAdapter)
            adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            adapter._authentication_provider = mock_authentication_provider()
            adapter.base_url = "https://graph.microsoft.com/v1.0"
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, adapter)

            result = await hook.get_async_conn()

            assert result is adapter

    @pytest.mark.asyncio
    async def test_send_request_invalidates_cache_and_raises_on_any_error(self):
        """send_request evicts the cached adapter, closes it, and re-raises on any request error."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            adapter = Mock(spec=HttpxRequestAdapter)
            adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            adapter._authentication_provider = mock_authentication_provider(closed=False)
            adapter.base_url = "https://graph.microsoft.com/v1.0"
            adapter.send_no_response_content_async.side_effect = RuntimeError("some error")
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, adapter)

            access_token_provider = adapter._authentication_provider.access_token_provider
            credential = access_token_provider._credentials._credential

            with pytest.raises(RuntimeError, match="some error"):
                await hook.run(url="users")

            adapter.send_no_response_content_async.assert_called_once()
            assert hook.conn_id not in hook.cached_request_adapters
            adapter._http_client.aclose.assert_awaited_once()
            credential.close.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param("401 Unauthorized", id="unauthorized"),
            pytest.param("403 Forbidden: TokenExpired", id="forbidden-token-expired"),
        ],
    )
    async def test_send_request_invalidates_cache_and_raises_on_permission_error(self, error: str):
        """
        send_request evicts the cached adapter, closes it, and re-raises when the API rejects the token.

        Microsoft Graph reports an expired token as 401, Power BI as 403 with error code TokenExpired;
        the response handler maps both to PermissionError.
        """
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            adapter = Mock(spec=HttpxRequestAdapter)
            adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            adapter._authentication_provider = mock_authentication_provider(closed=False)
            adapter.base_url = "https://graph.microsoft.com/v1.0"
            adapter.send_no_response_content_async.side_effect = PermissionError(error)
            hook.cached_request_adapters[hook.conn_id] = ("v1.0", adapter)

            access_token_provider = adapter._authentication_provider.access_token_provider
            credential = access_token_provider._credentials._credential

            with pytest.raises(PermissionError, match=error):
                await hook.run(url="users")

            adapter.send_no_response_content_async.assert_called_once()
            assert hook.conn_id not in hook.cached_request_adapters
            adapter._http_client.aclose.assert_awaited_once()
            credential.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_close_closes_http_client_and_credential(self):
        """close() closes the cached HTTP client and the underlying credential, then evicts the cache."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            adapter = Mock(spec=HttpxRequestAdapter)
            adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            adapter._authentication_provider = mock_authentication_provider(closed=False)
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, adapter)

            access_token_provider = adapter._authentication_provider.access_token_provider
            credential = access_token_provider._credentials._credential

            await hook.close()

            adapter._http_client.aclose.assert_awaited_once()
            credential.close.assert_awaited_once()
            assert hook.conn_id not in hook.cached_request_adapters

    @pytest.mark.asyncio
    async def test_close_is_a_no_op_when_nothing_is_cached(self):
        """close() does nothing when there is no cached request adapter for the conn_id."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            await hook.close()

            assert hook.conn_id not in hook.cached_request_adapters

    def test_run_sync_returns_result_and_closes_cached_adapter(self):
        """run_sync closes the adapter before asyncio.run tears down the loop it is bound to."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            adapter = Mock(spec=HttpxRequestAdapter)
            adapter._http_client = Mock(spec=AsyncClient, is_closed=False)
            adapter._authentication_provider = mock_authentication_provider(closed=False)
            hook.cached_request_adapters[hook.conn_id] = (hook.api_version, adapter)

            async def request():
                return "response"

            assert hook.run_sync(request()) == "response"
            adapter._http_client.aclose.assert_awaited_once()
            assert hook.conn_id not in hook.cached_request_adapters

    @pytest.mark.asyncio
    async def test_run_sync_refuses_a_running_event_loop(self):
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            async def request():
                return "response"

            coroutine = request()

            with pytest.raises(RuntimeError, match="cannot be called from a running event loop"):
                hook.run_sync(coroutine)

            assert coroutine.cr_frame is None

    def test_allowed_hosts_is_empty_list_when_not_configured(self):
        """An unset allowed_hosts/authority must yield []."""
        actual = KiotaRequestAdapterHook.get_allowed_hosts(None, {})

        assert actual == []

    def test_allowed_hosts_from_config(self):
        """A configured allowed_hosts string must be split into a list."""
        actual = KiotaRequestAdapterHook.get_allowed_hosts(
            None, {"allowed_hosts": "api.powerbi.com,login.microsoftonline.com"}
        )

        assert actual == ["api.powerbi.com", "login.microsoftonline.com"]


class TestKiotaRequestAdapterHookProtocol:
    """Test protocol handling in KiotaRequestAdapterHook."""

    def test_init_with_https_protocol(self):
        """Test that URL with https protocol is preserved."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host="https://api.powerbi.com")
            assert hook.host == "https://api.powerbi.com"

    def test_init_with_http_protocol(self):
        """Test that URL with http protocol is preserved."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host="http://api.powerbi.com")
            assert hook.host == "http://api.powerbi.com"

    def test_init_without_protocol(self):
        """Test that URL without protocol gets https added."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host="api.powerbi.com")
            assert hook.host == "https://api.powerbi.com"

    def test_init_with_none_host(self):
        """Test that None host remains None."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host=None)
            assert hook.host is None

    def test_init_with_empty_host(self):
        """Test that empty string host becomes None."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host="")
            assert hook.host is None

    def test_get_host_with_protocol_in_host_parameter(self):
        """Test get_host returns self.host when it already has protocol."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host="https://api.powerbi.com")
            connection = mock_connection(schema="https", host="graph.microsoft.com")
            actual = hook.get_host(connection)
            assert actual == "https://api.powerbi.com"

    def test_get_host_without_host_parameter_uses_connection(self):
        """Test get_host builds URL from connection when self.host is None."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host=None)
            connection = mock_connection(schema="https", host="graph.microsoft.com")
            actual = hook.get_host(connection)
            assert actual == "https://graph.microsoft.com"

    def test_get_host_fallback_to_default_when_no_connection_info(self):
        """Test get_host returns default when no host info available."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host=None)
            connection = mock_connection(schema=None, host=None)
            actual = hook.get_host(connection)
            assert actual == NationalClouds.Global.value

    def test_get_host_with_none_schema_uses_https_fallback(self):
        """Test get_host uses https fallback when connection.schema is None but host exists."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api", host=None)
            hook.host = "api.powerbi.com"
            connection = mock_connection(schema=None, host="dummy.com")
            actual = hook.get_host(connection)
            assert actual == "https://api.powerbi.com"

    def test_ensure_protocol_warns_when_adding_protocol(self):
        """Test that _ensure_protocol logs warning when adding protocol."""
        with patch_hook():
            hook = KiotaRequestAdapterHook(conn_id="msgraph_api")

            with patch.object(hook.log, "warning", autospec=True) as mock_warning:
                result = hook._ensure_protocol("api.powerbi.com")

                assert result == "https://api.powerbi.com"
                mock_warning.assert_called_once()
                assert "missing protocol prefix" in mock_warning.call_args[0][0].lower()


class TestResponseHandler:
    def test_default_response_handler_when_json(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        response = mock_json_response(200, users)

        actual = asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert isinstance(actual, dict)
        assert actual == users

    def test_default_response_handler_when_not_json(self):
        response = mock_json_response(200, JSONDecodeError("", "", 0))

        actual = asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert actual == {}

    def test_default_response_handler_when_content(self):
        users = load_file_from_resources(dirname(__file__), "..", "resources", "users.json").encode()
        response = mock_response(200, users)

        actual = asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert isinstance(actual, bytes)
        assert actual == users

    def test_default_response_handler_when_unicode_content(self):
        dummy = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        response = mock_response(200, dummy)
        response.json.side_effect = UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")

        actual = asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert isinstance(actual, bytes)
        assert actual == dummy

    def test_default_response_handler_when_no_content_but_headers(self):
        response = mock_response(200, headers={"RequestId": "ffb6096e-d409-4826-aaeb-b5d4b165dc4d"})

        actual = asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert isinstance(actual, dict)
        assert actual["requestid"] == "ffb6096e-d409-4826-aaeb-b5d4b165dc4d"

    def test_handle_response_async_when_bad_request(self):
        response = mock_json_response(400, {})

        with pytest.raises(AirflowBadRequest):
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

    def test_handle_response_async_when_unauthorized(self):
        response = mock_json_response(401, {})

        with pytest.raises(PermissionError):
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

    def test_handle_response_async_when_forbidden(self):
        """Power BI reports an expired access token as 403 Forbidden with error code TokenExpired."""
        body = {
            "error": {
                "code": "TokenExpired",
                "message": "Access token has expired, resubmit with a new access token",
            }
        }
        response = mock_json_response(403, body)

        with pytest.raises(PermissionError) as exc_info:
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert exc_info.value.args == (body,)

    def test_handle_response_async_when_not_found(self):
        response = mock_json_response(404, {})

        with pytest.raises(AirflowNotFoundException):
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

    def test_handle_response_async_when_internal_server_error(self):
        response = mock_json_response(500, {})

        with pytest.raises(AirflowException) as exc_info:
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert not isinstance(exc_info.value, ThrottledRequestError)

    @pytest.mark.parametrize("status_code", [429, 503])
    def test_handle_response_async_when_throttled(self, status_code):
        body = {"error": {"code": "TooManyRequests"}}
        response = mock_json_response(status_code, body)
        response.headers = Headers({"Retry-After": "120"})

        with pytest.raises(ThrottledRequestError) as exc_info:
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert isinstance(exc_info.value, AirflowException)
        assert exc_info.value.args == (body,)
        assert exc_info.value.status_code == status_code
        assert exc_info.value.retry_after == 120

    def test_handle_response_async_when_throttled_without_retry_after(self):
        response = mock_json_response(429, {})

        with pytest.raises(ThrottledRequestError) as exc_info:
            asyncio.run(DefaultResponseHandler().handle_response_async(response, None))

        assert exc_info.value.retry_after is None

    # TODO: Elad: review this after merging the bump 2.10 PR
    # We should not have specific provider test block the release
    @pytest.mark.xfail(reason="TODO: Remove")
    def test_when_provider_min_airflow_version_is_2_10_or_higher_remove_obsolete_code(self):
        """
        Once this test starts failing due to the fact that the minimum Airflow version is now 2.10.0 or higher
        for this provider, you should remove the obsolete code in the get_proxies method of the
        KiotaRequestAdapterHook and remove this test.  This test was added to make sure to not forget to
        remove the fallback code for backward compatibility with Airflow 2.9.x which isn't need anymore once
        this provider depends on Airflow 2.10.0 or higher.
        """
        min_airflow_version = get_provider_min_airflow_version("apache-airflow-providers-microsoft-azure")

        # Check if the current Airflow version is 2.10.0 or higher
        if min_airflow_version[0] >= 3 or (min_airflow_version[0] >= 2 and min_airflow_version[1] >= 10):
            method_source = inspect.getsource(KiotaRequestAdapterHook.get_proxies)
            raise AirflowProviderDeprecationWarning(
                f"Check TODO's to remove obsolete code in get_proxies method:\n\r\n\r\t\t\t{method_source}"
            )


class TestParseRetryAfter:
    @pytest.mark.parametrize(
        ("retry_after", "expected"),
        [
            pytest.param("120", 120, id="seconds"),
            pytest.param("1.5", 1.5, id="fractional seconds"),
            pytest.param("-5", 0, id="negative seconds"),
            pytest.param(None, None, id="absent"),
            pytest.param("", None, id="empty"),
            pytest.param("soon", None, id="unreadable"),
        ],
    )
    def test_parse_retry_after(self, retry_after, expected):
        assert _parse_retry_after(retry_after) == expected

    NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)

    @time_machine.travel(NOW, tick=False)
    def test_parse_retry_after_when_http_date(self):
        moment = self.NOW + timedelta(minutes=5)

        assert _parse_retry_after(format_datetime(moment, usegmt=True)) == 300

    @time_machine.travel(NOW, tick=False)
    def test_parse_retry_after_when_http_date_has_passed(self):
        moment = self.NOW - timedelta(minutes=5)

        assert _parse_retry_after(format_datetime(moment, usegmt=True)) == 0


class TestMSGraphMailHook:
    FROM_EMAIL = "airflow@example.com"

    @staticmethod
    def get_request_information(mock_get_http_response) -> RequestInformation:
        return mock_get_http_response.call_args.args[1]

    @pytest.mark.parametrize(
        ("addresses", "expected"),
        (
            pytest.param(None, [], id="none"),
            pytest.param("", [], id="empty-string"),
            pytest.param("first@example.com", ["first@example.com"], id="single-address"),
            pytest.param(
                "first@example.com,second@example.com",
                ["first@example.com", "second@example.com"],
                id="comma-separated",
            ),
            pytest.param(
                "first@example.com ; second@example.com",
                ["first@example.com", "second@example.com"],
                id="semicolon-separated",
            ),
            pytest.param(
                ["first@example.com", "second@example.com"],
                ["first@example.com", "second@example.com"],
                id="list",
            ),
        ),
    )
    def test_extract_email_addresses(self, addresses, expected):
        assert MSGraphMailHook.extract_email_addresses(addresses) == expected

    @pytest.mark.parametrize(
        ("from_email", "expected"),
        (
            pytest.param(FROM_EMAIL, FROM_EMAIL, id="bare-address"),
            pytest.param(f"Airflow alerts <{FROM_EMAIL}>", FROM_EMAIL, id="with-display-name"),
        ),
    )
    def test_extract_sender(self, from_email, expected):
        assert MSGraphMailHook.extract_sender(from_email) == expected

    @pytest.mark.parametrize(
        "from_email",
        (
            pytest.param(None, id="none"),
            pytest.param("", id="empty"),
            pytest.param("Airflow alerts <>", id="display-name-without-an-address"),
        ),
    )
    def test_extract_sender_without_a_mailbox(self, from_email):
        with pytest.raises(ValueError, match="mailbox to send from is required"):
            MSGraphMailHook.extract_sender(from_email)

    def test_build_message(self, tmp_path):
        attachment = tmp_path / "report.csv"
        attachment.write_bytes(b"a,b\n1,2\n")

        actual = MSGraphMailHook.build_message(
            to="first@example.com,second@example.com",
            subject="Airflow alert",
            html_content="<b>Something</b> happened",
            files=[attachment.as_posix()],
            cc="cc@example.com",
            bcc=["bcc@example.com"],
            custom_headers={"x-custom": 1},
        )

        assert actual == {
            "subject": "Airflow alert",
            "body": {"contentType": "HTML", "content": "<b>Something</b> happened"},
            "toRecipients": [
                {"emailAddress": {"address": "first@example.com"}},
                {"emailAddress": {"address": "second@example.com"}},
            ],
            "ccRecipients": [{"emailAddress": {"address": "cc@example.com"}}],
            "bccRecipients": [{"emailAddress": {"address": "bcc@example.com"}}],
            "attachments": [
                {
                    "@odata.type": "#microsoft.graph.fileAttachment",
                    "name": "report.csv",
                    "contentType": "text/csv",
                    "contentBytes": b64encode(b"a,b\n1,2\n").decode("ascii"),
                }
            ],
            "internetMessageHeaders": [{"name": "x-custom", "value": "1"}],
        }

    def test_build_message_without_recipients(self):
        with pytest.raises(ValueError, match="No recipients"):
            MSGraphMailHook.build_message(to=[], subject="Airflow alert", html_content="Something happened")

    def test_build_attachments(self, tmp_path):
        attachment = tmp_path / "report.csv"
        attachment.write_bytes(b"a,b\n1,2\n")

        assert MSGraphMailHook.build_attachments([attachment.as_posix()]) == [
            {
                "@odata.type": "#microsoft.graph.fileAttachment",
                "name": "report.csv",
                "contentType": "text/csv",
                "contentBytes": b64encode(b"a,b\n1,2\n").decode("ascii"),
            }
        ]

    def test_build_attachments_when_the_attachments_are_too_large(self, tmp_path):
        first = tmp_path / "first.csv"
        first.write_bytes(b"x" * MSGraphMailHook.MAX_ATTACHMENTS_SIZE)
        second = tmp_path / "second.csv"
        second.write_bytes(b"x")

        with pytest.raises(ValueError, match="add up to at least 3145729 bytes"):
            MSGraphMailHook.build_attachments([first.as_posix(), second.as_posix()])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "from_email",
        (
            pytest.param(FROM_EMAIL, id="bare-address"),
            pytest.param(f"Airflow alerts <{FROM_EMAIL}>", id="with-display-name"),
        ),
    )
    async def test_asend_email(self, from_email):
        with patch_hook_and_request_adapter(mock_json_response(202)) as mocks:
            mock_get_http_response = mocks[-1]
            hook = MSGraphMailHook(conn_id="msgraph_api")

            await hook.asend_email(
                from_email=from_email,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
                save_to_sent_items=False,
            )

            request_information = self.get_request_information(mock_get_http_response)
            assert request_information.http_method == Method.POST
            request_information.path_parameters["baseurl"] = "https://graph.microsoft.com/v1.0/"
            assert (
                request_information.url
                == "https://graph.microsoft.com/v1.0/users/airflow%40example.com/sendMail"
            )
            assert json.loads(request_information.content) == {
                "message": {
                    "subject": "Airflow alert",
                    "body": {"contentType": "HTML", "content": "Something happened"},
                    "toRecipients": [{"emailAddress": {"address": "user@example.com"}}],
                },
                "saveToSentItems": False,
            }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("from_email", (pytest.param(None, id="none"), pytest.param("", id="empty")))
    async def test_asend_email_without_a_sender_mailbox(self, from_email):
        hook = MSGraphMailHook(conn_id="msgraph_api")

        with pytest.raises(ValueError, match="mailbox to send from is required"):
            await hook.asend_email(
                from_email=from_email,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
            )

    @pytest.mark.asyncio
    async def test_asend_email_when_dryrun(self):
        with patch_hook_and_request_adapter(mock_json_response(202)) as mocks:
            mock_get_http_response = mocks[-1]
            hook = MSGraphMailHook(conn_id="msgraph_api")

            await hook.asend_email(
                from_email=self.FROM_EMAIL,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
                dryrun=True,
            )

            mock_get_http_response.assert_not_called()

    @pytest.mark.asyncio
    async def test_asend_email_when_dryrun_still_builds_the_message(self):
        hook = MSGraphMailHook(conn_id="msgraph_api")

        with pytest.raises(ValueError, match="No recipients"):
            await hook.asend_email(
                from_email=self.FROM_EMAIL,
                to=[],
                subject="Airflow alert",
                html_content="Something happened",
                dryrun=True,
            )

    def test_send_email(self):
        with patch_hook_and_request_adapter(mock_json_response(202)) as mocks:
            mock_get_http_response = mocks[-1]
            hook = MSGraphMailHook(conn_id="msgraph_api")

            hook.send_email(
                from_email=self.FROM_EMAIL,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
            )

            request_information = self.get_request_information(mock_get_http_response)
            assert json.loads(request_information.content)["saveToSentItems"] is True
            # The adapter is bound to the event loop asyncio.run just closed, so it must not be reused.
            assert "msgraph_api" not in MSGraphMailHook.cached_request_adapters

    def test_send_email_without_a_sender_mailbox(self):
        hook = MSGraphMailHook(conn_id="msgraph_api")

        # The connection is never opened, so the cleanup in the sync wrapper has nothing to close.
        with pytest.raises(ValueError, match="mailbox to send from is required"):
            hook.send_email(
                from_email=None,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
            )

    @pytest.mark.asyncio
    async def test_send_email_inside_a_running_event_loop(self):
        hook = MSGraphMailHook(conn_id="msgraph_api")

        with pytest.raises(RuntimeError, match="await asend_email instead"):
            hook.send_email(
                from_email=self.FROM_EMAIL,
                to="user@example.com",
                subject="Airflow alert",
                html_content="Something happened",
            )


class TestSendEmail:
    @patch("airflow.providers.microsoft.azure.hooks.msgraph.MSGraphMailHook", autospec=True)
    def test_send_email(self, mock_hook):
        send_email(
            to="user@example.com",
            subject="Airflow alert",
            html_content="Something happened",
            conn_id="msgraph_api",
            from_email="airflow@example.com",
        )

        mock_hook.assert_called_once_with(conn_id="msgraph_api")
        mock_hook.return_value.send_email.assert_called_once_with(
            from_email="airflow@example.com",
            to="user@example.com",
            subject="Airflow alert",
            html_content="Something happened",
            files=None,
            cc=None,
            bcc=None,
            custom_headers=None,
            dryrun=False,
        )

    @patch("airflow.providers.microsoft.azure.hooks.msgraph.MSGraphMailHook", autospec=True)
    def test_send_email_without_conn_id(self, mock_hook):
        mock_hook.default_conn_name = MSGraphMailHook.default_conn_name

        send_email(
            to="user@example.com",
            subject="Airflow alert",
            html_content="Something happened",
            conn_id=None,
            from_email="airflow@example.com",
        )

        mock_hook.assert_called_once_with(conn_id="msgraph_default")

    @patch("airflow.providers.microsoft.azure.hooks.msgraph.MSGraphMailHook", autospec=True)
    def test_send_email_without_from_email(self, mock_hook):
        with pytest.raises(ValueError, match="`from_email` configuration has to be set"):
            send_email(to="user@example.com", subject="Airflow alert", html_content="Something happened")

        mock_hook.assert_not_called()

    @patch("airflow.providers.microsoft.azure.hooks.msgraph.MSGraphMailHook", autospec=True)
    def test_send_email_when_dryrun(self, mock_hook):
        send_email(
            to="user@example.com",
            subject="Airflow alert",
            html_content="Something happened",
            dryrun=True,
            from_email="airflow@example.com",
        )

        assert mock_hook.return_value.send_email.call_args.kwargs["dryrun"] is True

    def test_send_email_when_dryrun_reports_an_invalid_message(self):
        with pytest.raises(ValueError, match="No recipients"):
            send_email(
                to=[],
                subject="Airflow alert",
                html_content="Something happened",
                dryrun=True,
                from_email="airflow@example.com",
            )


def test_certificate_data_conn_field_is_password():
    (conn_type_info,) = (
        info for info in get_provider_info()["connection-types"] if info["connection-type"] == "msgraph"
    )
    assert conn_type_info["conn-fields"]["certificate_data"]["schema"]["format"] == "password"


@pytest.mark.parametrize(
    ("airflow_v_3_0_plus", "expected_field_class"),
    [(True, "PasswordField"), (False, "StringField")],
    ids=["airflow-3", "airflow-2"],
)
def test_certificate_data_form_field(monkeypatch, airflow_v_3_0_plus, expected_field_class):
    pytest.importorskip("flask_appbuilder")
    monkeypatch.setattr(
        "airflow.providers.microsoft.azure.hooks.msgraph.AIRFLOW_V_3_0_PLUS", airflow_v_3_0_plus
    )

    widgets = KiotaRequestAdapterHook.get_connection_form_widgets()

    assert widgets["certificate_data"].field_class.__name__ == expected_field_class
