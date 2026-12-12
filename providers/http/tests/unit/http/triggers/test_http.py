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

from asyncio import Future
from http.cookies import SimpleCookie
from typing import Any
from unittest import mock

import pytest
from aiohttp.client_reqrep import ClientResponse
from multidict import CIMultiDict, CIMultiDictProxy
from requests.structures import CaseInsensitiveDict
from yarl import URL

from airflow.models import Connection
from airflow.providers.http.exceptions import HttpErrorException
from airflow.providers.http.triggers.http import (
    HttpEventTrigger,
    HttpResponseSerializer,
    HttpSensorTrigger,
    HttpTrigger,
)
from airflow.triggers.base import TriggerEvent

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

HTTP_PATH = "airflow.providers.http.triggers.http.{}"
TEST_CONN_ID = "http_default"
TEST_AUTH_TYPE = None
TEST_METHOD = "POST"
TEST_ENDPOINT = "endpoint"
TEST_HEADERS = {"Authorization": "Bearer test"}
TEST_DATA = {"key": "value"}
TEST_EXTRA_OPTIONS: dict[str, Any] = {}
TEST_RESPONSE_CHECK_PATH = "mock.path"
TEST_POLL_INTERVAL = 5


@pytest.fixture
def trigger():
    return HttpTrigger(
        http_conn_id=TEST_CONN_ID,
        auth_type=TEST_AUTH_TYPE,
        method=TEST_METHOD,
        endpoint=TEST_ENDPOINT,
        headers=TEST_HEADERS,
        data=TEST_DATA,
        extra_options=TEST_EXTRA_OPTIONS,
    )


@pytest.fixture
def sensor_trigger():
    return HttpSensorTrigger(
        http_conn_id=TEST_CONN_ID,
        endpoint=TEST_ENDPOINT,
        method=TEST_METHOD,
        headers=TEST_HEADERS,
        data=TEST_DATA,
        extra_options=TEST_EXTRA_OPTIONS,
    )


@pytest.fixture
def event_trigger():
    return HttpEventTrigger(
        http_conn_id=TEST_CONN_ID,
        auth_type=TEST_AUTH_TYPE,
        method=TEST_METHOD,
        endpoint=TEST_ENDPOINT,
        headers=TEST_HEADERS,
        data=TEST_DATA,
        extra_options=TEST_EXTRA_OPTIONS,
        response_check_path=TEST_RESPONSE_CHECK_PATH,
        poll_interval=TEST_POLL_INTERVAL,
    )


@pytest.fixture
def client_response():
    client_response = mock.AsyncMock(ClientResponse)
    client_response.read.return_value = b"content"
    client_response.status = 200
    client_response.headers = CIMultiDictProxy(CIMultiDict([("header", "value")]))
    client_response.url = URL("https://example.com")
    client_response.history = ()
    client_response.get_encoding.return_value = "utf-8"
    client_response.reason = "reason"
    client_response.cookies = SimpleCookie()
    return client_response


class TestHttpTrigger:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_default", conn_type="http", host="test:8080/", extra='{"bearer": "test"}'
            )
        )

    @staticmethod
    def _mock_run_result(result_to_mock):
        f = Future()
        f.set_result(result_to_mock)
        return f

    def test_serialization(self, trigger):
        """
        Asserts that the HttpTrigger correctly serializes its arguments
        and classpath.
        """
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.http.triggers.http.HttpTrigger"
        assert kwargs == {
            "http_conn_id": TEST_CONN_ID,
            "auth_type": TEST_AUTH_TYPE,
            "method": TEST_METHOD,
            "endpoint": TEST_ENDPOINT,
            "headers": TEST_HEADERS,
            "data": TEST_DATA,
            "extra_options": TEST_EXTRA_OPTIONS,
        }

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_on_success_yield_successfully(self, mock_hook, trigger, client_response):
        """
        Tests the HttpTrigger only fires once the job execution reaches a successful state.
        """
        mock_hook.return_value.run.return_value = self._mock_run_result(client_response)
        response = await HttpTrigger._convert_response(client_response)

        generator = trigger.run()
        actual = await generator.asend(None)
        assert actual == TriggerEvent(
            {"status": "success", "response": HttpResponseSerializer.serialize(response)}
        )

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_on_exec_yield_successfully(self, mock_hook, trigger):
        """
        Test that HttpTrigger fires the correct event in case of an error.
        """
        mock_hook.return_value.run.side_effect = Exception("Test exception")

        generator = trigger.run()
        actual = await generator.asend(None)
        assert actual == TriggerEvent({"status": "error", "message": "Test exception"})

    @pytest.mark.asyncio
    async def test_trigger_error_event_carries_the_http_status_and_retry_after(self, trigger):
        error = HttpErrorException("429:Too Many Requests", http_status_code=429, retry_after=120.0)

        with mock.patch.object(HttpTrigger, "_get_response", autospec=True, side_effect=error):
            actual = await trigger.run().asend(None)

        assert actual == TriggerEvent(
            {
                "status": "error",
                "message": "429:Too Many Requests",
                "http_status_code": 429,
                "retry_after": 120.0,
            }
        )

    @pytest.mark.asyncio
    async def test_convert_response(self, client_response):
        """
        Assert convert aiohttp.client_reqrep.ClientResponse to requests.Response.
        """
        response = await HttpTrigger._convert_response(client_response)
        assert response.content == await client_response.read()
        assert response.status_code == client_response.status
        assert response.headers == CaseInsensitiveDict(client_response.headers)
        assert response.url == str(client_response.url)
        assert response.history == [HttpTrigger._convert_response(h) for h in client_response.history]
        assert response.encoding == client_response.get_encoding()
        assert response.reason == client_response.reason
        assert dict(response.cookies) == dict(client_response.cookies)

    @pytest.mark.asyncio
    @mock.patch("aiohttp.client.ClientSession.post")
    async def test_trigger_on_post_with_data(self, mock_http_post, trigger):
        """
        Test that HttpTrigger fires the correct event in case of an error.
        """
        generator = trigger.run()
        await generator.asend(None)
        mock_http_post.assert_called_once()
        _, kwargs = mock_http_post.call_args
        assert kwargs["data"] == TEST_DATA
        assert kwargs["json"] is None
        assert kwargs["params"] is None


class TestHttpSensorTrigger:
    def test_serialization(self, sensor_trigger):
        """
        Asserts that the HttpSensorTrigger correctly serializes its arguments
        and classpath.
        """
        classpath, kwargs = sensor_trigger.serialize()
        assert classpath == "airflow.providers.http.triggers.http.HttpSensorTrigger"
        assert kwargs == {
            "http_conn_id": TEST_CONN_ID,
            "endpoint": TEST_ENDPOINT,
            "method": TEST_METHOD,
            "headers": TEST_HEADERS,
            "data": TEST_DATA,
            "extra_options": TEST_EXTRA_OPTIONS,
            "poke_interval": 5.0,
            "response_error_codes_allowlist": ("404",),
        }

    def test_serialization_with_allowlist(self):
        """A custom allowlist is kept across serialization."""
        classpath, kwargs = HttpSensorTrigger(
            http_conn_id=TEST_CONN_ID,
            endpoint=TEST_ENDPOINT,
            response_error_codes_allowlist=["404", "503"],
        ).serialize()

        assert classpath == "airflow.providers.http.triggers.http.HttpSensorTrigger"
        assert kwargs["response_error_codes_allowlist"] == ("404", "503")

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_run_retries_allowlisted_error(self, mock_hook, mock_sleep):
        """An allowlisted error keeps the trigger polling instead of failing."""
        success = Future()
        success.set_result(mock.MagicMock())
        mock_hook.return_value.run.side_effect = [
            HttpErrorException("503:Service Unavailable"),
            success,
        ]
        trigger = HttpSensorTrigger(
            http_conn_id=TEST_CONN_ID,
            endpoint=TEST_ENDPOINT,
            poke_interval=7.0,
            response_error_codes_allowlist=["404", "503"],
        )

        event = await trigger.run().asend(None)

        assert event == TriggerEvent(True)
        assert mock_hook.return_value.run.call_count == 2
        mock_sleep.assert_awaited_once_with(7.0)

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_run_raises_non_allowlisted_error(self, mock_hook, mock_sleep):
        """A non-allowlisted error fails the trigger instead of retrying it in a tight loop."""
        mock_hook.return_value.run.side_effect = HttpErrorException("403:Forbidden")
        trigger = HttpSensorTrigger(
            http_conn_id=TEST_CONN_ID,
            endpoint=TEST_ENDPOINT,
            response_error_codes_allowlist=["404", "503"],
        )

        with pytest.raises(HttpErrorException, match="403"):
            await trigger.run().asend(None)

        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_run_raises_404_when_allowlist_is_empty(self, mock_hook, mock_sleep):
        """An explicitly empty allowlist makes even a 404 fail."""
        mock_hook.return_value.run.side_effect = HttpErrorException("404:Not Found")
        trigger = HttpSensorTrigger(
            http_conn_id=TEST_CONN_ID,
            endpoint=TEST_ENDPOINT,
            response_error_codes_allowlist=[],
        )

        with pytest.raises(HttpErrorException, match="404"):
            await trigger.run().asend(None)

        mock_sleep.assert_not_awaited()


class TestHttpEventTrigger:
    @staticmethod
    def _mock_run_result(result_to_mock):
        f = Future()
        f.set_result(result_to_mock)
        return f

    def test_serialization(self, event_trigger):
        """
        Asserts that the HttpEventTrigger correctly serializes its arguments
        and classpath.
        """
        classpath, kwargs = event_trigger.serialize()
        assert classpath == "airflow.providers.http.triggers.http.HttpEventTrigger"
        assert kwargs == {
            "http_conn_id": TEST_CONN_ID,
            "auth_type": TEST_AUTH_TYPE,
            "method": TEST_METHOD,
            "endpoint": TEST_ENDPOINT,
            "headers": TEST_HEADERS,
            "data": TEST_DATA,
            "extra_options": TEST_EXTRA_OPTIONS,
            "response_check_path": TEST_RESPONSE_CHECK_PATH,
            "poll_interval": TEST_POLL_INTERVAL,
            "max_consecutive_failures": 10,
        }

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_on_success_yield_successfully(self, mock_hook, event_trigger, client_response):
        """
        Tests the HttpEventTrigger only fires once the job execution reaches a successful state.
        """
        mock_hook.return_value.run.return_value = self._mock_run_result(client_response)
        event_trigger._run_response_check = mock.AsyncMock(side_effect=[False, True])
        response = await HttpEventTrigger._convert_response(client_response)

        generator = event_trigger.run()
        actual = await generator.asend(None)
        assert actual == TriggerEvent(
            {
                "status": "success",
                "response": HttpResponseSerializer.serialize(response),
            }
        )
        assert mock_hook.return_value.run.call_count == 2
        assert event_trigger._run_response_check.call_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failing_call", ["request", "response_check"])
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_keeps_polling_after_an_exception(
        self, mock_hook, mock_sleep, failing_call, event_trigger, client_response, monkeypatch
    ):
        """
        Tests the HttpEventTrigger reports the failure and fires on a later poll.
        """
        error = HttpErrorException("503:Service Unavailable")
        if failing_call == "request":
            mock_hook.return_value.run.side_effect = [error, self._mock_run_result(client_response)]
            event_trigger._run_response_check = mock.AsyncMock(return_value=True)
        else:
            mock_hook.return_value.run.return_value = self._mock_run_result(client_response)
            event_trigger._run_response_check = mock.AsyncMock(side_effect=[error, True])
        mock_logger = mock.Mock()
        monkeypatch.setattr(type(event_trigger), "log", mock_logger)
        response = await HttpEventTrigger._convert_response(client_response)

        generator = event_trigger.run()
        actual = await generator.asend(None)

        assert actual == TriggerEvent(
            {
                "status": "success",
                "response": HttpResponseSerializer.serialize(response),
            }
        )
        assert mock_hook.return_value.run.call_count == 2
        mock_sleep.assert_awaited_once_with(TEST_POLL_INTERVAL)
        assert mock_logger.warning.call_count == 1

    @staticmethod
    def build_trigger_with_failure_cap(max_consecutive_failures: int) -> HttpEventTrigger:
        return HttpEventTrigger(
            endpoint=TEST_ENDPOINT,
            response_check_path=TEST_RESPONSE_CHECK_PATH,
            poll_interval=TEST_POLL_INTERVAL,
            max_consecutive_failures=max_consecutive_failures,
        )

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_gives_up_after_max_consecutive_failures(self, mock_hook, mock_sleep, monkeypatch):
        trigger = self.build_trigger_with_failure_cap(3)
        mock_hook.return_value.run.side_effect = HttpErrorException("503:Service Unavailable")
        mock_logger = mock.Mock()
        monkeypatch.setattr(type(trigger), "log", mock_logger)

        with pytest.raises(HttpErrorException):
            await trigger.run().asend(None)

        assert mock_hook.return_value.run.call_count == 3
        assert mock_sleep.await_args_list == [mock.call(TEST_POLL_INTERVAL)] * 2
        assert mock_logger.warning.call_count == 2

    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch(HTTP_PATH.format("HttpAsyncHook"))
    async def test_trigger_resets_failure_count_after_a_completed_poll(
        self, mock_hook, mock_sleep, client_response
    ):
        """
        Two failures, a poll whose ``response_check`` returns False, then two more failures:
        the count must go back to zero rather than merely drop, or the cap of 3 would trip.
        """
        trigger = self.build_trigger_with_failure_cap(3)
        error = HttpErrorException("503:Service Unavailable")
        mock_hook.return_value.run.side_effect = [
            error,
            error,
            self._mock_run_result(client_response),
            error,
            error,
            self._mock_run_result(client_response),
        ]
        trigger._run_response_check = mock.AsyncMock(side_effect=[False, True])

        event = await trigger.run().asend(None)

        assert event.payload["status"] == "success"
        assert mock_hook.return_value.run.call_count == 6
        assert mock_sleep.await_args_list == [mock.call(TEST_POLL_INTERVAL)] * 5

    def test_max_consecutive_failures_must_be_positive(self):
        with pytest.raises(ValueError, match="max_consecutive_failures"):
            self.build_trigger_with_failure_cap(0)

    @pytest.mark.asyncio
    async def test_convert_response(self, client_response):
        """
        Assert convert aiohttp.client_reqrep.ClientResponse to requests.Response.
        """
        response = await HttpEventTrigger._convert_response(client_response)
        assert response.content == await client_response.read()
        assert response.status_code == client_response.status
        assert response.headers == CaseInsensitiveDict(client_response.headers)
        assert response.url == str(client_response.url)
        assert response.history == [HttpEventTrigger._convert_response(h) for h in client_response.history]
        assert response.encoding == client_response.get_encoding()
        assert response.reason == client_response.reason
        assert dict(response.cookies) == dict(client_response.cookies)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch(HTTP_PATH.format("asyncio.sleep"), autospec=True)
    @mock.patch("aiohttp.client.ClientSession.post")
    async def test_trigger_on_post_with_data(
        self, mock_http_post, mock_sleep, event_trigger, client_response
    ):
        """
        Test that HttpEventTrigger posts the correct payload when a request is made.
        """
        mock_http_post.return_value = self._mock_run_result(client_response)
        event_trigger._run_response_check = mock.AsyncMock(return_value=True)

        generator = event_trigger.run()
        await generator.asend(None)

        mock_sleep.assert_not_awaited()
        mock_http_post.assert_called_once()
        _, kwargs = mock_http_post.call_args
        assert kwargs["data"] == TEST_DATA
        assert kwargs["json"] is None
        assert kwargs["params"] is None


async def _single_positional_arg(resp):
    return resp == "ok"


async def _default_second_arg_not_overwritten(resp, threshold=5):
    return resp == "ok" and threshold == 5


async def _keyword_only_arg_not_passed_positionally(resp, *, strict=True):
    return resp == "ok" and strict is True


async def _explicit_asset_state_store_kwarg(resp, asset_state_store=None):
    return resp == "ok" and asset_state_store == "sentinel_store"


async def _var_keyword_kwargs(resp, **kwargs):
    return resp == "ok" and kwargs.get("asset_state_store") == "sentinel_store"


async def _positional_only_asset_state_store(resp, asset_state_store="default_val", /):
    return resp == "ok" and asset_state_store == "default_val"


class TestHttpEventTriggerResponseCheckCallableShapes:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "check",
        [
            pytest.param(_single_positional_arg, id="single_positional_arg"),
            pytest.param(_default_second_arg_not_overwritten, id="default_second_arg_not_overwritten"),
            pytest.param(
                _keyword_only_arg_not_passed_positionally,
                id="keyword_only_arg_not_passed_positionally",
            ),
            pytest.param(_explicit_asset_state_store_kwarg, id="explicit_asset_state_store_kwarg"),
            pytest.param(_var_keyword_kwargs, id="var_keyword_kwargs"),
            pytest.param(_positional_only_asset_state_store, id="positional_only_asset_state_store"),
        ],
    )
    async def test_run_response_check_callable_shapes(self, event_trigger, check):
        event_trigger.asset_state_store = "sentinel_store"
        event_trigger._import_from_response_check_path = mock.AsyncMock(return_value=check)
        result = await event_trigger._run_response_check("ok")
        assert result is True

    @pytest.mark.asyncio
    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="asset_state_store arrived in Airflow 3.3.0")
    async def test_run_response_check_with_real_asset_state_store_autospec(self, event_trigger):
        """Verify compatibility with AssetStateStoreAccessors when available on Airflow >= 3.3."""
        from airflow.sdk.execution_time.context import AssetStateStoreAccessors

        mock_store = mock.create_autospec(AssetStateStoreAccessors, instance=True)
        event_trigger.asset_state_store = mock_store

        async def check(resp, asset_state_store=None):
            return resp == "ok" and asset_state_store is mock_store

        event_trigger._import_from_response_check_path = mock.AsyncMock(return_value=check)
        result = await event_trigger._run_response_check("ok")
        assert result is True

    @pytest.mark.asyncio
    async def test_run_response_check_without_asset_state_store_attribute(self, event_trigger):
        """Verify behavior on Airflow versions where asset_state_store is not set on BaseEventTrigger."""
        if hasattr(event_trigger, "asset_state_store"):
            del event_trigger.asset_state_store
        assert not hasattr(event_trigger, "asset_state_store")

        async def mock_check_with_store(response, asset_state_store=None):
            return response == "ok" and asset_state_store is None

        event_trigger._import_from_response_check_path = mock.AsyncMock(return_value=mock_check_with_store)
        result = await event_trigger._run_response_check("ok")
        assert result is True
