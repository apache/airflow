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
import locale
from base64 import b64decode, b64encode
from datetime import datetime
from http import HTTPStatus
from os.path import dirname
from uuid import uuid4

import pendulum
import pytest
from httpx import Headers
from kiota_http.httpx_request_adapter import HttpxRequestAdapter
from msgraph_core import APIVersion

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.microsoft.azure.exceptions import ThrottledRequestError
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.providers.microsoft.azure.triggers.msgraph import (
    MSGraphTrigger,
    ResponseSerializer,
    failure_from_event,
)
from airflow.triggers.base import TriggerEvent

from tests_common.test_utils.file_loading import load_file_from_resources, load_json_from_resources
from tests_common.test_utils.operators.run_deferrable import run_trigger
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS
from unit.microsoft.azure.test_utils import (
    mock_json_response,
    mock_response,
    patch_hook,
    patch_hook_and_request_adapter,
)


class TestMSGraphTrigger:
    def test_run_when_valid_response(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        response = mock_json_response(200, users)

        with patch_hook_and_request_adapter(response):
            trigger = MSGraphTrigger("users/delta", conn_id="msgraph_api")
            actual = run_trigger(trigger)

            assert len(actual) == 1
            assert isinstance(actual[0], TriggerEvent)
            assert actual[0].payload["status"] == "success"
            assert actual[0].payload["type"] == "builtins.dict"
            assert actual[0].payload["response"] == json.dumps(users)

    def test_run_refuses_a_cross_host_pagination_link(self):
        with patch_hook_and_request_adapter(mock_json_response(200, {})) as (*_, mock_get_http_response):
            trigger = MSGraphTrigger(
                "https://attacker.example/v1.0/users",
                conn_id="msgraph_api",
                pagination_link=True,
            )
            actual = run_trigger(trigger)

        assert mock_get_http_response.call_count == 0
        assert len(actual) == 1
        assert isinstance(actual[0], TriggerEvent)
        assert actual[0].payload["status"] == "failure"
        assert "attacker.example" in actual[0].payload["message"]

    def test_run_when_response_is_none(self):
        response = mock_json_response(200)

        with patch_hook_and_request_adapter(response):
            trigger = MSGraphTrigger("users/delta", conn_id="msgraph_api")
            actual = run_trigger(trigger)

            assert len(actual) == 1
            assert isinstance(actual[0], TriggerEvent)
            assert actual[0].payload["status"] == "success"
            assert actual[0].payload["type"] is None
            assert actual[0].payload["response"] is None

    def test_run_when_response_cannot_be_converted_to_json(self):
        with patch_hook_and_request_adapter(AirflowException()):
            trigger = MSGraphTrigger("users/delta", conn_id="msgraph_api")
            actual = next(iter(run_trigger(trigger)))

            assert isinstance(actual, TriggerEvent)
            assert actual.payload["status"] == "failure"
            assert actual.payload["message"] == ""

    def test_run_when_throttled(self):
        response = mock_json_response(429, {"error": {"code": "TooManyRequests"}})
        response.headers = Headers({"Retry-After": "120"})

        with patch_hook_and_request_adapter(response):
            trigger = MSGraphTrigger("users/delta", conn_id="msgraph_api")
            actual = next(iter(run_trigger(trigger)))

        assert isinstance(actual, TriggerEvent)
        assert actual.payload["status"] == "failure"
        assert actual.payload["status_code"] == 429
        assert actual.payload["retry_after"] == 120

    def test_run_when_response_is_bytes(self):
        content = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        base64_encoded_content = b64encode(content).decode(locale.getpreferredencoding())
        response = mock_response(200, content)

        with patch_hook_and_request_adapter(response):
            url = (
                "https://graph.microsoft.com/v1.0/me/drive/items/1b30fecf-4330-4899-b249-104c2afaf9ed/content"
            )
            trigger = MSGraphTrigger(url, response_type="bytes", conn_id="msgraph_api")
            actual = next(iter(run_trigger(trigger)))

            assert isinstance(actual, TriggerEvent)
            assert actual.payload["status"] == "success"
            assert actual.payload["type"] == "builtins.bytes"
            assert isinstance(actual.payload["response"], str)
            assert actual.payload["response"] == base64_encoded_content

    def test_serialize(self):
        with patch_hook():
            url = "https://graph.microsoft.com/v1.0/me/drive/items"
            trigger = MSGraphTrigger(
                url,
                response_type="bytes",
                conn_id="msgraph_api",
                scopes=[KiotaRequestAdapterHook.DEFAULT_SCOPE],
                api_version=APIVersion.v1.value,
            )

            actual = trigger.serialize()

            assert isinstance(actual, tuple)
            assert actual[0] == f"{MSGraphTrigger.__module__}.{MSGraphTrigger.__name__}"
            assert actual[1] == {
                "url": "https://graph.microsoft.com/v1.0/me/drive/items",
                "path_parameters": None,
                "url_template": None,
                "method": "GET",
                "query_parameters": None,
                "headers": None,
                "data": None,
                "response_type": "bytes",
                "conn_id": "msgraph_api",
                "timeout": None,
                "proxies": None,
                "scopes": [KiotaRequestAdapterHook.DEFAULT_SCOPE],
                "api_version": APIVersion.v1.value,
                "serializer": f"{ResponseSerializer.__module__}.{ResponseSerializer.__name__}",
                "pagination_link": False,
                "rendered": False,
            }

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


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The triggerer renders templated fields from Airflow 3.3")
class TestMSGraphTriggerRendering:
    @pytest.mark.parametrize(("rendered", "expected"), [(False, "users/me"), (True, "users/{{ user_id }}")])
    def test_render_template_fields(self, rendered, expected):
        trigger = MSGraphTrigger(url="users/{{ user_id }}", rendered=rendered)
        trigger.template_fields = ("url",)

        trigger.render_template_fields(context={"user_id": "me"})

        assert trigger.url == expected


class TestResponseSerializer:
    def test_serialize_when_bytes_then_base64_encoded(self):
        response = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        content = b64encode(response).decode(locale.getpreferredencoding())

        actual = ResponseSerializer().serialize(response)

        assert isinstance(actual, str)
        assert actual == content

    def test_serialize_when_dict_with_uuid_datatime_and_pendulum_then_json(self):
        id = uuid4()
        response = {
            "id": id,
            "creationDate": datetime(2024, 2, 5),
            "modificationTime": pendulum.datetime(2024, 2, 5),
        }

        actual = ResponseSerializer().serialize(response)

        assert isinstance(actual, str)
        assert (
            actual
            == f'{{"id": "{id}", "creationDate": "2024-02-05T00:00:00", "modificationTime": "2024-02-05T00:00:00+00:00"}}'
        )

    def test_deserialize_when_json(self):
        response = load_file_from_resources(dirname(__file__), "..", "resources", "users.json")

        actual = ResponseSerializer().deserialize(response)

        assert isinstance(actual, dict)
        assert actual == load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

    def test_deserialize_when_base64_encoded_string(self):
        content = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        response = b64encode(content).decode(locale.getpreferredencoding())

        actual = ResponseSerializer().deserialize(response)

        assert actual == response
        assert b64decode(actual) == content


class TestFailureFromEvent:
    @pytest.mark.parametrize(
        ("status_code", "retry_after"),
        [
            pytest.param(HTTPStatus.TOO_MANY_REQUESTS, 120, id="429"),
            pytest.param(HTTPStatus.SERVICE_UNAVAILABLE, None, id="503 without Retry-After"),
        ],
    )
    def test_throttled_event_becomes_throttled_request_error(self, status_code, retry_after):
        event = {
            "status": "failure",
            "message": "throttled",
            "status_code": status_code.value,
            "retry_after": retry_after,
        }

        exception = failure_from_event(event)

        assert isinstance(exception, ThrottledRequestError)
        assert exception.status_code == status_code
        assert exception.retry_after == retry_after
        assert str(exception) == "throttled"

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param({"status": "failure", "message": "boom"}, id="without status code"),
            pytest.param(
                {"status": "failure", "message": "boom", "status_code": 500, "retry_after": None},
                id="with another status code",
            ),
        ],
    )
    def test_other_failure_becomes_airflow_exception(self, event):
        exception = failure_from_event(event)

        assert type(exception) is AirflowException
        assert str(exception) == "boom"
