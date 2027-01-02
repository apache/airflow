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
import json
import locale
import logging
import warnings
from base64 import b64encode
from http import HTTPStatus
from io import BytesIO
from os.path import dirname
from typing import Any
from unittest import mock

import pytest
from httpx import ConnectError, Headers
from msgraph_core import APIVersion

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import TaskInstance
from airflow.models.trigger import Trigger
from airflow.providers.common.compat.sdk import DAG, AirflowException, Context, TaskDeferred, timezone
from airflow.providers.microsoft.azure.exceptions import (
    MSGraphPageNotInTaskStateStoreError,
    ThrottledRequestError,
)
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.providers.microsoft.azure.operators.msgraph import (
    _COMPLETED_KEY,
    _CURSOR_KEY,
    _PAGE_KEY_PREFIX,
    MSGraphAsyncOperator,
    execute_callable,
)
from airflow.providers.microsoft.azure.triggers.msgraph import MSGraphTrigger
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.file_loading import load_file_from_resources, load_json_from_resources
from tests_common.test_utils.mock_context import mock_context
from tests_common.test_utils.operators.run_deferrable import execute_operator, run_trigger
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS, AIRFLOW_V_3_4_PLUS
from unit.microsoft.azure.test_utils import (
    mock_json_response,
    mock_response,
    patch_hook_and_request_adapter,
)


class TaskStateStore:
    """In-memory stand-in for ``context["task_state_store"]``."""

    def __init__(self, **values):
        self.values = dict(values)
        self.reads: list[str] = []

    def get(self, key, default=None):
        self.reads.append(key)
        return self.values.get(key, default)

    def set(self, key, value, *, retention=None):
        if value is None:
            raise ValueError("Cannot set value as None")
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)

    async def aget(self, key, default=None):
        return self.get(key, default)

    async def aset(self, key, value, *, retention=None):
        self.set(key, json.loads(json.dumps(value)), retention=retention)

    async def adelete(self, key):
        self.delete(key)


def users_event(name: str) -> dict[str, Any]:
    users = load_json_from_resources(dirname(__file__), "..", "resources", name)
    return {"status": "success", "type": "builtins.dict", "response": json.dumps(users)}


def users_operator(**kwargs) -> MSGraphAsyncOperator:
    return MSGraphAsyncOperator(
        task_id="users_delta",
        conn_id="msgraph_api",
        url="users/delta()",
        result_processor=lambda result, **context: result.get("value"),
        **kwargs,
    )


def kept_cursor(pages: int = 1) -> dict[str, Any]:
    """A cursor as this version of the provider keeps it, pointing at the next page."""
    return {"version": 1, "url": "users/delta()?$skiptoken=abc", "query_parameters": None, "pages": pages}


class TestMSGraphAsyncOperator:
    def test_execute_with_old_result_processor_signature(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
                result_processor=lambda context, result: result.get("value"),
            )

            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match="result_processor signature has changed, result parameter should be defined before context!",
            ):
                results, events = execute_operator(operator)

            assert len(results) == 30
            assert results == users.get("value") + next_users.get("value")
            assert len(events) == 2
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.dict"
            assert events[0].payload["response"] == json.dumps(users)
            assert isinstance(events[1], TriggerEvent)
            assert events[1].payload["status"] == "success"
            assert events[1].payload["type"] == "builtins.dict"
            assert events[1].payload["response"] == json.dumps(next_users)

    def test_execute_with_new_result_processor_signature(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
                result_processor=lambda result, **context: result.get("value"),
            )

            results, events = execute_operator(operator)

            assert len(results) == 30
            assert results == users.get("value") + next_users.get("value")
            assert len(events) == 2
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.dict"
            assert events[0].payload["response"] == json.dumps(users)
            assert isinstance(events[1], TriggerEvent)
            assert events[1].payload["status"] == "success"
            assert events[1].payload["type"] == "builtins.dict"
            assert events[1].payload["response"] == json.dumps(next_users)

    def test_execute_with_old_paginate_function_signature(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
                result_processor=lambda result, **context: result.get("value"),
                pagination_function=lambda operator, response, context: MSGraphAsyncOperator.paginate(
                    operator, response, **context
                ),
            )

            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match="pagination_function signature has changed, context parameter should be a kwargs argument!",
            ):
                results, events = execute_operator(operator)

            assert len(results) == 30
            assert results == users.get("value") + next_users.get("value")
            assert len(events) == 2
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.dict"
            assert events[0].payload["response"] == json.dumps(users)
            assert isinstance(events[1], TriggerEvent)
            assert events[1].payload["status"] == "success"
            assert events[1].payload["type"] == "builtins.dict"
            assert events[1].payload["response"] == json.dumps(next_users)

    def test_execute_when_do_xcom_push_is_false(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        users.pop("@odata.nextLink")
        response = mock_json_response(200, users)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users/delta",
                do_xcom_push=False,
            )

            results, events = execute_operator(operator)

            assert isinstance(results, dict)
            assert len(events) == 1
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.dict"
            assert events[0].payload["response"] == json.dumps(users)

    def test_execute_when_an_exception_occurs(self):
        with patch_hook_and_request_adapter(AirflowException()):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users/delta",
                do_xcom_push=False,
            )

            with pytest.raises(AirflowException):
                execute_operator(operator)

    def test_execute_when_throttled(self):
        response = mock_json_response(503, {"error": {"code": "ServiceUnavailable"}})
        response.headers = Headers({"Retry-After": "120"})

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users/delta",
                do_xcom_push=False,
            )

            with pytest.raises(ThrottledRequestError) as exc_info:
                execute_operator(operator)

        assert exc_info.value.status_code == HTTPStatus.SERVICE_UNAVAILABLE
        assert exc_info.value.retry_after == 120

    def test_execute_when_an_exception_occurs_on_custom_event_handler_with_old_signature(self):
        with patch_hook_and_request_adapter(AirflowException("An error occurred")):

            def custom_event_handler(context: Context, event: dict[Any, Any] | None = None):
                if event:
                    if event.get("status") == "failure":
                        return None

                    return event.get("response")

            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                url="users/delta",
                event_handler=custom_event_handler,
            )

            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match="event_handler signature has changed, event parameter should be defined before context!",
            ):
                results, events = execute_operator(operator)

            assert not results
            assert len(events) == 1
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "failure"
            assert events[0].payload["message"] == "An error occurred"

    def test_execute_when_an_exception_occurs_on_custom_event_handler_with_new_signature(self):
        with patch_hook_and_request_adapter(AirflowException("An error occurred")):

            def custom_event_handler(event: dict[Any, Any] | None = None, **context):
                if event:
                    if event.get("status") == "failure":
                        return None

                    return event.get("response")

            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                url="users/delta",
                event_handler=custom_event_handler,
            )

            results, events = execute_operator(operator)

            assert not results
            assert len(events) == 1
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "failure"
            assert events[0].payload["message"] == "An error occurred"

    def test_execute_when_response_is_bytes(self):
        content = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        base64_encoded_content = b64encode(content).decode(locale.getpreferredencoding())
        drive_id = "82f9d24d-6891-4790-8b6d-f1b2a1d0ca22"
        response = mock_response(200, content)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="drive_item_content",
                conn_id="msgraph_api",
                deferrable=True,
                response_type="bytes",
                url="/drives/{drive_id}/root/content",
                path_parameters={"drive_id": drive_id},
            )

            results, events = execute_operator(operator)

            assert operator.path_parameters == {"drive_id": drive_id}
            assert results == base64_encoded_content
            assert len(events) == 1
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.bytes"
            assert events[0].payload["response"] == base64_encoded_content

    def test_execute_with_lambda_parameter_when_response_is_bytes(self):
        content = load_file_from_resources(
            dirname(__file__), "..", "resources", "dummy.pdf", mode="rb", encoding=None
        )
        base64_encoded_content = b64encode(content).decode(locale.getpreferredencoding())
        drive_id = "82f9d24d-6891-4790-8b6d-f1b2a1d0ca22"
        response = mock_response(200, content)

        with patch_hook_and_request_adapter(response):
            operator = MSGraphAsyncOperator(
                task_id="drive_item_content",
                conn_id="msgraph_api",
                deferrable=True,
                response_type="bytes",
                url="/drives/{drive_id}/root/content",
                path_parameters=lambda context, jinja_env: {"drive_id": drive_id},
            )

            results, events = execute_operator(operator)

            assert operator.path_parameters == {"drive_id": drive_id}
            assert results == base64_encoded_content
            assert len(events) == 1
            assert isinstance(events[0], TriggerEvent)
            assert events[0].payload["status"] == "success"
            assert events[0].payload["type"] == "builtins.bytes"
            assert events[0].payload["response"] == base64_encoded_content

    def test_template_fields(self):
        operator = MSGraphAsyncOperator(
            task_id="drive_item_content",
            conn_id="msgraph_api",
            url="users/delta",
        )

        for template_field in MSGraphAsyncOperator.template_fields:
            getattr(operator, template_field)

    def test_paginate_without_query_parameters(self):
        operator = MSGraphAsyncOperator(
            task_id="user_license_details",
            conn_id="msgraph_api",
            url="users",
        )
        context = mock_context(task=operator)
        response = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_link, query_parameters = MSGraphAsyncOperator.paginate(operator, response, **context)

        assert next_link == response["@odata.nextLink"]
        assert query_parameters is None

    def test_paginate_with_context_query_parameters(self):
        operator = MSGraphAsyncOperator(
            task_id="user_license_details",
            conn_id="msgraph_api",
            url="users",
            query_parameters={"$top": 12},
        )
        context = mock_context(task=operator)
        response = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        response["@odata.count"] = 100
        url, query_parameters = MSGraphAsyncOperator.paginate(operator, response, **context)

        assert url == "users"
        assert query_parameters == {"$skip": 12, "$top": 12}

    def test_trigger_next_link_forwards_the_request_configuration(self):
        headers = {"ConsistencyLevel": "eventual"}
        data = {"requestBody": "value"}
        scopes = ["https://graph.microsoft.com/.default"]
        operator = MSGraphAsyncOperator(
            task_id="user_license_details",
            conn_id="msgraph_api",
            url="users",
            headers=headers,
            data=data,
            scopes=scopes,
        )
        context = mock_context(task=operator)
        response = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

        with mock.patch.object(operator, "defer", autospec=True) as mock_defer:
            operator.trigger_next_link(response, method_name="execute_complete", context=context)

        trigger = mock_defer.call_args.kwargs["trigger"]
        assert trigger.headers == headers
        assert trigger.data == data
        assert trigger.scopes == scopes

    def test_trigger_next_link_forwards_the_path_parameters(self):
        path_parameters = {"user_id": "48d31887-5fad-4d73-a9f5-3c356e68a038", "mailFolder_id": "inbox"}
        operator = MSGraphAsyncOperator(
            task_id="messages",
            conn_id="msgraph_api",
            url="users/{user_id}/mailFolders/{mailFolder_id}/messages",
            path_parameters=path_parameters,
            query_parameters={"$top": 12, "$count": True},
        )
        context = mock_context(task=operator)
        messages = load_json_from_resources(dirname(__file__), "..", "resources", "messages.json")

        with mock.patch.object(operator, "defer", autospec=True) as mock_defer:
            operator.trigger_next_link(messages, method_name="execute_complete", context=context)

        trigger = mock_defer.call_args.kwargs["trigger"]
        assert trigger.url == "users/{user_id}/mailFolders/{mailFolder_id}/messages"
        assert trigger.path_parameters == path_parameters

    def test_execute_complete_advances_the_skip_offset_it_was_resumed_with(self):
        # The operator is rebuilt from the serialized Dag on every page, so its own query parameters
        # describe the first request; only the resume kwargs know where the completed page came from.
        operator = MSGraphAsyncOperator(
            task_id="messages",
            conn_id="msgraph_api",
            url="users/messages",
            query_parameters={"$top": 12, "$count": True},
        )
        context = mock_context(task=operator)
        second_messages = load_json_from_resources(
            dirname(__file__), "..", "resources", "second_messages.json"
        )
        event = {"status": "success", "type": "builtins.dict", "response": json.dumps(second_messages)}

        with mock.patch.object(operator, "defer", autospec=True) as mock_defer:
            operator.execute_complete(
                context=context,
                event=event,
                query_parameters={"$top": 12, "$count": True, "$skip": 12},
            )

        assert mock_defer.call_args.kwargs["trigger"].query_parameters == {
            "$top": 12,
            "$count": True,
            "$skip": 24,
        }
        assert mock_defer.call_args.kwargs["kwargs"] == {
            "query_parameters": {"$top": 12, "$count": True, "$skip": 24}
        }

    def test_skip_pagination_expands_the_url_template_on_every_page(self):
        messages = load_json_from_resources(dirname(__file__), "..", "resources", "messages.json")
        second_messages = load_json_from_resources(
            dirname(__file__), "..", "resources", "second_messages.json"
        )
        third_messages = load_json_from_resources(dirname(__file__), "..", "resources", "third_messages.json")
        response = mock_json_response(200, messages, second_messages, third_messages)

        with patch_hook_and_request_adapter(response) as (*_, mock_get_http_response):
            operator = MSGraphAsyncOperator(
                task_id="messages",
                conn_id="msgraph_api",
                deferrable=True,
                url="users/{user_id}/mailFolders/{mailFolder_id}/messages",
                path_parameters={"user_id": "48d31887-5fad-4d73-a9f5-3c356e68a038", "mailFolder_id": "inbox"},
                query_parameters={"$top": 12, "$count": True},
                result_processor=lambda result, **context: result.get("value"),
            )

            execute_operator(operator)

        urls = [call.args[1].url for call in mock_get_http_response.call_args_list]

        assert urls == [
            "users/48d31887-5fad-4d73-a9f5-3c356e68a038/mailFolders/inbox/messages?%24top=12&%24count=true",
            "users/48d31887-5fad-4d73-a9f5-3c356e68a038/mailFolders/inbox/messages?%24top=12&%24count=true&%24skip=12",
            "users/48d31887-5fad-4d73-a9f5-3c356e68a038/mailFolders/inbox/messages?%24top=12&%24count=true&%24skip=24",
        ]

    def test_pagination_issues_every_page_with_the_configured_request(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)
        headers = {"ConsistencyLevel": "eventual"}
        data = {"requestBody": "value"}

        with patch_hook_and_request_adapter(response) as (*_, mock_get_http_response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
                method="POST",
                headers=headers,
                data=data,
                result_processor=lambda result, **context: result.get("value"),
            )

            execute_operator(operator)

        requests = [call.args[1] for call in mock_get_http_response.call_args_list]

        assert len(requests) == 2
        for request in requests:
            assert request.headers.try_get("ConsistencyLevel") == {"eventual"}
            assert request.content == json.dumps(data).encode("utf-8")

    def test_pagination_refuses_cross_host_next_link(self):
        first_page = {
            "@odata.nextLink": "https://attacker.example/v1.0/users?$skiptoken=steal",
            "value": [{"id": "1"}],
        }
        second_page = {"value": [{"id": "2"}]}
        response = mock_json_response(200, first_page, second_page)

        with patch_hook_and_request_adapter(response) as (*_, mock_get_http_response):
            operator = MSGraphAsyncOperator(
                task_id="users_delta",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
            )

            with pytest.raises(AirflowException, match="attacker.example"):
                execute_operator(operator)

        # assert_allowed_host rejects the link before the request goes out, so the second page is never
        # fetched and the bearer token does not reach attacker.example.
        assert mock_get_http_response.call_count == 1

    def test_relative_pagination_link_is_not_treated_as_cross_host(self):
        pages = [{"next": "users?$skip=1", "value": [{"id": "1"}]}, {"value": [{"id": "2"}]}]
        response = mock_json_response(200, *pages)

        with patch_hook_and_request_adapter(response) as (*_, mock_get_http_response):
            operator = MSGraphAsyncOperator(
                task_id="users",
                conn_id="msgraph_api",
                deferrable=True,
                url="users",
                pagination_function=lambda operator, response, **context: (response.get("next"), None),
            )

            results, _ = execute_operator(operator)

        # A pagination function may return a relative url, whose netloc is empty and never matches the
        # configured endpoint. The startswith("http") check in assert_allowed_host lets it pass.
        assert mock_get_http_response.call_count == 2
        assert results == pages

    def test_execute_callable(self):
        with pytest.warns(
            AirflowProviderDeprecationWarning,
            match="result_processor signature has changed, result parameter should be defined before context!",
        ):
            assert (
                execute_callable(
                    lambda context, response: response,
                    "response",
                    Context({"execution_date": timezone.utcnow()}),
                    "result_processor signature has changed, result parameter should be defined before context!",
                )
                == "response"
            )

        with warnings.catch_warnings(record=True) as recorded_warnings:
            warnings.simplefilter("error")  # Treat warnings as errors
            assert (
                execute_callable(
                    lambda response, **context: response,
                    "response",
                    Context({"execution_date": timezone.utcnow()}),
                    "result_processor signature has changed, result parameter should be defined before context!",
                )
                == "response"
            )
            assert len(recorded_warnings) == 0


@mock.patch("airflow.providers.microsoft.azure.operators.msgraph.AIRFLOW_V_3_3_PLUS", False)
def test_durable_below_airflow_3_3_warns_and_is_disabled():
    with pytest.warns(UserWarning, match="`durable` has no effect on Airflow versions below 3.3"):
        operator = users_operator(durable=True)

    assert operator.durable is False


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The task state store arrived in Airflow 3.3")
class TestDurableMSGraphAsyncOperator:
    def test_keeps_the_page_and_the_link_to_the_next_one(self):
        operator = users_operator(durable=True)
        task_state_store = TaskStateStore()
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        with pytest.raises(TaskDeferred) as exc:
            operator.execute_complete(context=context, event=users_event("users.json"))

        users = json.loads(users_event("users.json")["response"])
        assert task_state_store.values == {
            f"{_PAGE_KEY_PREFIX}0": {"result": users["value"]},
            _CURSOR_KEY: {
                "version": 1,
                "url": users["@odata.nextLink"],
                "query_parameters": None,
                "pages": 1,
            },
        }
        assert exc.value.trigger.url == users["@odata.nextLink"]
        context["ti"].xcom_push.assert_not_called()

    def test_keeps_a_page_whose_result_is_none(self):
        operator = users_operator(durable=True)
        task_state_store = TaskStateStore()
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}
        page_without_value = {
            "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/delta()?$skiptoken=abc"
        }
        event = {"status": "success", "type": "builtins.dict", "response": json.dumps(page_without_value)}

        with pytest.raises(TaskDeferred):
            operator.execute_complete(context=context, event=event)

        assert task_state_store.values[f"{_PAGE_KEY_PREFIX}0"] == {"result": None}

    def test_intermediate_page_reads_only_the_cursor(self):
        operator = users_operator(durable=True)
        task_state_store = TaskStateStore(
            **{f"{_PAGE_KEY_PREFIX}{page}": {"result": [{"id": str(page)}]} for page in range(3)},
            **{_CURSOR_KEY: kept_cursor(pages=3)},
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        with pytest.raises(TaskDeferred):
            operator.execute_complete(context=context, event=users_event("users.json"))

        assert task_state_store.reads == [_CURSOR_KEY]
        assert task_state_store.values[_CURSOR_KEY]["pages"] == 4

    def test_execute_resumes_at_the_kept_link(self):
        operator = users_operator(durable=True, deferrable=True, query_parameters={"$top": 12})
        cursor = {
            "version": 1,
            "url": "users/delta()?$skiptoken=abc",
            "query_parameters": {"$top": 12, "$skip": 12},
            "pages": 1,
        }
        context = {
            "ti": mock.MagicMock(spec=TaskInstance),
            "task_state_store": TaskStateStore(**{_CURSOR_KEY: cursor}),
        }

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(context)

        assert exc.value.trigger.url == cursor["url"]
        assert exc.value.trigger.query_parameters == cursor["query_parameters"]
        assert exc.value.trigger.pagination_link is True
        assert exc.value.kwargs == {"query_parameters": cursor["query_parameters"]}
        assert exc.value.method_name == "execute_complete"

    def test_last_page_returns_the_kept_pages_and_itself(self):
        operator = users_operator(durable=True)
        first_page = json.loads(users_event("users.json")["response"])["value"]
        last_page = json.loads(users_event("next_users.json")["response"])["value"]
        task_state_store = TaskStateStore(
            **{
                f"{_PAGE_KEY_PREFIX}0": {"result": first_page},
                _CURSOR_KEY: kept_cursor(),
                "written_by_the_dag": "kept",
            }
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        results = operator.execute_complete(context=context, event=users_event("next_users.json"))

        assert results == first_page + last_page
        assert task_state_store.values == {"written_by_the_dag": "kept"}

    def test_page_no_longer_in_the_store_fails_and_removes_the_pages(self):
        operator = users_operator(durable=True)
        task_state_store = TaskStateStore(
            **{
                f"{_PAGE_KEY_PREFIX}0": {"result": [{"id": "0"}]},
                _CURSOR_KEY: kept_cursor(pages=2),
                "written_by_the_dag": "kept",
            }
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        with pytest.raises(MSGraphPageNotInTaskStateStoreError, match="Page 2 is no longer"):
            operator.execute_complete(context=context, event=users_event("next_users.json"))

        assert task_state_store.values == {"written_by_the_dag": "kept"}

    @pytest.mark.parametrize(
        "page",
        [[{"id": "0"}], {"result": "value", "metadata": "keep"}],
        ids=["list", "dict_with_a_result_key"],
    )
    @pytest.mark.parametrize("event", ["users.json", "next_users.json"], ids=["next_page", "last_page"])
    def test_pages_kept_by_an_earlier_version_fail_and_are_removed(self, page, event):
        """15.3.0rc1 kept the pages unwrapped, under a cursor without a version."""
        operator = users_operator(durable=True)
        task_state_store = TaskStateStore(
            **{
                f"{_PAGE_KEY_PREFIX}0": page,
                _CURSOR_KEY: {"url": "users/delta()?$skiptoken=abc", "query_parameters": None, "pages": 1},
                "written_by_the_dag": "kept",
            }
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        with pytest.raises(MSGraphPageNotInTaskStateStoreError, match="earlier version of the provider"):
            operator.execute_complete(context=context, event=users_event(event))

        assert task_state_store.values == {"written_by_the_dag": "kept"}
        context["ti"].xcom_push.assert_not_called()

    def test_execute_removes_the_pages_kept_by_an_earlier_version_and_starts_again(self):
        operator = users_operator(durable=True, deferrable=True)
        task_state_store = TaskStateStore(
            **{
                f"{_PAGE_KEY_PREFIX}0": {"result": "value", "metadata": "keep"},
                _CURSOR_KEY: {"url": "users/delta()?$skiptoken=abc", "query_parameters": None, "pages": 1},
                "written_by_the_dag": "kept",
            }
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(context)

        assert exc.value.trigger.url == operator.url
        assert exc.value.trigger.pagination_link is False
        assert task_state_store.values == {"written_by_the_dag": "kept"}

    def test_keeps_the_result_of_a_request_that_is_not_a_get(self):
        operator = users_operator(durable=True, method="POST", data={"requestBody": "value"})
        task_state_store = TaskStateStore()
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        results = operator.execute_complete(context=context, event=users_event("next_users.json"))

        assert task_state_store.values == {_COMPLETED_KEY: {"result": results}}

    def test_keeps_only_the_result_of_a_paginated_request_that_is_not_a_get(self):
        operator = users_operator(durable=True, method="POST", data={"requestBody": "value"})
        task_state_store = TaskStateStore(
            **{
                f"{_PAGE_KEY_PREFIX}0": {"result": [{"id": "0"}]},
                _CURSOR_KEY: kept_cursor(),
            }
        )
        context = {"ti": mock.MagicMock(spec=TaskInstance), "task_state_store": task_state_store}

        results = operator.execute_complete(context=context, event=users_event("next_users.json"))

        assert results[0] == {"id": "0"}
        assert task_state_store.values == {_COMPLETED_KEY: {"result": results}}

    def test_execute_returns_the_kept_result_without_sending_the_request_again(self):
        operator = users_operator(durable=True, deferrable=True, method="POST", data={"requestBody": "value"})
        context = {
            "ti": mock.MagicMock(spec=TaskInstance),
            "task_state_store": TaskStateStore(**{_COMPLETED_KEY: {"result": [{"id": "1"}]}}),
        }

        with mock.patch.object(operator, "defer", autospec=True) as mock_defer:
            assert operator.execute(context) == [{"id": "1"}]

        mock_defer.assert_not_called()

    def test_not_durable_leaves_the_task_state_store_alone(self):
        operator = users_operator()
        task_state_store = TaskStateStore()
        context = mock_context(task=operator)
        context["task_state_store"] = task_state_store

        with pytest.raises(TaskDeferred):
            operator.execute_complete(context=context, event=users_event("users.json"))

        assert task_state_store.values == {}

    @mock.patch.object(MSGraphAsyncOperator, "log", spec=logging.Logger)
    def test_durable_without_task_state_store_keeps_pages_in_xcom(self, mock_log):
        operator = users_operator(durable=True)
        context = mock_context(task=operator)

        with pytest.raises(TaskDeferred):
            operator.execute_complete(context=context, event=users_event("users.json"))

        assert context["ti"].xcom_pull(task_ids=operator.task_id, dag_id=operator.dag_id, key="return_value")
        mock_log.warning.assert_not_called()

    @mock.patch.object(MSGraphAsyncOperator, "log", spec=logging.Logger)
    def test_durable_without_task_state_store_warns_in_execute(self, mock_log):
        operator = users_operator(durable=True, deferrable=True)
        context = mock_context(task=operator)

        with pytest.raises(TaskDeferred):
            operator.execute(context)

        mock_log.warning.assert_called_once_with(
            "task_state_store not available in context, crash recovery is disabled for this run"
        )


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="A task starts from the triggerer from Airflow 3.4")
class TestMSGraphAsyncOperatorStartFromTrigger:
    def test_start_from_trigger_builds_the_trigger_arguments(self):
        operator = MSGraphAsyncOperator(
            task_id="user_messages",
            conn_id="{{ params.conn_id }}",
            url="users/{user_id}/messages",
            response_type="bytes",
            path_parameters={"user_id": "{{ params.user_id }}"},
            url_template="{+baseurl}/users/{user_id}/messages{?%24top}",
            method="POST",
            query_parameters={"$top": 12},
            headers={"ConsistencyLevel": "eventual"},
            data={"subject": "{{ ds }}"},
            timeout=30,
            proxies={"https": "http://proxy:3128"},
            scopes=["https://graph.microsoft.com/.default"],
            api_version=APIVersion.beta,
            start_from_trigger=True,
        )

        assert operator.start_from_trigger is True
        assert operator.start_trigger_args.trigger_cls == (
            "airflow.providers.microsoft.azure.triggers.msgraph.MSGraphTrigger"
        )
        assert operator.start_trigger_args.next_method == "execute_complete"
        assert operator.start_trigger_args.next_kwargs is None
        assert operator.start_trigger_args.timeout is None
        assert operator.start_trigger_args.trigger_kwargs == {
            "url": "users/{user_id}/messages",
            "response_type": "bytes",
            "path_parameters": {"user_id": "{{ params.user_id }}"},
            "url_template": "{+baseurl}/users/{user_id}/messages{?%24top}",
            "method": "POST",
            "query_parameters": {"$top": 12},
            "headers": {"ConsistencyLevel": "eventual"},
            "data": {"subject": "{{ ds }}"},
            "conn_id": "{{ params.conn_id }}",
            "timeout": 30,
            "proxies": {"https": "http://proxy:3128"},
            "scopes": ["https://graph.microsoft.com/.default"],
            "api_version": "beta",
            "serializer": "airflow.providers.microsoft.azure.triggers.msgraph.ResponseSerializer",
            "pagination_link": False,
            "rendered": False,
        }
        # The enum itself would not survive the serialized Dag, its value does.
        assert type(operator.start_trigger_args.trigger_kwargs["api_version"]) is str

    def test_start_from_trigger_defers_the_same_trigger_as_execute(self):
        operator = MSGraphAsyncOperator(
            task_id="user_messages",
            conn_id="msgraph_api",
            url="users/{user_id}/messages",
            path_parameters={"user_id": "{{ params.user_id }}"},
            query_parameters={"$top": 12},
            api_version=APIVersion.beta,
            start_from_trigger=True,
        )

        with pytest.raises(TaskDeferred) as deferred:
            operator.execute(context=Context())

        trigger = MSGraphTrigger(**operator.start_trigger_args.trigger_kwargs)

        trigger_cls, trigger_kwargs = deferred.value.trigger.serialize()
        # The worker defers its trigger with rendered values, the triggerer renders the start trigger itself.
        assert trigger_kwargs["rendered"] is True
        assert trigger.serialize() == (trigger_cls, {**trigger_kwargs, "rendered": False})
        assert operator.start_trigger_args.next_method == deferred.value.method_name

    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param(lambda upstream: {"url": upstream.output}, id="xcom-arg"),
            pytest.param(
                lambda upstream: {"path_parameters": {"user_id": upstream.output}}, id="nested-xcom-arg"
            ),
            pytest.param(
                lambda upstream: {"query_parameters": {"$select": [upstream.output]}},
                id="xcom-arg-in-list",
            ),
            pytest.param(
                lambda upstream: {"path_parameters": lambda context, jinja_env: {"user_id": "me"}},
                id="callable",
            ),
            pytest.param(lambda upstream: {"data": BytesIO(b"content")}, id="file-like-object"),
        ],
    )
    def test_start_from_trigger_falls_back_to_the_worker(self, arguments):
        with DAG(dag_id="msgraph_start_from_trigger", schedule=None):
            upstream = MSGraphAsyncOperator(task_id="upstream", conn_id="msgraph_api", url="users")
            operator = MSGraphAsyncOperator(
                **{
                    "task_id": "user_messages",
                    "conn_id": "msgraph_api",
                    "url": "users/{user_id}/messages",
                    "start_from_trigger": True,
                    **arguments(upstream),
                }
            )

        assert operator.start_from_trigger is False
        assert operator.start_trigger_args is None

    @mock.patch("airflow.providers.microsoft.azure.operators.msgraph.AIRFLOW_V_3_4_PLUS", False)
    def test_start_from_trigger_needs_airflow_3_4(self):
        # Before 3.4 the XComs of an earlier try are not cleared for a task the scheduler deferred.
        operator = MSGraphAsyncOperator(
            task_id="users", conn_id="msgraph_api", url="users", start_from_trigger=True
        )

        assert operator.start_from_trigger is False
        assert operator.start_trigger_args is None

    def test_durable_task_starts_on_a_worker(self):
        operator = MSGraphAsyncOperator(
            task_id="users", conn_id="msgraph_api", url="users", durable=True, start_from_trigger=True
        )

        assert operator.start_from_trigger is False
        assert operator.start_trigger_args is None

    def test_triggers_deferred_by_the_worker_are_not_rendered_again(self):
        operator = MSGraphAsyncOperator(
            task_id="users", conn_id="msgraph_api", url="users", start_from_trigger=True
        )

        with pytest.raises(TaskDeferred) as first_page:
            operator.execute(context=Context())
        with pytest.raises(TaskDeferred) as next_page:
            operator.defer_to_next_link(
                url="https://graph.microsoft.com/v1.0/users?$skiptoken={{ x }}",
                query_parameters=None,
                method_name=operator.execute_complete.__name__,
            )

        assert first_page.value.trigger.rendered is True
        assert next_page.value.trigger.rendered is True

    def test_start_trigger_args_are_not_shared_between_tasks(self):
        users = MSGraphAsyncOperator(
            task_id="users", conn_id="msgraph_api", url="users", start_from_trigger=True
        )
        groups = MSGraphAsyncOperator(
            task_id="groups", conn_id="msgraph_api", url="groups", start_from_trigger=True
        )
        sites = MSGraphAsyncOperator(task_id="sites", conn_id="msgraph_api", url="sites")

        assert users.start_trigger_args is not groups.start_trigger_args
        assert users.start_trigger_args.trigger_kwargs["url"] == "users"
        assert groups.start_trigger_args.trigger_kwargs["url"] == "groups"
        assert sites.start_from_trigger is False
        assert sites.start_trigger_args is None
        assert MSGraphAsyncOperator.start_from_trigger is False
        assert MSGraphAsyncOperator.start_trigger_args is None

    def test_mapped_task_has_no_start_trigger_args(self):
        with DAG(dag_id="msgraph_start_from_trigger", schedule=None):
            mapped = MSGraphAsyncOperator.partial(
                task_id="users", conn_id="msgraph_api", start_from_trigger=True
            ).expand(url=["users", "groups"])

        # The scheduler cannot expand the arguments of a mapped task, and without them it leaves
        # the task to a worker.
        assert mapped.start_trigger_args is None

    @pytest.mark.db_test
    @pytest.mark.need_serialized_dag
    def test_scheduler_defers_the_task_to_the_triggerer(self, dag_maker, session):
        with dag_maker(session=session):
            users = MSGraphAsyncOperator(
                task_id="users",
                conn_id="msgraph_api",
                url="users/{{ params.user_id }}",
                query_parameters={"$top": 12},
                start_from_trigger=True,
            )
            MSGraphAsyncOperator(
                task_id="messages", conn_id="msgraph_api", url=users.output, start_from_trigger=True
            )

        dag_run = dag_maker.create_dagrun()
        task_instances = {}
        for task_id in ("users", "messages"):
            task_instances[task_id] = dag_run.get_task_instance(task_id, session=session)
            task_instances[task_id].task = dag_run.dag.get_task(task_id)

        dag_run.schedule_tis(task_instances.values(), session=session)

        assert task_instances["users"].state == TaskInstanceState.DEFERRED
        assert task_instances["users"].next_method == "execute_complete"
        assert task_instances["users"].trigger_timeout is None
        trigger = session.get(Trigger, task_instances["users"].trigger_id)
        assert trigger.classpath == "airflow.providers.microsoft.azure.triggers.msgraph.MSGraphTrigger"
        assert trigger.kwargs == users.start_trigger_args.trigger_kwargs
        # The task which takes its url from an XCom still starts on a worker.
        session.refresh(task_instances["messages"])
        assert task_instances["messages"].state == TaskInstanceState.SCHEDULED
        assert task_instances["messages"].trigger_id is None

    @pytest.mark.db_test
    def test_triggerer_renders_the_templated_fields(self, create_task_instance):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        users.pop("@odata.nextLink")
        operator = MSGraphAsyncOperator(
            task_id="user_messages",
            conn_id="{{ conn_id }}",
            url="users/{user_id}/messages",
            path_parameters={"user_id": "{{ user_id }}"},
            query_parameters={"$top": "{{ top }}"},
            headers={"ConsistencyLevel": "{{ consistency }}"},
            start_from_trigger=True,
        )
        task_instance = create_task_instance(
            task=operator, start_from_trigger=True, start_trigger_args=operator.start_trigger_args
        )
        trigger = MSGraphTrigger(**operator.start_trigger_args.trigger_kwargs)

        trigger.task_instance = task_instance

        assert trigger.template_fields == MSGraphAsyncOperator.template_fields

        trigger.render_template_fields(
            context={"conn_id": "msgraph_api", "user_id": "me", "top": 12, "consistency": "eventual"}
        )

        assert trigger.conn_id == "msgraph_api"
        assert trigger.path_parameters == {"user_id": "me"}
        assert trigger.query_parameters == {"$top": "12"}
        assert trigger.headers == {"ConsistencyLevel": "eventual"}

        with patch_hook_and_request_adapter(mock_json_response(200, users)) as (
            *_,
            mock_get_http_response,
        ):
            events = run_trigger(trigger)

        request = mock_get_http_response.call_args.args[1]

        assert request.url == "users/me/messages?%24top=12"
        assert request.headers.try_get("ConsistencyLevel") == {"eventual"}
        assert events[0].payload["status"] == "success"
        assert events[0].payload["response"] == json.dumps(users)

    def test_execute_when_started_from_the_trigger(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        response = mock_json_response(200, users, next_users)

        with (
            patch_hook_and_request_adapter(response) as (*_, mock_get_http_response),
            mock.patch.object(MSGraphAsyncOperator, "execute", autospec=True) as mock_execute,
        ):
            operator = MSGraphAsyncOperator(
                task_id="users",
                conn_id="msgraph_api",
                url="{{ ti.task_id }}",
                result_processor=lambda result, **context: result.get("value"),
                start_from_trigger=True,
            )

            results, events = execute_operator(operator)

        # The first page is requested by the trigger the scheduler created, with the url it rendered
        # itself, and the worker only takes over from there to follow the pagination.
        mock_execute.assert_not_called()
        assert mock_get_http_response.call_args_list[0].args[1].url == "users"
        assert mock_get_http_response.call_count == 2
        assert results == users.get("value") + next_users.get("value")
        assert [event.payload["response"] for event in events] == [
            json.dumps(users),
            json.dumps(next_users),
        ]


def custom_event_handler(event=None, **context):
    return event


def follow_next(operator, response, **context):
    return response.get("next"), None


class TestMSGraphAsyncOperatorDeferrable:
    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Async operators arrived in Airflow 3.2")
    @pytest.mark.parametrize(
        ("arguments", "expected"),
        [
            pytest.param({}, False, id="default"),
            pytest.param({"deferrable": True}, True, id="deferrable"),
            pytest.param({"event_handler": custom_event_handler}, True, id="event_handler"),
            pytest.param({"start_from_trigger": True}, True, id="start_from_trigger"),
            pytest.param(
                {"deferrable": False, "event_handler": custom_event_handler}, True, id="needs_a_trigger"
            ),
        ],
    )
    def test_deferrable(self, arguments, expected):
        operator = users_operator(**arguments)

        assert operator.deferrable is expected
        assert operator.is_async is not expected

    @mock.patch("airflow.providers.microsoft.azure.operators.msgraph.AIRFLOW_V_3_2_PLUS", False)
    @pytest.mark.parametrize("arguments", [{}, {"deferrable": False}], ids=str)
    def test_defers_below_airflow_3_2(self, arguments):
        operator = users_operator(**arguments)

        with pytest.raises(TaskDeferred):
            operator.execute(mock_context(task=operator))

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The task state store arrived in Airflow 3.3")
    @mock.patch("airflow.providers.microsoft.azure.operators.msgraph.AIRFLOW_V_3_4_PLUS", False)
    def test_durable_task_defers_below_airflow_3_4(self):
        assert users_operator(durable=True).deferrable is True


@pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Async operators arrived in Airflow 3.2")
class TestMSGraphAsyncOperatorOnTheWorker:
    """The requests are awaited on the worker, with only the HTTP response faked."""

    @pytest.fixture(autouse=True)
    def clear_cached_request_adapters(self):
        KiotaRequestAdapterHook.cached_request_adapters.clear()
        yield
        KiotaRequestAdapterHook.cached_request_adapters.clear()

    @pytest.mark.parametrize(
        ("pages", "arguments"),
        [
            pytest.param([{"value": [1]}], {}, id="single_page"),
            pytest.param([{"next": "users?p=2", "value": [1]}, {"value": [2]}], {}, id="pages"),
            pytest.param(
                [{"next": "users?p=2", "value": [1]}, {"next": "users?p=3", "value": [2]}, {"value": [3]}],
                {"result_processor": lambda result, **context: result["value"]},
                id="pages_of_lists",
            ),
            pytest.param(
                [{"next": "users?p=2", "value": []}, {"value": {"id": 1}}],
                {"result_processor": lambda result, **context: result["value"]},
                id="first_page_empty",
            ),
            pytest.param([{"next": "users?p=2", "value": [1]}, {}], {}, id="last_response_empty"),
            pytest.param([{}], {}, id="response_empty"),
        ],
    )
    def test_returns_the_same_result_as_a_deferred_task(self, pages, arguments):
        def execute(deferrable):
            operator = MSGraphAsyncOperator(
                task_id="users",
                conn_id="msgraph_api",
                url="users",
                pagination_function=follow_next,
                deferrable=deferrable,
                **arguments,
            )
            with patch_hook_and_request_adapter(mock_json_response(200, *pages)):
                if deferrable:
                    return execute_operator(operator)[0]
                return operator.execute(mock_context(task=operator))

        assert execute(deferrable=False) == execute(deferrable=True)

    def test_returns_every_page_without_pushing_an_intermediate_xcom(self):
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")
        next_users = load_json_from_resources(dirname(__file__), "..", "resources", "next_users.json")
        operator = users_operator()
        context = {"ti": mock.MagicMock(spec=["xcom_push", "xcom_pull"])}

        with patch_hook_and_request_adapter(mock_json_response(200, users, next_users)):
            results = operator.execute(context)

        assert results == users["value"] + next_users["value"]
        assert context["ti"].mock_calls == []

    def test_bytes_are_base64_encoded(self):
        operator = MSGraphAsyncOperator(
            task_id="content", conn_id="msgraph_api", response_type="bytes", url="content"
        )

        with patch_hook_and_request_adapter(mock_response(200, b"%PDF")):
            results = operator.execute(mock_context(task=operator))

        assert results == b64encode(b"%PDF").decode()

    def test_old_paginate_function_signature(self):
        pages = [{"next": "users?p=2", "value": [1]}, {"value": [2]}]
        operator = MSGraphAsyncOperator(
            task_id="users",
            conn_id="msgraph_api",
            url="users",
            pagination_function=lambda operator, response, context: (response.get("next"), None),
        )

        with patch_hook_and_request_adapter(mock_json_response(200, *pages)):
            with pytest.warns(AirflowProviderDeprecationWarning, match="pagination_function signature"):
                results = operator.execute(mock_context(task=operator))

        assert results == pages

    def test_skip_pagination_advances_the_offset_on_every_page(self):
        pages = [
            load_json_from_resources(dirname(__file__), "..", "resources", name)
            for name in ("messages.json", "second_messages.json", "third_messages.json")
        ]
        operator = MSGraphAsyncOperator(
            task_id="messages",
            conn_id="msgraph_api",
            url="users/{user_id}/messages",
            path_parameters={"user_id": "1"},
            query_parameters={"$top": 12, "$count": True},
            result_processor=lambda result, **context: result["value"],
        )

        with patch_hook_and_request_adapter(mock_json_response(200, *pages)) as (*_, send):
            operator.execute(mock_context(task=operator))

        assert [call.args[1].url for call in send.call_args_list] == [
            "users/1/messages?%24top=12&%24count=true",
            "users/1/messages?%24top=12&%24count=true&%24skip=12",
            "users/1/messages?%24top=12&%24count=true&%24skip=24",
        ]

    def test_pagination_function_reads_the_query_parameters_after_returning_none(self):
        seen = []

        def paginate(operator, response, **context):
            seen.append(operator.query_parameters)
            return response.get("next"), None

        operator = MSGraphAsyncOperator(
            task_id="users",
            conn_id="msgraph_api",
            url="users",
            query_parameters={"$top": 1},
            pagination_function=paginate,
        )

        with patch_hook_and_request_adapter(mock_json_response(200, {"next": "users?p=2"}, {"value": [2]})):
            operator.execute(mock_context(task=operator))

        assert seen == [{"$top": 1}, {"$top": 1}]

    def test_raises_the_original_exception(self):
        operator = users_operator()

        with patch_hook_and_request_adapter(ConnectError("connection refused")):
            with pytest.raises(ConnectError, match="connection refused"):
                operator.execute(mock_context(task=operator))

    def test_refuses_cross_host_next_link(self):
        page = {"@odata.nextLink": "https://attacker.example/v1.0/users", "value": [1]}
        operator = users_operator()

        with patch_hook_and_request_adapter(mock_json_response(200, page, {})) as (*_, send):
            with pytest.raises(ValueError, match="attacker.example"):
                operator.execute(mock_context(task=operator))

        assert send.call_count == 1

    def test_execute_closes_the_request_adapter(self):
        operator = users_operator()

        with patch_hook_and_request_adapter(mock_json_response(200, {"value": [1]})):
            with mock.patch.object(
                KiotaRequestAdapterHook, "close", autospec=True, side_effect=KiotaRequestAdapterHook.close
            ) as close:
                operator.execute(mock_context(task=operator))

        close.assert_awaited_once()
        assert KiotaRequestAdapterHook.cached_request_adapters == {}

    def test_aexecute_shares_the_request_adapter_between_coroutines(self):
        operators = [users_operator() for _ in range(3)]

        async def run() -> list[Any]:
            results = await asyncio.gather(
                *(operator.aexecute(mock_context(task=operator)) for operator in operators)
            )
            assert list(KiotaRequestAdapterHook.cached_request_adapters) == ["msgraph_api"]
            return results

        with patch_hook_and_request_adapter(mock_json_response(200, *({"value": [i]} for i in range(3)))):
            with mock.patch.object(KiotaRequestAdapterHook, "close", autospec=True) as close:
                results = asyncio.run(run())

        assert sorted(results) == [[0], [1], [2]]
        close.assert_not_called()


@pytest.mark.skipif(
    not AIRFLOW_V_3_4_PLUS, reason="The task state store is accessed asynchronously from Airflow 3.4"
)
class TestDurableMSGraphAsyncOperatorOnTheWorker:
    first_page = {"@odata.nextLink": "https://graph.microsoft.com/v1.0/users?p=2", "value": [1]}
    second_page = {"@odata.nextLink": "https://graph.microsoft.com/v1.0/users?p=3", "value": [2]}

    @staticmethod
    def execute(operator, task_state_store, response) -> tuple[Any, list[str]]:
        context = {"ti": mock.MagicMock(spec=["xcom_push"]), "task_state_store": task_state_store}
        with patch_hook_and_request_adapter(response) as (*_, send):
            results = operator.execute(context)
        return results, [call.args[1].url for call in send.call_args_list]

    def test_retry_continues_at_the_page_the_earlier_try_stopped_at(self):
        task_state_store = TaskStateStore(written_by_the_dag="kept")
        failing = mock_json_response(200)
        failing.json.side_effect = [self.first_page, self.second_page, ConnectError("gone")]

        with pytest.raises(ConnectError):
            self.execute(users_operator(durable=True), task_state_store, failing)

        assert task_state_store.values == {
            "written_by_the_dag": "kept",
            f"{_PAGE_KEY_PREFIX}0": {"result": [1]},
            f"{_PAGE_KEY_PREFIX}1": {"result": [2]},
            _CURSOR_KEY: {
                "version": 1,
                "url": "https://graph.microsoft.com/v1.0/users?p=3",
                "query_parameters": None,
                "pages": 2,
            },
        }

        results, urls = self.execute(
            users_operator(durable=True), task_state_store, mock_json_response(200, {"value": [3]})
        )

        assert results == [1, 2, 3]
        assert urls == ["https://graph.microsoft.com/v1.0/users?p=3"]
        assert task_state_store.values == {"written_by_the_dag": "kept"}

    def test_retry_continues_after_a_deferred_try(self):
        task_state_store = TaskStateStore()
        context = {"ti": mock.MagicMock(spec=["xcom_push"]), "task_state_store": task_state_store}
        with pytest.raises(TaskDeferred):
            users_operator(durable=True, deferrable=True).execute_complete(
                context=context, event=users_event("users.json")
            )
        users = load_json_from_resources(dirname(__file__), "..", "resources", "users.json")

        results, urls = self.execute(
            users_operator(durable=True), task_state_store, mock_json_response(200, {"value": ["last"]})
        )

        assert results == [*users["value"], "last"]
        assert urls == [users["@odata.nextLink"]]

    @pytest.mark.parametrize(
        ("kept", "message"),
        [
            pytest.param(
                {f"{_PAGE_KEY_PREFIX}0": {"result": [1]}, _CURSOR_KEY: kept_cursor(pages=2)},
                "Page 2 is no longer in the task state store, starting again from the first page.",
                id="page_gone",
            ),
            pytest.param(
                {
                    f"{_PAGE_KEY_PREFIX}0": [1],
                    _CURSOR_KEY: {"url": "users?p=2", "query_parameters": None, "pages": 1},
                },
                "Removing the pages kept by an earlier version of the provider, starting again from the first "
                "page.",
                id="earlier_version",
            ),
        ],
    )
    def test_starts_again_when_the_kept_pages_cannot_be_used(self, kept, message, caplog):
        task_state_store = TaskStateStore(written_by_the_dag="kept", **kept)

        results, urls = self.execute(
            users_operator(durable=True), task_state_store, mock_json_response(200, {"value": [1, 2]})
        )

        assert results == [1, 2]
        assert urls == ["users/delta()"]
        assert task_state_store.values == {"written_by_the_dag": "kept"}
        assert message in caplog.messages

    def test_refuses_to_continue_at_a_cross_host_link(self):
        cursor = {**kept_cursor(), "url": "https://attacker.example/v1.0/users"}
        task_state_store = TaskStateStore(**{f"{_PAGE_KEY_PREFIX}0": {"result": [1]}, _CURSOR_KEY: cursor})
        context = {"ti": mock.MagicMock(spec=["xcom_push"]), "task_state_store": task_state_store}

        with patch_hook_and_request_adapter(mock_json_response(200, {})) as (*_, send):
            with pytest.raises(ValueError, match="attacker.example"):
                users_operator(durable=True).execute(context)

        send.assert_not_called()

    def test_request_that_is_not_a_get_is_not_sent_again(self):
        task_state_store = TaskStateStore()
        results, urls = self.execute(
            users_operator(durable=True, method="POST"),
            task_state_store,
            mock_json_response(200, self.first_page, {"value": [2]}),
        )

        assert results == [1, 2]
        assert len(urls) == 2
        assert task_state_store.values == {_COMPLETED_KEY: {"result": [1, 2]}}

        assert self.execute(
            users_operator(durable=True, method="POST"), task_state_store, mock_json_response(200)
        ) == ([1, 2], [])

    def test_without_task_state_store_warns(self):
        operator = users_operator(durable=True)

        with patch_hook_and_request_adapter(mock_json_response(200, {"value": [1]})):
            with mock.patch.object(operator.log, "warning", autospec=True) as warning:
                assert operator.execute(mock_context(task=operator)) == [1]

        warning.assert_called_once_with(
            "task_state_store not available in context, crash recovery is disabled for this run"
        )
