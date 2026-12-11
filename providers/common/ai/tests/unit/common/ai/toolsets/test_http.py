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
from typing import Any
from unittest.mock import patch

import pytest
from pydantic_ai import RunContext
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.models.test import TestModel
from pydantic_ai.usage import RunUsage
from pydantic_core import ValidationError
from requests import Response

from airflow.providers.common.ai.toolsets.http import HttpToolset
from airflow.providers.common.compat.sdk import Connection
from airflow.providers.http.hooks.http import HttpHook

HTTP_HOOK = "airflow.providers.common.ai.toolsets.http.HttpHook"

QUERY_SCHEMA = {
    "type": "object",
    "properties": {"service": {"type": "string"}, "limit": {"type": "integer"}},
    "required": ["service"],
}


def _build_response(
    body: bytes, *, status: int = 200, content_type: str | None = "application/json"
) -> Response:
    response = Response()
    response.status_code = status
    response._content = body
    response.encoding = "utf-8"
    if content_type is not None:
        response.headers["Content-Type"] = content_type
    return response


def _build_toolset(**kwargs: Any) -> HttpToolset:
    kwargs.setdefault("http_conn_id", "status_api")
    kwargs.setdefault("endpoint", "api/v1/status")
    kwargs.setdefault("name", "get_status")
    kwargs.setdefault("description", "Get a status.")
    return HttpToolset(**kwargs)


def _build_ctx() -> RunContext[Any]:
    return RunContext(deps=None, model=TestModel(), usage=RunUsage())


def _get_tools(toolset: HttpToolset):
    return asyncio.run(toolset.get_tools(_build_ctx()))


def _call(toolset: HttpToolset, response: Response, args: dict[str, Any] | None = None):
    """Call the tool with the hook mocked to return ``response``; return (result, hook class mock)."""
    (tool_name, tool), *_ = _get_tools(toolset).items()
    with patch(HTTP_HOOK, autospec=True) as hook_cls:
        hook_cls.return_value.run.return_value = response
        result = asyncio.run(toolset.call_tool(tool_name, args or {}, _build_ctx(), tool))
    return result, hook_cls


class TestToolSchema:
    def test_no_properties_without_query_schema(self):
        ((name, tool),) = _get_tools(_build_toolset()).items()

        assert name == "get_status"
        schema = tool.tool_def.parameters_json_schema
        assert schema["properties"] == {}
        assert schema["additionalProperties"] is False
        tool.args_validator.validate_python({})

    def test_only_query_schema_properties(self):
        ((_, tool),) = _get_tools(_build_toolset(query_schema=QUERY_SCHEMA)).items()

        schema = tool.tool_def.parameters_json_schema
        assert set(schema["properties"]) == {"service", "limit"}
        assert schema["required"] == ["service"]
        assert schema["additionalProperties"] is False
        assert tool.args_validator.validate_python({"service": "orders", "limit": 3}) == {
            "service": "orders",
            "limit": 3,
        }

    def test_query_schema_cannot_open_additional_properties(self):
        ((_, tool),) = _get_tools(
            _build_toolset(query_schema={**QUERY_SCHEMA, "additionalProperties": True})
        ).items()

        assert tool.tool_def.parameters_json_schema["additionalProperties"] is False
        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({"service": "orders", "proxies": {}})

    @pytest.mark.parametrize("field", ["extra_options", "proxies", "verify", "headers", "endpoint"])
    @pytest.mark.parametrize("query_schema", [None, QUERY_SCHEMA])
    def test_request_controls_are_rejected(self, field, query_schema):
        ((_, tool),) = _get_tools(_build_toolset(query_schema=query_schema)).items()
        args = {"service": "orders"} if query_schema else {}

        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({**args, field: "x"})

    def test_description_is_given_to_the_model(self):
        ((_, tool),) = _get_tools(_build_toolset(description="Look up things.")).items()

        assert tool.tool_def.description == "Look up things."

    @pytest.mark.parametrize(
        ("endpoint", "prop"),
        [
            ("api/v1/status?env=prod&token=AUTHOR", "token"),
            ("api/v1/status?token=", "token"),
            ("api/v1/status?flag", "flag"),
        ],
    )
    def test_rejects_a_property_that_is_also_fixed_in_the_endpoint(self, endpoint, prop):
        with pytest.raises(ValueError, match=prop):
            _build_toolset(
                endpoint=endpoint,
                query_schema={"type": "object", "properties": {prop: {"type": "string"}}},
            )

    @pytest.mark.parametrize("endpoint", ["api/v1/status?", "api/v1/status#frag"])
    def test_an_empty_query_or_a_fragment_is_accepted(self, endpoint):
        _build_toolset(endpoint=endpoint, query_schema=QUERY_SCHEMA)

    def test_a_fixed_query_string_with_other_properties_is_fine(self):
        ((_, tool),) = _get_tools(
            _build_toolset(endpoint="api/v1/status?env=prod", query_schema=QUERY_SCHEMA)
        ).items()

        assert set(tool.tool_def.parameters_json_schema["properties"]) == {"service", "limit"}

    def test_rejects_a_non_object_query_schema(self):
        with pytest.raises(ValueError, match="object"):
            _build_toolset(query_schema={"type": "array"})


class TestRequest:
    @patch(HTTP_HOOK, autospec=True)
    def test_hook_is_built_on_use_not_in_init(self, hook_cls):
        _build_toolset()

        hook_cls.assert_not_called()

    def test_fixed_endpoint_method_headers_and_options(self):
        toolset = _build_toolset(query_schema=QUERY_SCHEMA, headers={"Accept": "application/json"})

        _, hook_cls = _call(toolset, _build_response(b"{}"), {"service": "orders", "limit": 2})

        hook_cls.assert_called_once_with(method="GET", http_conn_id="status_api")
        hook_cls.return_value.run.assert_called_once_with(
            "api/v1/status",
            data={"service": "orders", "limit": 2},
            headers={"Accept": "application/json"},
            extra_options={"check_response": False, "allow_redirects": False},
        )

    def test_no_arguments_sends_no_data_and_no_headers(self):
        _, hook_cls = _call(_build_toolset(), _build_response(b"{}"))

        hook_cls.return_value.run.assert_called_once_with(
            "api/v1/status",
            data=None,
            headers=None,
            extra_options={"check_response": False, "allow_redirects": False},
        )

    def test_nothing_from_the_model_reaches_options_headers_or_kwargs(self):
        toolset = _build_toolset(query_schema=QUERY_SCHEMA, headers={"Accept": "text/plain"})

        _, hook_cls = _call(toolset, _build_response(b"{}"), {"service": "proxies", "limit": 1})

        call = hook_cls.return_value.run.call_args
        assert call.kwargs["extra_options"] == {"check_response": False, "allow_redirects": False}
        assert call.kwargs["headers"] == {"Accept": "text/plain"}
        assert set(call.kwargs) == {"data", "headers", "extra_options"}
        assert call.args == ("api/v1/status",)

    def test_a_connection_id_rendered_later_is_used(self):
        toolset = _build_toolset()
        toolset._http_conn_id = "rendered_conn"

        _, hook_cls = _call(toolset, _build_response(b"{}"))

        hook_cls.assert_called_once_with(method="GET", http_conn_id="rendered_conn")


class TestResponse:
    def test_json_is_returned_parsed(self):
        result, _ = _call(_build_toolset(), _build_response(b'{"status": "ok", "n": [1, 2]}'))

        assert result == {"status": "ok", "n": [1, 2]}

    def test_json_with_a_suffix_content_type(self):
        result, _ = _call(
            _build_toolset(),
            _build_response(b'{"a": 1}', content_type="application/problem+json; charset=utf-8"),
        )

        assert result == {"a": 1}

    def test_text_is_returned_as_text(self):
        result, _ = _call(
            _build_toolset(), _build_response(b"all good", content_type="text/plain; charset=utf-8")
        )

        assert result == "all good"

    def test_invalid_json_falls_back_to_text(self):
        result, _ = _call(_build_toolset(), _build_response(b"not json"))

        assert result == "not json"

    def test_text_is_cut_with_a_marker(self):
        result, _ = _call(
            _build_toolset(max_response_bytes=10), _build_response(b"x" * 50, content_type="text/plain")
        )

        assert result == "x" * 10 + "\n[... cut at 10B]"

    def test_text_is_cut_on_a_utf8_boundary(self):
        body = "aé".encode() + "é".encode() * 5  # 'a' (1 byte) then 2-byte characters

        result, _ = _call(
            _build_toolset(max_response_bytes=4), _build_response(body, content_type="text/plain")
        )

        # 4 bytes would split the second 'é'; the partial character is dropped, not mangled.
        assert result == "aé\n[... cut at 4B]"
        assert "�" not in result

    def test_oversized_json_is_cut_as_serialized_text(self):
        body = json.dumps({"items": ["é" * 20] * 10}, ensure_ascii=False).encode()

        result, _ = _call(_build_toolset(max_response_bytes=30), _build_response(body))

        assert isinstance(result, str)
        assert result.endswith("\n[... cut at 30B]")
        assert result.startswith('{"items": ["éé')

    def test_json_within_the_limit_is_not_cut(self):
        body = json.dumps({"a": "é" * 5}, ensure_ascii=False).encode()

        result, _ = _call(_build_toolset(max_response_bytes=len(body)), _build_response(body))

        assert result == {"a": "é" * 5}

    @pytest.mark.parametrize("content_type", ["image/png", "application/octet-stream", "application/pdf"])
    def test_binary_is_refused(self, content_type):
        with pytest.raises(ModelRetry, match="cannot read as text"):
            _call(_build_toolset(), _build_response(b"\x89PNG\r\n", content_type=content_type))

    def test_a_body_with_no_content_type_that_is_not_text_is_refused(self):
        with pytest.raises(ModelRetry, match="cannot read as text"):
            _call(_build_toolset(), _build_response(b"\xff\xfe\x00", content_type=None))

    @pytest.mark.parametrize("status", [301, 400, 404, 500])
    def test_a_non_2xx_response_is_a_retry_with_the_status(self, status):
        with pytest.raises(ModelRetry, match=str(status)) as exc:
            _call(_build_toolset(), _build_response(b"nope", status=status, content_type="text/plain"))

        assert "nope" in exc.value.message

    def test_a_non_2xx_body_is_cut(self):
        with pytest.raises(ModelRetry) as exc:
            _call(
                _build_toolset(max_response_bytes=5),
                _build_response(b"y" * 50, status=500, content_type="text/plain"),
            )

        assert "yyyyy\n[... cut at 5B]" in exc.value.message
        assert "y" * 6 not in exc.value.message


class TestThroughTheRealHook:
    """Only the transport (``Session.send``) is patched; ``HttpHook.run`` and ``run_and_check`` run."""

    @staticmethod
    def _call_real(toolset, args, *, conn_extra=None, response=None):
        conn = Connection(
            conn_id="status_api",
            conn_type="http",
            host="api.example.com",
            schema="https",
            extra=json.dumps(conn_extra or {}),
        )
        (tool_name, tool), *_ = _get_tools(toolset).items()
        with (
            patch(
                "airflow.providers.http.hooks.http.HttpHook.get_connection",
                spec=HttpHook.get_connection,
                return_value=conn,
            ),
            patch(
                "requests.Session.send",
                autospec=True,
                return_value=_build_response(b"{}") if response is None else response,
            ) as send,
        ):
            result = asyncio.run(toolset.call_tool(tool_name, args, _build_ctx(), tool))
        return result, send

    def test_a_404_is_a_retry_with_the_status(self):
        with pytest.raises(ModelRetry, match="404") as exc:
            self._call_real(
                _build_toolset(),
                {},
                response=_build_response(b"missing", status=404, content_type="text/plain"),
            )

        assert "missing" in exc.value.message

    def test_query_is_url_encoded_and_headers_are_only_the_dags(self):
        toolset = _build_toolset(
            query_schema={"type": "object", "properties": {"q": {"type": "string"}}},
            headers={"X-API-Key": "SECRET"},
        )

        _, send = self._call_real(toolset, {"q": "a&host=evil b"})

        # autospec=True passes the session as the first argument
        request = send.call_args.args[1]
        assert request.url == "https://api.example.com/api/v1/status?q=a%26host%3Devil+b"
        assert request.method == "GET"
        assert request.headers["X-API-Key"] == "SECRET"
        assert "evil" not in str(dict(request.headers))

    def test_redirects_are_not_followed_and_a_302_is_a_retry(self):
        redirect = _build_response(b"", status=302, content_type="text/plain")
        redirect.headers["Location"] = "https://other.example.com/landing"

        with pytest.raises(ModelRetry, match="302"):
            self._call_real(_build_toolset(), {}, response=redirect)

    def test_allow_redirects_is_false_on_the_send(self):
        _, send = self._call_real(_build_toolset(), {})

        assert send.call_args.kwargs["allow_redirects"] is False

    def test_a_connection_allow_redirects_is_overridden(self):
        _, send = self._call_real(_build_toolset(), {}, conn_extra={"allow_redirects": True})

        assert send.call_args.kwargs["allow_redirects"] is False

    def test_connection_settings_apply_and_the_model_cannot_change_them(self):
        toolset = _build_toolset(query_schema=QUERY_SCHEMA)
        conn_extra = {"proxies": {"https": "http://proxy:3128"}, "verify": False, "timeout": 7}
        ((_, tool),) = _get_tools(toolset).items()

        for field in ("proxies", "verify", "allow_redirects", "timeout"):
            with pytest.raises(ValidationError):
                tool.args_validator.validate_python({"service": "orders", field: "x"})

        _, send = self._call_real(toolset, {"service": "orders"}, conn_extra=conn_extra)

        assert send.call_args.kwargs["proxies"] == {"https": "http://proxy:3128"}
        assert send.call_args.kwargs["verify"] is False
        assert send.call_args.kwargs["timeout"] == 7


class TestConstruction:
    def test_rejects_positional_arguments(self):
        with pytest.raises(TypeError, match="positional argument"):
            HttpToolset("status_api", "status", "get_status", "Get a status.")  # type: ignore[misc]

    def test_connection_id_is_templated(self):
        assert "_http_conn_id" in _build_toolset().agent_template_fields

    def test_prefix_names_the_tool(self):
        assert list(_get_tools(_build_toolset(tool_prefix="svc"))) == ["svc_get_status"]

    def test_unprefixed_name_is_unknown_when_a_prefix_is_set(self):
        toolset = _build_toolset(tool_prefix="svc")
        ((_, tool),) = _get_tools(toolset).items()

        with pytest.raises(ValueError, match="Unknown tool: 'get_status'"):
            asyncio.run(toolset.call_tool("get_status", {}, _build_ctx(), tool))

    def test_max_retries_is_given_to_the_tool(self):
        ((_, tool),) = _get_tools(_build_toolset(max_retries=4)).items()

        assert tool.max_retries == 4

    def test_rejects_a_negative_max_retries(self):
        with pytest.raises(ValueError, match="max_retries"):
            _build_toolset(max_retries=-1)

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"max_response_bytes": 0}, "max_response_bytes"),
            ({"name": "get-status"}, "name"),
            ({"tool_prefix": "my-svc"}, "tool_prefix"),
        ],
    )
    def test_rejects_an_invalid_setting(self, kwargs, match):
        with pytest.raises(ValueError, match=match):
            _build_toolset(**kwargs)

    def test_id_names_the_connection_and_tool(self):
        assert _build_toolset().id == "http-status_api-get_status"
