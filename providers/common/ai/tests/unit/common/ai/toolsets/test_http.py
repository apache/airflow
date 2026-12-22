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
import importlib
import json
import re
import sys
from typing import Any
from unittest.mock import create_autospec, patch

import pytest
import requests
from pydantic_ai import Agent, RunContext
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    RetryPromptPart,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.test import TestModel
from pydantic_ai.usage import RunUsage
from pydantic_ai_harness.code_mode import CodeMode
from pydantic_core import ValidationError
from requests import Response
from urllib3.exceptions import ProtocolError
from urllib3.response import HTTPResponse

from airflow.providers.common.ai import toolsets
from airflow.providers.common.ai.toolsets.http import HttpToolset
from airflow.providers.common.ai.utils.attempt_failure import AttemptFailureCapability
from airflow.providers.common.ai.utils.toolset_base import MaskingCapability
from airflow.providers.common.compat.sdk import (
    AirflowNotFoundException,
    AirflowOptionalProviderFeatureException,
    Connection,
)
from airflow.providers.http.hooks.http import HttpHook

HTTP_HOOK = "airflow.providers.common.ai.toolsets.http.HttpHook"

QUERY_SCHEMA = {
    "type": "object",
    "properties": {"service": {"type": "string"}, "limit": {"type": "integer"}},
    "required": ["service"],
}

# The schema the example Dag passes: ``region`` may only be one of two values.
REGION_SCHEMA = {
    "type": "object",
    "properties": {
        "service": {"type": "string", "description": "Service name, e.g. orders"},
        "region": {"type": "string", "enum": ["eu-west", "us-east"]},
    },
    "required": ["service"],
}


def _build_response(
    body: bytes,
    *,
    status: int = 200,
    content_type: str | None = "application/json",
    encoding: str | None = "utf-8",
) -> Response:
    response = Response()
    response.status_code = status
    response._content = body
    response.encoding = encoding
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


def _is_retry(part: Any) -> bool:
    # Newer pydantic-ai reports a retry as a ToolReturnPart with outcome "retried".
    return isinstance(part, RetryPromptPart) or getattr(part, "outcome", None) == "retried"


def _is_successful_tool_return(part: Any) -> bool:
    return part.part_kind == "tool-return" and not _is_retry(part)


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

    def test_enum_is_enforced(self):
        ((_, tool),) = _get_tools(_build_toolset(query_schema=REGION_SCHEMA)).items()

        assert tool.args_validator.validate_python({"service": "orders", "region": "eu-west"}) == {
            "service": "orders",
            "region": "eu-west",
        }
        with pytest.raises(ValidationError, match="'eu-west' or 'us-east'"):
            tool.args_validator.validate_python({"service": "orders", "region": "mars"})

    @pytest.mark.parametrize(
        ("prop", "accepted", "rejected"),
        [
            pytest.param({"type": "string", "const": "orders"}, "orders", "billing", id="const"),
            pytest.param({"type": "string", "minLength": 3}, "abc", "ab", id="minLength"),
            pytest.param({"type": "string", "maxLength": 3}, "abc", "abcd", id="maxLength"),
            pytest.param({"type": "integer", "minimum": 1}, 1, 0, id="minimum"),
            pytest.param({"type": "integer", "maximum": 50}, 50, 51, id="maximum"),
            pytest.param({"type": "integer", "exclusiveMinimum": 1}, 2, 1, id="exclusiveMinimum"),
            pytest.param({"type": "integer", "exclusiveMaximum": 50}, 49, 50, id="exclusiveMaximum"),
            pytest.param({"type": "number", "minimum": 0.5}, 0.5, 0.4, id="number-minimum"),
            pytest.param({"type": "number", "enum": [1, 2.5]}, 2.5, 3, id="number-enum"),
            pytest.param({"type": "integer", "enum": [1, 2]}, 2, 3, id="integer-enum"),
            pytest.param({"type": "string", "pattern": "^[a-z]+$"}, "abc", "abc1", id="pattern"),
        ],
    )
    def test_each_supported_limit_is_enforced(self, prop, accepted, rejected):
        ((_, tool),) = _get_tools(
            _build_toolset(query_schema={"type": "object", "properties": {"p": prop}})
        ).items()

        assert tool.args_validator.validate_python({"p": accepted}) == {"p": accepted}
        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({"p": rejected})

    def test_a_pattern_matches_anywhere_in_the_value(self):
        ((_, tool),) = _get_tools(
            _build_toolset(
                query_schema={"type": "object", "properties": {"p": {"type": "string", "pattern": "abc"}}}
            )
        ).items()

        assert tool.args_validator.validate_python({"p": "xxabcxx"}) == {"p": "xxabcxx"}
        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({"p": "xyz"})

    @pytest.mark.parametrize(
        ("prop", "keyword"),
        [
            pytest.param({"$ref": "#/$defs/x"}, "$ref", id="ref"),
            pytest.param({"anyOf": [{"type": "string"}]}, "anyOf", id="anyOf"),
            pytest.param({"oneOf": [{"type": "string"}]}, "oneOf", id="oneOf"),
            pytest.param({"allOf": [{"type": "string"}]}, "allOf", id="allOf"),
            pytest.param({"not": {"type": "string"}}, "not", id="not"),
            pytest.param({"type": "string", "format": "date-time"}, "format", id="format"),
            pytest.param({"type": "string", "default": "x"}, "default", id="default"),
            pytest.param({"type": "array", "items": {"type": "string"}}, "items", id="items"),
            pytest.param(
                {"type": "string", "patternProperties": {}}, "patternProperties", id="patternProperties"
            ),
            pytest.param({"type": ["string", "null"]}, "type", id="type-list"),
            pytest.param({"type": "boolean"}, "boolean", id="boolean"),
            pytest.param({"type": "array"}, "array", id="array"),
            pytest.param(
                {"type": "object", "properties": {"x": {"type": "string"}}}, "properties", id="nested-object"
            ),
            pytest.param({"enum": ["a"]}, "type", id="no-type"),
            pytest.param({"type": "integer", "minLength": 1}, "minLength", id="keyword-for-the-wrong-type"),
        ],
    )
    def test_rejects_a_keyword_it_cannot_enforce(self, prop, keyword):
        with pytest.raises(ValueError, match=re.escape(keyword)) as exc:
            _build_toolset(query_schema={"type": "object", "properties": {"region": prop}})

        assert "'region'" in str(exc.value)

    @pytest.mark.parametrize(
        ("prop", "advice"),
        [
            ({"type": "string", "format": "date-time"}, "'pattern'"),
            ({"type": "boolean"}, "'enum': ['true', 'false']"),
            ({"type": "array", "items": {"type": "string"}}, "one scalar property per value"),
        ],
    )
    def test_the_rejection_says_what_to_write_instead(self, prop, advice):
        with pytest.raises(ValueError, match=re.escape(advice)):
            _build_toolset(query_schema={"type": "object", "properties": {"p": prop}})

    def test_rejects_a_top_level_keyword_it_cannot_enforce(self):
        with pytest.raises(ValueError, match="anyOf"):
            _build_toolset(query_schema={"type": "object", "anyOf": []})

    def test_rejects_a_pattern_the_regex_engine_cannot_compile(self):
        with pytest.raises(ValueError, match="'p'.*look-around"):
            _build_toolset(
                query_schema={"type": "object", "properties": {"p": {"type": "string", "pattern": "(?=a)"}}}
            )

    @pytest.mark.parametrize("kind", ["integer", "number"])
    @pytest.mark.parametrize("value", [True, "5"])
    def test_a_number_is_not_coerced_from_a_bool_or_a_string(self, kind, value):
        ((_, tool),) = _get_tools(
            _build_toolset(query_schema={"type": "object", "properties": {"p": {"type": kind}}})
        ).items()

        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({"p": value})

    def test_a_whole_number_stays_an_int_and_a_float_stays_a_float(self):
        ((_, tool),) = _get_tools(
            _build_toolset(query_schema={"type": "object", "properties": {"p": {"type": "number"}}})
        ).items()

        whole = tool.args_validator.validate_python({"p": 5})["p"]
        fraction = tool.args_validator.validate_python({"p": 5.5})["p"]

        assert type(whole) is int
        assert fraction == 5.5

    def test_a_property_that_cannot_be_built_without_a_pattern_does_not_blame_a_pattern(self):
        with pytest.raises(ValueError, match="'p'") as exc:
            _build_toolset(
                query_schema={"type": "object", "properties": {"p": {"type": "string", "maxLength": 2**70}}}
            )

        assert "pattern" not in str(exc.value)

    def test_a_pattern_is_blamed_when_the_pattern_is_the_cause(self):
        with pytest.raises(ValueError, match="'p'.*'pattern'.*look-around"):
            _build_toolset(
                query_schema={
                    "type": "object",
                    "properties": {"p": {"type": "string", "pattern": "(?=a)", "maxLength": 5}},
                }
            )

    @pytest.mark.parametrize(
        ("query_schema", "match"),
        [
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "integer", "enum": ["a"]}}},
                "'n'.*'integer'",
                id="enum-does-not-match-type",
            ),
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "string", "const": 1}}},
                "'n'.*'string'",
                id="const-does-not-match-type",
            ),
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "string", "enum": []}}},
                "non-empty",
                id="empty-enum",
            ),
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "string"}}, "required": ["m"]},
                "'m'",
                id="required-but-undeclared",
            ),
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "string", "minLength": -1}}},
                "minLength",
                id="negative-length",
            ),
            pytest.param(
                {"type": "object", "properties": {"n": {"type": "integer", "minimum": 0.5}}},
                "minimum",
                id="fractional-bound-on-an-integer",
            ),
        ],
    )
    def test_rejects_a_schema_that_contradicts_itself(self, query_schema, match):
        with pytest.raises(ValueError, match=match):
            _build_toolset(query_schema=query_schema)

    def test_an_empty_query_schema_takes_no_arguments(self):
        ((_, tool),) = _get_tools(_build_toolset(query_schema={})).items()

        tool.args_validator.validate_python({})
        with pytest.raises(ValidationError):
            tool.args_validator.validate_python({"anything": "x"})

    @patch(HTTP_HOOK, autospec=True)
    def test_an_argument_outside_the_schema_is_corrected_before_any_request(self, hook_cls):
        hook_cls.return_value.run.return_value = _build_response(b'{"status": "ok"}')
        last_seen: list[ModelMessage] = []
        regions = iter(["mars", "eu-west"])

        def pick_region(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            last_seen[:] = messages
            if _is_successful_tool_return(messages[-1].parts[-1]):
                return ModelResponse(parts=[TextPart("done")])
            args = {"service": "orders", "region": next(regions)}
            return ModelResponse(parts=[ToolCallPart("get_status", args)])

        agent = Agent(FunctionModel(pick_region), toolsets=[_build_toolset(query_schema=REGION_SCHEMA)])

        agent.run_sync("Is orders healthy?")

        hook_cls.return_value.run.assert_called_once()
        assert hook_cls.return_value.run.call_args.kwargs["data"] == {
            "service": "orders",
            "region": "eu-west",
        }
        retry_prompts = [part for message in last_seen for part in message.parts if _is_retry(part)]
        assert len(retry_prompts) == 1
        retry_text = str(retry_prompts[0].content)
        assert "region" in retry_text
        assert "'eu-west' or 'us-east'" in retry_text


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
            extra_options={"check_response": False, "allow_redirects": False, "timeout": 30.0},
        )

    def test_no_arguments_sends_no_data_and_no_headers(self):
        _, hook_cls = _call(_build_toolset(), _build_response(b"{}"))

        hook_cls.return_value.run.assert_called_once_with(
            "api/v1/status",
            data=None,
            headers=None,
            extra_options={"check_response": False, "allow_redirects": False, "timeout": 30.0},
        )

    def test_a_given_timeout_is_sent(self):
        _, hook_cls = _call(_build_toolset(timeout=5), _build_response(b"{}"))

        assert hook_cls.return_value.run.call_args.kwargs["extra_options"]["timeout"] == 5

    def test_no_timeout_leaves_it_to_the_connection(self):
        _, hook_cls = _call(_build_toolset(timeout=None), _build_response(b"{}"))

        assert "timeout" not in hook_cls.return_value.run.call_args.kwargs["extra_options"]

    def test_nothing_from_the_model_reaches_options_headers_or_kwargs(self):
        toolset = _build_toolset(query_schema=QUERY_SCHEMA, headers={"Accept": "text/plain"})

        _, hook_cls = _call(toolset, _build_response(b"{}"), {"service": "proxies", "limit": 1})

        call = hook_cls.return_value.run.call_args
        assert call.kwargs["extra_options"] == {
            "check_response": False,
            "allow_redirects": False,
            "timeout": 30.0,
        }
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

    @pytest.mark.parametrize(
        "content_type",
        ["application/xml", "application/rss+xml", "application/yaml", "application/x-yaml"],
    )
    def test_xml_and_yaml_are_returned_as_text(self, content_type):
        result, _ = _call(_build_toolset(), _build_response(b"<a>1</a>", content_type=content_type))

        assert result == "<a>1</a>"

    @patch(HTTP_HOOK, autospec=True)
    def test_a_failure_to_reach_the_server_is_not_handed_to_the_model(self, hook_cls):
        hook_cls.return_value.run.side_effect = requests.ConnectionError("boom")
        toolset = _build_toolset()
        ((tool_name, tool),) = _get_tools(toolset).items()

        with pytest.raises(requests.ConnectionError, match="boom"):
            asyncio.run(toolset.call_tool(tool_name, {}, _build_ctx(), tool))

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
            _call(_build_toolset(), _build_response(b"\xff\xfe", content_type=None))

    @pytest.mark.parametrize(
        "content_type", ["application/x-ndjson", "application/csv", "application/javascript"]
    )
    def test_other_text_types_are_returned_as_text(self, content_type):
        result, _ = _call(_build_toolset(), _build_response(b"a,b\n1,2", content_type=content_type))

        assert result == "a,b\n1,2"

    def test_a_small_body_with_a_nul_byte_is_refused(self):
        with pytest.raises(ModelRetry, match="cannot read as text"):
            _call(_build_toolset(), _build_response(b"abc\x00def", content_type="application/x-custom"))

    def test_text_without_a_charset_is_read_as_utf8(self):
        # requests sets ISO-8859-1 for ``text/*`` with no charset, which would give "cafÃ©".
        result, _ = _call(
            _build_toolset(),
            _build_response("café".encode(), content_type="text/plain", encoding="ISO-8859-1"),
        )

        assert result == "café"

    def test_a_charset_in_the_header_is_respected(self):
        result, _ = _call(
            _build_toolset(),
            _build_response(
                "café".encode("latin-1"), content_type="text/plain; charset=latin-1", encoding="latin-1"
            ),
        )

        assert result == "café"

    def test_an_error_body_without_a_charset_is_read_as_utf8(self):
        with pytest.raises(ModelRetry) as exc:
            _call(
                _build_toolset(),
                _build_response("café".encode(), status=404, content_type="text/html", encoding="ISO-8859-1"),
            )

        assert "café" in exc.value.message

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


@pytest.mark.enable_redact
@pytest.mark.usefixtures("register_secret")  # resets the masker, and skips where it cannot be used
class TestResponseMasking:
    """A response is decoded, masked whole, and only then cut."""

    def test_a_secret_across_the_cut_leaves_no_prefix(self, register_secret):
        secret = register_secret("hunter2-secret-value")
        body = ("padding-" + secret).encode()

        result, _ = _call(
            _build_toolset(max_response_bytes=len("padding-") + 6),
            _build_response(body, content_type="text/plain"),
        )

        assert result.startswith("padding-***")
        assert "hunter" not in result

    def test_a_secret_across_the_cut_in_an_error_leaves_no_prefix(self, register_secret):
        secret = register_secret("hunter2-secret-value")
        body = ("padding-" + secret).encode()

        with pytest.raises(ModelRetry) as exc:
            _call(
                _build_toolset(max_response_bytes=len("padding-") + 6),
                _build_response(body, status=500, content_type="text/plain"),
            )

        assert "hunter" not in exc.value.message

    @pytest.mark.parametrize("secret", ['pa"ss-word-77', "pa\\ss-word-77"])
    def test_a_json_secret_with_quotes_or_backslashes_is_masked_when_cut(self, register_secret, secret):
        register_secret(secret)
        body = json.dumps({"echo": secret, "items": ["x" * 100]}).encode()

        result, _ = _call(_build_toolset(max_response_bytes=40), _build_response(body))

        assert isinstance(result, str)
        assert '{"echo": "***"' in result
        assert "word-77" not in result

    def test_a_non_ascii_secret_without_a_charset_is_masked(self, register_secret):
        secret = register_secret("pässwörd-café-9")

        result, _ = _call(
            _build_toolset(),
            _build_response(f"token {secret}".encode(), content_type="text/plain", encoding="ISO-8859-1"),
        )

        assert result == "token ***"


@pytest.mark.enable_redact
@pytest.mark.usefixtures("register_secret")  # resets the masker, and skips where it cannot be used
class TestHeaderMasking:
    """An echoed header value is masked when Airflow treats its header name as sensitive."""

    @pytest.mark.parametrize("header", ["Authorization", "X-Auth-Token", "X-API-Key"])
    def test_a_sensitive_header_echoed_in_an_error_is_masked(self, header):
        toolset = _build_toolset(headers={header: "s3cr3t-header-value"})
        echo = b"request header received: s3cr3t-header-value"

        with pytest.raises(ModelRetry) as exc:
            _call(toolset, _build_response(echo, status=500, content_type="text/plain"))

        assert "s3cr3t-header-value" not in exc.value.message
        assert "request header received: ***" in exc.value.message

    @pytest.mark.parametrize("header", ["Authorization", "X-Auth-Token", "X-API-Key"])
    def test_a_sensitive_header_echoed_in_a_response_is_masked(self, header):
        toolset = _build_toolset(headers={header: "s3cr3t-header-value"})
        echo = b"request header received: s3cr3t-header-value"

        result, _ = _call(toolset, _build_response(echo, content_type="text/plain"))

        assert result == "request header received: ***"

    def test_a_header_with_an_ordinary_name_is_not_masked(self):
        toolset = _build_toolset(headers={"X-Tenant": "tenant-plain-77"})

        result, _ = _call(toolset, _build_response(b"tenant tenant-plain-77", content_type="text/plain"))

        assert result == "tenant tenant-plain-77"

    def test_a_harmless_header_value_is_not_masked_everywhere(self):
        toolset = _build_toolset(headers={"Accept": "application/json"})

        result, _ = _call(toolset, _build_response(b"served application/json", content_type="text/plain"))

        assert result == "served application/json"

    @patch("airflow.providers.common.ai.toolsets.http.mask_secret", autospec=True)
    def test_header_names_are_registered_with_underscores(self, mask_secret):
        # Airflow before 3.3 matches the lowercased name as written, so ``x-api-key`` would not hit
        # ``api_key``; ``x_api_key`` does.
        _call(
            _build_toolset(headers={"X-API-Key": "k3y-value", "Accept": "text/plain"}), _build_response(b"{}")
        )

        mask_secret.assert_called_once_with({"X_API_Key": "k3y-value", "Accept": "text/plain"})

    @pytest.mark.parametrize("headers", [None, {}])
    @patch("airflow.providers.common.ai.toolsets.http.mask_secret", autospec=True)
    def test_no_headers_registers_nothing(self, mask_secret, headers):
        _call(_build_toolset(headers=headers), _build_response(b"{}"))

        mask_secret.assert_not_called()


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
        toolset = _build_toolset(query_schema=QUERY_SCHEMA, timeout=None)
        conn_extra = {"proxies": {"https": "http://proxy:3128"}, "verify": False, "timeout": 7}
        ((_, tool),) = _get_tools(toolset).items()

        for field in ("proxies", "verify", "allow_redirects", "timeout"):
            with pytest.raises(ValidationError):
                tool.args_validator.validate_python({"service": "orders", field: "x"})

        _, send = self._call_real(toolset, {"service": "orders"}, conn_extra=conn_extra)

        assert send.call_args.kwargs["proxies"] == {"https": "http://proxy:3128"}
        assert send.call_args.kwargs["verify"] is False
        assert send.call_args.kwargs["timeout"] == 7

    def test_the_default_timeout_wins_over_the_connection(self):
        _, send = self._call_real(_build_toolset(), {}, conn_extra={"timeout": 7})

        assert send.call_args.kwargs["timeout"] == 30.0

    def test_a_given_timeout_wins_over_the_connection(self):
        _, send = self._call_real(_build_toolset(timeout=12), {}, conn_extra={"timeout": 7})

        assert send.call_args.kwargs["timeout"] == 12


class TestFromRunCode:
    """Called from ``CodeMode``'s ``run_code``, a failure lands where it does for a direct call."""

    @staticmethod
    def _run(code: str) -> Any:
        """Run ``code`` in one ``run_code`` call; return what the model gets back from it."""

        def model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("run_code", {"code": code})])
            return ModelResponse(parts=[TextPart("done")])

        agent = Agent(
            FunctionModel(model),
            toolsets=[_build_toolset()],
            capabilities=[CodeMode(), AttemptFailureCapability(), MaskingCapability()],
        )
        result = asyncio.run(agent.run("go"))
        return next(
            part.content
            for message in result.all_messages()
            for part in message.parts
            if isinstance(part, ToolReturnPart)
        )

    @pytest.mark.parametrize(
        "code",
        [
            pytest.param("await get_status()", id="uncaught"),
            pytest.param("try:\n    await get_status()\nexcept Exception:\n    'ignored'", id="caught"),
        ],
    )
    @pytest.mark.parametrize(
        ("connection_error", "send_error"),
        [
            pytest.param(None, requests.ConnectionError("refused"), id="unreachable"),
            pytest.param(None, requests.ReadTimeout("too slow"), id="timeout"),
            pytest.param(AirflowNotFoundException("not defined"), None, id="missing-connection"),
        ],
    )
    @patch("requests.Session.send", autospec=True)
    @patch(f"{HTTP_HOOK}.get_connection", spec=HttpHook.get_connection)
    def test_no_response_fails_the_attempt(self, get_connection, send, connection_error, send_error, code):
        get_connection.return_value = Connection(conn_id="status_api", conn_type="http", host="example.com")
        get_connection.side_effect = connection_error
        send.side_effect = send_error

        with pytest.raises(type(connection_error or send_error)):
            self._run(code)

    @patch("requests.Session.send", autospec=True)
    @patch(f"{HTTP_HOOK}.get_connection", spec=HttpHook.get_connection)
    def test_a_connection_lost_while_reading_the_body_fails_the_attempt(self, get_connection, send):
        """With ``stream``, the body is read only after the hook has returned the response."""
        get_connection.return_value = Connection(
            conn_id="status_api", conn_type="http", host="example.com", extra=json.dumps({"stream": True})
        )
        response = Response()
        response.status_code = 200
        response.headers["Content-Type"] = "text/plain"
        response.raw = create_autospec(HTTPResponse, instance=True)
        response.raw.stream.side_effect = ProtocolError("connection broken")
        send.return_value = response

        with pytest.raises(requests.exceptions.ChunkedEncodingError):
            self._run("await get_status()")

    @patch(HTTP_HOOK, autospec=True)
    def test_a_snippet_can_handle_an_error_status(self, hook_cls):
        hook_cls.return_value.run.return_value = _build_response(b"nope", status=401)
        code = "try:\n    await get_status()\nexcept Exception:\n    r = 'handled'\nr"

        assert self._run(code) == "handled"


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
            ({"timeout": 0}, "timeout"),
            ({"timeout": -1}, "timeout"),
            ({"name": "get-status"}, "name"),
            ({"tool_prefix": "my-svc"}, "tool_prefix"),
        ],
    )
    def test_rejects_an_invalid_setting(self, kwargs, match):
        with pytest.raises(ValueError, match=match):
            _build_toolset(**kwargs)

    def test_id_names_the_connection_and_tool(self):
        assert _build_toolset().id == "http-status_api-get_status"


class TestWithoutTheHttpProvider:
    def test_importing_the_module_raises_the_optional_feature_exception(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "airflow.providers.http.hooks.http", None)
        monkeypatch.delitem(sys.modules, "airflow.providers.common.ai.toolsets.http", raising=False)

        with pytest.raises(AirflowOptionalProviderFeatureException):
            importlib.import_module("airflow.providers.common.ai.toolsets.http")

    def test_the_name_on_the_toolsets_package_raises_the_optional_feature_exception(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "airflow.providers.http.hooks.http", None)
        monkeypatch.delitem(sys.modules, "airflow.providers.common.ai.toolsets.http", raising=False)

        with pytest.raises(AirflowOptionalProviderFeatureException):
            toolsets.HttpToolset
