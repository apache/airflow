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
import base64
import contextlib
import inspect
import json
import re
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest
from pydantic_ai import Agent, DeferredToolRequests
from pydantic_ai._run_context import RunContext
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import FunctionModel
from pydantic_core import ValidationError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.ai.toolsets.hook import (
    _BASE64_PARAM_NOTE,
    _DATETIME_PARAM_NOTE,
    _SERIALIZED_RETURN_NOTE,
    HookToolset,
    _extract_description,
    _introspect_signature,
    _parse_param_docs,
    _parse_return_doc,
)
from airflow.providers.common.ai.utils.tool_definition import (
    _SUPPORTS_RETURN_SCHEMA,
    serialize_for_llm,
)

from unit.common.ai.tool_parts import is_tool_result, is_tool_retry

if TYPE_CHECKING:
    from decimal import Decimal


class _FakeHook:
    """Fake hook for testing HookToolset introspection."""

    def list_keys(self, bucket: str, prefix: str | None = None) -> list[str]:
        """List object keys in a bucket.

        :param bucket: Name of the S3 bucket.
        :param prefix: Key prefix to filter by.
        """
        return [f"{prefix or ''}file1.txt", f"{prefix or ''}file2.txt"]

    def read_file(self, key: str) -> str:
        """Read a file from storage."""
        return f"contents of {key}"

    def no_docstring(self, x: int) -> int:
        return x * 2

    def request(
        self, endpoint: str | None = None, data: dict[str, object] | str | None = None, **kwargs: object
    ) -> dict[str, object]:
        return {"endpoint": endpoint, "data": data, **kwargs}

    def upload_bytes(self, data: bytes, key: str) -> str:
        """Upload raw bytes to storage.

        :param data: Content to store.
        :param key: Destination key.
        """
        return f"uploaded {len(data)} bytes to {key} (type={type(data).__name__})"

    def upload_optional_bytes(self, data: bytes | None = None) -> str:
        """Upload optional raw bytes to storage."""
        return f"data type={type(data).__name__}"

    def echo_bytes(self, data: bytes) -> bytes:
        """Return the bytes it is given."""
        return data

    def list_modified(self, since: datetime, until: datetime | None = None) -> str:
        """List objects modified in a period.

        :param since: Start of the period.
        """
        return f"since={since!r} until={until!r}"


class TestHookToolsetInit:
    def test_requires_non_empty_allowed_methods(self):
        with pytest.raises(ValueError, match="non-empty"):
            HookToolset(_FakeHook(), allowed_methods=[])

    def test_rejects_nonexistent_method(self):
        hook = _FakeHook()
        with pytest.raises(ValueError, match="has no method 'nonexistent'"):
            HookToolset(hook, allowed_methods=["nonexistent"])

    def test_rejects_non_callable_attribute(self):
        class HookWithAttr:
            data = [1, 2, 3]

        with pytest.raises(ValueError, match="not callable"):
            HookToolset(HookWithAttr(), allowed_methods=["data"])

    def test_id_includes_hook_class_name(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        assert "FakeHook" in ts.id


class _FakeConnHook(_FakeHook):
    """A hook that names its connection attribute, like every provider hook does."""

    conn_name_attr = "fake_conn_id"

    def __init__(self, fake_conn_id: str = "fake_default"):
        self.fake_conn_id = fake_conn_id


class TestHookToolsetConnId:
    def test_conn_id_is_read_from_the_hooks_conn_name_attr(self):
        ts = HookToolset(_FakeConnHook("warehouse"), allowed_methods=["list_keys"])

        assert ts.conn_id == "warehouse"
        assert ts.id == "hook-_FakeConnHook-warehouse"

    def test_a_hook_without_conn_name_attr_has_no_conn_id(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["list_keys"])

        assert ts.conn_id is None
        assert ts.id == "hook-_FakeHook"

    def test_setting_conn_id_copies_the_hook(self):
        """The hook in the Dag file is shared by every task instance that uses the toolset."""
        hook = _FakeConnHook("tenant_{{ customer }}")
        ts = HookToolset(hook, allowed_methods=["list_keys"])

        ts.conn_id = "tenant_acme"

        assert ts.conn_id == "tenant_acme"
        assert ts._hook is not hook
        assert hook.fake_conn_id == "tenant_{{ customer }}"

    def test_setting_conn_id_on_a_hook_without_one_raises(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["list_keys"])

        with pytest.raises(AttributeError, match="keeps no connection ID"):
            ts.conn_id = "x"

    def test_falls_back_to_conn_id_when_conn_name_attr_is_not_set(self):
        """WasbHook and KubernetesHook declare one attribute and keep the ID in ``conn_id``."""

        class _WasbShapedHook(_FakeHook):
            conn_name_attr = "wasb_conn_id"

            def __init__(self, wasb_conn_id: str):
                self.conn_id = wasb_conn_id

        ts = HookToolset(_WasbShapedHook("blob_{{ customer }}"), allowed_methods=["list_keys"])
        ts.conn_id = "blob_acme"

        assert ts.conn_id == "blob_acme"
        assert ts.id == "hook-_WasbShapedHook-blob_acme"


class TestHookToolsetGetTools:
    def test_returns_tools_for_allowed_methods(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys", "read_file"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        assert set(tools.keys()) == {"list_keys", "read_file"}

    def test_tool_definitions_have_correct_schemas(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        tool_def = tools["list_keys"].tool_def
        assert tool_def.name == "list_keys"
        assert "bucket" in tool_def.parameters_json_schema["properties"]
        assert "prefix" in tool_def.parameters_json_schema["properties"]
        assert "bucket" in tool_def.parameters_json_schema["required"]
        # prefix has a default, so it's not required
        assert "prefix" not in tool_def.parameters_json_schema.get("required", [])

    def test_tool_prefix(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"], tool_prefix="s3")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        assert "s3_list_keys" in tools

    @pytest.mark.parametrize("tool_prefix", ["my-hook", "1abc", "has space"])
    def test_tool_prefix_must_be_identifier(self, tool_prefix):
        with pytest.raises(ValueError, match="tool_prefix must be a valid Python identifier"):
            HookToolset(_FakeHook(), allowed_methods=["list_keys"], tool_prefix=tool_prefix)

    @pytest.mark.parametrize(
        ("tool_name_prefix", "expected"),
        [("s3_", "s3_list_keys"), ("s3", "s3list_keys")],
    )
    def test_tool_name_prefix_is_a_deprecated_alias_concatenated_as_given(self, tool_name_prefix, expected):
        hook = _FakeHook()
        with pytest.warns(AirflowProviderDeprecationWarning, match="tool_name_prefix"):
            ts = HookToolset(hook, allowed_methods=["list_keys"], tool_name_prefix=tool_name_prefix)
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        assert expected in tools

    def test_tool_name_prefix_warning_suggests_migrated_value(self):
        with pytest.warns(
            AirflowProviderDeprecationWarning,
            match=r"Use `tool_prefix='s3'` instead; HookToolset adds the '_' itself",
        ):
            HookToolset(_FakeHook(), allowed_methods=["list_keys"], tool_name_prefix="s3_")

    def test_tool_prefix_and_tool_name_prefix_that_agree_still_warn(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="tool_name_prefix"):
            HookToolset(_FakeHook(), allowed_methods=["list_keys"], tool_prefix="s3", tool_name_prefix="s3_")

    @pytest.mark.parametrize(
        ("tool_prefix", "tool_name_prefix"),
        [("a", "b_"), ("s3", "s3")],
    )
    def test_conflicting_prefixes_raise(self, tool_prefix, tool_name_prefix):
        with pytest.raises(ValueError, match="tool_prefix.*tool_name_prefix"):
            HookToolset(
                _FakeHook(),
                allowed_methods=["list_keys"],
                tool_prefix=tool_prefix,
                tool_name_prefix=tool_name_prefix,
            )

    def test_description_from_docstring(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        assert tools["list_keys"].tool_def.description == "List object keys in a bucket."

    def test_description_fallback_for_no_docstring(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["no_docstring"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        assert tools["no_docstring"].tool_def.description == "No docstring"

    def test_tools_are_sequential(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        assert tools["list_keys"].tool_def.sequential is True

    @pytest.mark.skipif(
        not _SUPPORTS_RETURN_SCHEMA, reason="pydantic-ai too old for ToolDefinition.return_schema"
    )
    def test_tools_declare_string_return_schema(self):
        # call_tool always returns a serialized string, so code mode should see `-> str`.
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        assert tools["list_keys"].tool_def.return_schema == {"type": "string"}

    def test_param_docs_enriched_in_schema(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        props = tools["list_keys"].tool_def.parameters_json_schema["properties"]
        assert "description" in props["bucket"]
        assert "S3 bucket" in props["bucket"]["description"]

    def test_bytes_params_ask_for_base64_in_their_description(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["upload_bytes"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        props = tools["upload_bytes"].tool_def.parameters_json_schema["properties"]
        assert props["data"] == {"type": "string", "description": f"Content to store. {_BASE64_PARAM_NOTE}"}
        assert props["key"] == {"type": "string", "description": "Destination key."}

    def test_base64_note_is_added_to_a_param_without_docs(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["upload_optional_bytes"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        props = tools["upload_optional_bytes"].tool_def.parameters_json_schema["properties"]
        assert props["data"] == {
            "anyOf": [{"type": "string"}, {"type": "null"}],
            "description": _BASE64_PARAM_NOTE,
        }

    def test_datetime_params_ask_for_iso_8601_with_an_offset(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["list_modified"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        props = tools["list_modified"].tool_def.parameters_json_schema["properties"]
        assert props["since"] == {
            "type": "string",
            "format": "date-time",
            "description": f"Start of the period. {_DATETIME_PARAM_NOTE}",
        }
        assert props["until"] == {
            "anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}],
            "description": _DATETIME_PARAM_NOTE,
        }


class TestHookToolsetArgsValidator:
    @pytest.fixture
    def list_keys_tool(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["list_keys"])
        return asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))["list_keys"]

    def test_enforces_method_signature(self, list_keys_tool):
        with pytest.raises(ValidationError, match="bucket"):
            list_keys_tool.args_validator.validate_python({"prefix": "data/"})

        assert list_keys_tool.args_validator.validate_python({"bucket": "my-bucket", "prefix": None}) == {
            "bucket": "my-bucket",
            "prefix": None,
        }

    def test_rejects_undeclared_args(self, list_keys_tool):
        with pytest.raises(ValidationError, match="bogus"):
            list_keys_tool.args_validator.validate_python({"bucket": "my-bucket", "bogus": 1})

    def test_preserves_kwargs_accepted_by_method(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["request"])
        tool = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))["request"]
        args = {"endpoint": None, "data": {"key": "value"}, "timeout": 10}
        assert tool.args_validator.validate_python(args) == args


class TestHookToolsetCallTool:
    def test_dispatches_to_hook_method(self):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        result = asyncio.run(
            ts.call_tool(
                "list_keys",
                {"bucket": "my-bucket", "prefix": "data/"},
                ctx=MagicMock(spec=RunContext),
                tool=tools["list_keys"],
            )
        )
        assert "data/file1.txt" in result

    @pytest.mark.parametrize(
        ("kwargs", "expected_warning"),
        [
            ({"tool_prefix": "storage"}, None),
            ({"tool_name_prefix": "storage_"}, AirflowProviderDeprecationWarning),
        ],
    )
    def test_dispatches_with_prefix(self, kwargs, expected_warning):
        hook = _FakeHook()
        with pytest.warns(expected_warning) if expected_warning else contextlib.nullcontext():
            ts = HookToolset(hook, allowed_methods=["read_file"], **kwargs)
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        result = asyncio.run(
            ts.call_tool(
                "storage_read_file",
                {"key": "test.txt"},
                ctx=MagicMock(spec=RunContext),
                tool=tools["storage_read_file"],
            )
        )
        assert result == "contents of test.txt"

    @pytest.mark.enable_redact
    def test_a_result_carrying_a_registered_secret_reaches_the_model_masked(self, registered_secret):
        hook = _FakeHook()
        ts = HookToolset(hook, allowed_methods=["read_file"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

        result = asyncio.run(
            ts.call_tool(
                "read_file",
                {"key": registered_secret},
                ctx=MagicMock(spec=RunContext),
                tool=tools["read_file"],
            )
        )

        assert result == "contents of ***"

    def test_the_hook_method_runs_off_the_event_loop_thread(self):
        calls: list[int] = []

        class _ThreadRecordingHook:
            def whoami(self) -> str:
                """Report the calling thread."""
                calls.append(threading.get_ident())
                return "ok"

        ts = HookToolset(_ThreadRecordingHook(), allowed_methods=["whoami"])

        async def call() -> int:
            tools = await ts.get_tools(ctx=MagicMock(spec=RunContext))
            await ts.call_tool("whoami", {}, ctx=MagicMock(spec=RunContext), tool=tools["whoami"])
            return threading.get_ident()

        loop_thread = asyncio.run(call())

        assert calls
        assert calls[0] != loop_thread


def _call_tool(method_name, tool_args):
    ts = HookToolset(_FakeHook(), allowed_methods=[method_name])
    ctx = MagicMock(spec=RunContext)
    tools = asyncio.run(ts.get_tools(ctx=ctx))
    return asyncio.run(ts.call_tool(method_name, tool_args, ctx=ctx, tool=tools[method_name]))


class TestHookToolsetBytes:
    @pytest.mark.parametrize(
        ("method_name", "tool_args", "expected"),
        [
            pytest.param(
                "upload_bytes",
                {"data": "aGVsbG8gd29ybGQ=", "key": "greeting.txt"},
                "uploaded 11 bytes to greeting.txt (type=bytes)",
                id="bytes",
            ),
            pytest.param("upload_optional_bytes", {"data": "aGk="}, "data type=bytes", id="optional-bytes"),
            pytest.param("upload_optional_bytes", {"data": None}, "data type=NoneType", id="explicit-null"),
            pytest.param("upload_optional_bytes", {}, "data type=NoneType", id="omitted"),
            pytest.param(
                "upload_bytes",
                {"data": "aGVs\nbG8=\n", "key": "k"},
                "uploaded 5 bytes to k (type=bytes)",
                id="line-wrapped",
            ),
        ],
    )
    def test_decodes_base64_for_bytes_params(self, method_name, tool_args, expected):
        assert _call_tool(method_name, tool_args) == expected

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("hello world", id="text"),
            pytest.param("abc", id="bad-padding"),
            # Decodes to b"hello" when characters outside the alphabet are discarded.
            pytest.param("aGVs*bG8=", id="outside-alphabet"),
        ],
    )
    def test_an_undecodable_value_asks_the_model_to_retry(self, value):
        with pytest.raises(ModelRetry, match="'data' must be base64-encoded"):
            _call_tool("upload_bytes", {"data": value, "key": "greeting.txt"})

    def test_binary_round_trips_byte_exact(self):
        payload = b"\x89PNG\r\n\x1a\n\xff\x00"

        result = _call_tool("echo_bytes", {"data": base64.b64encode(payload).decode("ascii")})

        assert base64.b64decode(json.loads(result)["base64"]) == payload

    def test_a_utf8_result_reaches_the_model_as_text(self):
        result = _call_tool("echo_bytes", {"data": base64.b64encode("naïve,1\n".encode()).decode("ascii")})

        assert result == "naïve,1\n"

    def test_a_pinned_bytes_argument_is_passed_as_given(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["upload_bytes"], pinned_arguments={"data": b"raw"})
        ctx = MagicMock(spec=RunContext)
        tools = asyncio.run(ts.get_tools(ctx=ctx))

        result = asyncio.run(ts.call_tool("upload_bytes", {"key": "k"}, ctx=ctx, tool=tools["upload_bytes"]))

        assert result == "uploaded 3 bytes to k (type=bytes)"


class TestHookToolsetDatetime:
    @pytest.mark.parametrize(
        ("tool_args", "expected_since", "expected_until"),
        [
            pytest.param(
                {"since": "2026-09-01T00:00:00Z"},
                datetime(2026, 9, 1, tzinfo=UTC),
                None,
                id="utc-z",
            ),
            pytest.param(
                {"since": "2026-09-01T05:30:00+05:30", "until": "2026-09-30T23:59:59+00:00"},
                datetime(2026, 9, 1, 5, 30, tzinfo=timezone(timedelta(hours=5, minutes=30))),
                datetime(2026, 9, 30, 23, 59, 59, tzinfo=UTC),
                id="offsets",
            ),
            pytest.param(
                {"since": "2026-09-01T00:00:00Z", "until": None},
                datetime(2026, 9, 1, tzinfo=UTC),
                None,
                id="explicit-null",
            ),
        ],
    )
    def test_parses_iso_8601_for_datetime_params(self, tool_args, expected_since, expected_until):
        assert _call_tool("list_modified", tool_args) == f"since={expected_since!r} until={expected_until!r}"

    @pytest.mark.parametrize(
        ("value", "reason"),
        [
            pytest.param("2026-09-01T00:00:00", "has no UTC offset", id="naive"),
            pytest.param("2026-09-01", "has no UTC offset", id="date-only"),
            pytest.param("last tuesday", "Invalid isoformat string", id="not-iso-8601"),
        ],
    )
    def test_a_value_without_an_offset_or_unparsable_asks_the_model_to_retry(self, value, reason):
        with pytest.raises(
            ModelRetry, match=f"'since' must be an ISO 8601 date-time with a UTC offset: .*{reason}"
        ):
            _call_tool("list_modified", {"since": value})


_ENCODED_ARG_CASES = [
    pytest.param(
        "upload_bytes",
        {"data": "hello world", "key": "k"},
        {"data": base64.b64encode(b"hello").decode(), "key": "k"},
        "'data' must be base64-encoded binary data",
        "uploaded 5 bytes to k (type=bytes)",
        id="bytes",
    ),
    pytest.param(
        "list_modified",
        {"since": "2026-09-01T00:00:00"},
        {"since": "2026-09-01T00:00:00Z"},
        "'since' must be an ISO 8601 date-time with a UTC offset",
        f"since={datetime(2026, 9, 1, tzinfo=UTC)!r} until=None",
        id="datetime",
    ),
]


class TestHookToolsetEncodedArgs:
    @pytest.mark.parametrize(("method_name", "bad", "good", "retry", "result"), _ENCODED_ARG_CASES)
    def test_a_bad_value_is_corrected_by_the_model_in_a_real_run(self, method_name, bad, good, retry, result):
        ts = HookToolset(_FakeHook(), allowed_methods=[method_name])
        attempts = iter([bad, good])

        def model(messages, info):
            retried = [p for m in messages for p in m.parts if is_tool_retry(p)]
            returned = [p for m in messages for p in m.parts if is_tool_result(p)]
            if returned:
                return ModelResponse(parts=[TextPart(f"{retried[0].content} | {returned[0].content}")])
            return ModelResponse(parts=[ToolCallPart(method_name, next(attempts), tool_call_id="c")])

        answer = Agent(FunctionModel(model), toolsets=[ts]).run_sync("go").output

        assert retry in answer
        assert answer.endswith(result)

    @pytest.mark.parametrize(("method_name", "bad", "good", "retry", "result"), _ENCODED_ARG_CASES)
    def test_an_approval_gate_is_never_asked_about_an_undecodable_value(
        self, method_name, bad, good, retry, result
    ):
        """A task instance can pause for approval only once, so the request must be one that can run."""
        ts = HookToolset(_FakeHook(), allowed_methods=[method_name])
        attempts = iter([bad, good])

        def model(messages, info):
            return ModelResponse(parts=[ToolCallPart(method_name, next(attempts), tool_call_id="c")])

        agent = Agent(
            FunctionModel(model), toolsets=[ts.approval_required()], output_type=[str, DeferredToolRequests]
        )
        output = agent.run_sync("go").output

        assert isinstance(output, DeferredToolRequests)
        assert [call.args for call in output.approvals] == [good]


def _takes_bytes(value: bytes): ...


def _takes_optional_bytes(value: bytes | None = None): ...


def _takes_bytes_or_str(value: bytes | str): ...


def _takes_list_of_bytes(value: list[bytes]): ...


def _takes_str(value: str): ...


def _takes_unannotated(value): ...


def _takes_datetime(value: datetime): ...


def _takes_optional_datetime(value: datetime | None = None): ...


def _takes_datetime_or_str(value: datetime | str): ...


def _takes_list_of_datetimes(value: list[datetime]): ...


class TestStringEncodedParamDetection:
    @pytest.mark.parametrize(
        ("func", "note"),
        [
            pytest.param(_takes_bytes, _BASE64_PARAM_NOTE, id="bytes"),
            pytest.param(_takes_optional_bytes, _BASE64_PARAM_NOTE, id="optional-bytes"),
            pytest.param(_takes_bytes_or_str, None, id="bytes-or-str"),
            pytest.param(_takes_list_of_bytes, None, id="list-of-bytes"),
            pytest.param(_takes_datetime, _DATETIME_PARAM_NOTE, id="datetime"),
            pytest.param(_takes_optional_datetime, _DATETIME_PARAM_NOTE, id="optional-datetime"),
            pytest.param(_takes_datetime_or_str, None, id="datetime-or-str"),
            pytest.param(_takes_list_of_datetimes, None, id="list-of-datetimes"),
            pytest.param(_takes_str, None, id="str"),
            pytest.param(_takes_unannotated, None, id="unannotated"),
        ],
    )
    def test_only_a_type_or_optional_type_is_decoded(self, func, note):
        hook = type("_Hook", (), {"method": staticmethod(func)})()
        ts = HookToolset(hook, allowed_methods=["method"])
        tools = asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))
        prop = tools["method"].tool_def.parameters_json_schema["properties"]["value"]
        encoding = _introspect_signature(func)[1].get("value")

        # A parameter described as encoded but never decoded would hand the hook the encoded text.
        assert prop.get("description") == note
        assert (encoding.note if encoding else None) == note
        assert ('"date-time"' in json.dumps(prop)) is (note == _DATETIME_PARAM_NOTE)

    def test_var_args_are_never_decoded(self):
        def fn(*chunks: bytes, **extra: bytes): ...

        schema, encoded_params = _introspect_signature(fn)

        assert encoded_params == {}
        assert schema["properties"] == {}

    def test_an_unresolvable_annotation_does_not_hide_the_other_params(self):
        # Like CloudKMSHook.encrypt, whose bytes parameters sit next to one annotated with a
        # TYPE_CHECKING-only import.
        def fn(data: bytes, precision: Decimal | None = None): ...

        schema, encoded_params = _introspect_signature(fn)

        assert encoded_params.keys() == {"data"}
        assert schema["properties"]["data"]["type"] == "string"

    def test_a_name_missing_from_an_imported_module_does_not_hide_the_other_params(self):
        def fn(data: bytes, other=None): ...

        # Raises AttributeError, not NameError, when evaluated: ``json`` is imported.
        fn.__annotations__["other"] = "json.NoSuchType | None"

        schema, encoded_params = _introspect_signature(fn)

        assert encoded_params.keys() == {"data"}
        assert schema["properties"]["other"] == {}


class TestBuildJsonSchemaFromSignature:
    def test_basic_types(self):
        def fn(name: str, count: int, rate: float, active: bool):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["properties"]["name"] == {"type": "string"}
        assert schema["properties"]["count"] == {"type": "integer"}
        assert schema["properties"]["rate"] == {"type": "number"}
        assert schema["properties"]["active"] == {"type": "boolean"}
        assert set(schema["required"]) == {"name", "count", "rate", "active"}

    def test_optional_params_accept_null(self):
        def fn(name: str, prefix: str | None = None):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["required"] == ["name"]
        assert schema["properties"]["prefix"] == {"anyOf": [{"type": "string"}, {"type": "null"}]}

    def test_union_types(self):
        def fn(data: dict[str, object] | str):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["properties"]["data"] == {"anyOf": [{"type": "object"}, {"type": "string"}]}

    def test_list_type(self):
        def fn(items: list[str]):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["properties"]["items"] == {"type": "array", "items": {"type": "string"}}

    def test_no_annotation_is_untyped(self):
        def fn(x):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["properties"]["x"] == {}

    def test_kwargs_allow_additional_properties(self):
        def fn(x: int, **kwargs):
            pass

        schema, _ = _introspect_signature(fn)
        assert schema["additionalProperties"] is True

    def test_skips_self_and_cls(self):
        class Foo:
            def method(self, x: int):
                pass

        schema, _ = _introspect_signature(Foo().method)
        assert "self" not in schema["properties"]

    def test_skips_var_args(self):
        def fn(x: int, *args, **kwargs):
            pass

        schema, _ = _introspect_signature(fn)
        assert set(schema["properties"].keys()) == {"x"}


class TestExtractDescription:
    def test_first_paragraph(self):
        def fn():
            """First paragraph.

            Second paragraph with details.
            """

        assert _extract_description(fn, inspect.getdoc(fn) or "") == "First paragraph."

    def test_multiline_first_paragraph(self):
        def fn():
            """First line of
            the first paragraph.

            Second paragraph.
            """

        assert _extract_description(fn, inspect.getdoc(fn) or "") == "First line of the first paragraph."

    def test_no_docstring_uses_method_name(self):
        def some_method():
            pass

        assert _extract_description(some_method, inspect.getdoc(some_method) or "") == "Some method"

    @pytest.mark.parametrize(
        ("docstring", "expected"),
        [
            pytest.param(
                ":class:`Foo` URI of the thing.\n\n:return: x",
                ":class:`Foo` URI of the thing.",
                id="rst_role",
            ),
            pytest.param(":param x: An x.\n:return: y", "Fn", id="field_first_falls_back_to_name"),
        ],
    )
    def test_a_sphinx_field_ends_the_summary_but_a_role_does_not(self, docstring, expected):
        def fn():
            pass

        fn.__doc__ = docstring
        assert _extract_description(fn, inspect.getdoc(fn) or "") == expected


class TestParseParamDocs:
    def test_sphinx_style(self):
        docstring = """Do something.

        :param name: The name of the thing.
        :param count: How many items.
        """
        result = _parse_param_docs(docstring)
        assert result["name"] == "The name of the thing."
        assert result["count"] == "How many items."

    def test_sphinx_last_param_stops_at_dedented_text(self):
        # Shaped like S3Hook.list_keys, whose example block followed apply_wildcard into its description.
        docstring = """List keys.

        :param prefix: a key prefix
        :param apply_wildcard: whether to treat '*' as a wildcard.

        **Example**: Returns the matching keys:

        .. code-block:: python

            hook.list_keys(prefix="data/*", apply_wildcard=True)

        :return: a list of matched keys
        """
        result = _parse_param_docs(docstring)
        assert result == {"prefix": "a key prefix", "apply_wildcard": "whether to treat '*' as a wildcard."}

    def test_sphinx_continuation_line_starting_with_a_role(self):
        # Shaped like BigQueryHook.create_routine, whose description was cut off at "Either a".
        docstring = """Create a routine.

        :param routine: The routine to create. Either a
            :class:`~google.cloud.bigquery.routine.Routine` instance or a dict.
        :param routine_id: The routine identifier.
        """
        result = _parse_param_docs(docstring)
        assert result["routine"] == (
            "The routine to create. Either a :class:`~google.cloud.bigquery.routine.Routine` instance or a dict."
        )
        assert result["routine_id"] == "The routine identifier."

    def test_sphinx_description_continues_after_a_blank_line(self):
        # Shaped like S3Hook.copy_object, whose source_bucket_key has an indented second paragraph.
        docstring = """Copy an object.

        :param source_bucket_key: The key of the source object.

            It can be either full s3:// style url or relative path from root level.
        :param dest_bucket_key: The key of the object to copy to.
        """
        assert _parse_param_docs(docstring) == {
            "source_bucket_key": (
                "The key of the source object. "
                "It can be either full s3:// style url or relative path from root level."
            ),
            "dest_bucket_key": "The key of the object to copy to.",
        }

    def test_sphinx_param_without_description_is_left_out(self):
        # Shaped like GKEHook._append_label, whose val was described as ":return: The cluster proto ...".
        docstring = """Append a label.

        :param key: The key label
        :param val:
        :return: The cluster proto updated with new label
        """
        assert _parse_param_docs(docstring) == {"key": "The key label"}

    def test_empty_sphinx_param_does_not_hide_google_args(self):
        docstring = """Read records.

        Args:
            path: Path to read.

        :param undocumented:
        """
        assert _parse_param_docs(docstring) == {"path": "Path to read."}

    def test_google_style(self):
        docstring = """Do something.

        Args:
            name: The name of the thing.
            count: How many items.
        """
        result = _parse_param_docs(docstring)
        assert result["name"] == "The name of the thing."
        assert result["count"] == "How many items."


class TestSerializeForLlm:
    def test_string_passthrough(self):
        assert serialize_for_llm("hello") == "hello"

    def test_none_returns_null(self):
        assert serialize_for_llm(None) == "null"

    def test_dict_to_json(self):
        result = serialize_for_llm({"key": "value"})
        assert result == '{"key": "value"}'

    def test_list_to_json(self):
        result = serialize_for_llm([1, 2, 3])
        assert result == "[1, 2, 3]"

    def test_non_serializable_falls_back_to_str(self):
        obj = object()
        result = serialize_for_llm(obj)
        assert "object" in result

    def test_utf8_bytes_are_returned_as_text(self):
        assert serialize_for_llm("café".encode()) == "café"

    @pytest.mark.enable_redact
    def test_utf8_bytes_are_masked(self, registered_secret):
        assert serialize_for_llm(f"password={registered_secret}".encode()) == "password=***"

    def test_non_utf8_bytes_are_returned_as_base64(self):
        assert json.loads(serialize_for_llm(b"\x89PNG\xff")) == {"base64": "iVBOR/8="}

    @pytest.mark.enable_redact
    def test_non_utf8_bytes_are_masked_before_encoding(self, registered_secret):
        payload = b"\xff" + registered_secret.encode()

        encoded = json.loads(serialize_for_llm(payload))["base64"]

        assert base64.b64decode(encoded) == b"\xff***"


class _RecordingKwargsHook:
    """Records its calls; ``list_keys`` takes **kwargs, so validation alone would let extra names in."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None, dict[str, object]]] = []

    def list_keys(self, bucket: str, prefix: str | None = None, **kwargs: object) -> list[str]:
        """List object keys in a bucket."""
        self.calls.append((bucket, prefix, kwargs))
        return [f"{bucket}/{prefix}"]

    def copy(self, bucket: str, key: str, tags: dict[str, str] | None = None) -> str:
        """Copy an object, adding a tag as a side effect."""
        self.calls.append((bucket, key, {"tags": dict(tags or {})}))
        if tags is not None:
            tags["copied"] = "yes"
        return key


class _RecordingHook:
    """Records the arguments its method receives."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None]] = []

    def list_keys(self, bucket: str, prefix: str | None = None) -> list[str]:
        """
        List object keys in a bucket.

        :param bucket: Name of the bucket.
        :param prefix: Key prefix to filter by.
        """
        self.calls.append((bucket, prefix))
        return [f"{bucket}/{prefix}"]


class TestHookToolsetPinnedArguments:
    @staticmethod
    def _tools(ts: HookToolset) -> dict:
        return asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

    def test_a_pinned_argument_is_left_out_of_the_schema(self):
        ts = HookToolset(_FakeHook(), allowed_methods=["list_keys"], pinned_arguments={"bucket": "reports"})

        schema = self._tools(ts)["list_keys"].tool_def.parameters_json_schema

        assert "bucket" not in schema["properties"]
        assert "required" not in schema
        assert "prefix" in schema["properties"]

    def test_the_pinned_value_is_passed_on_every_call(self):
        hook = _RecordingHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"], pinned_arguments={"bucket": "reports"})
        tools = self._tools(ts)

        asyncio.run(
            ts.call_tool(
                "list_keys", {"prefix": "2026/"}, ctx=MagicMock(spec=RunContext), tool=tools["list_keys"]
            )
        )

        assert hook.calls == [("reports", "2026/")]

    @pytest.mark.parametrize(
        ("method", "missing"),
        [
            pytest.param("read_file", "read_file() does not take bucket", id="another_name"),
            pytest.param("request", "request() does not take bucket", id="kwargs_only"),
        ],
    )
    def test_every_allowed_method_has_to_take_the_pin_by_name(self, method, missing):
        """A method that does not would let the model choose the value through it."""
        with pytest.raises(ValueError, match=re.escape(missing)):
            HookToolset(_FakeHook(), allowed_methods=["list_keys", method], pinned_arguments={"bucket": "x"})

    def test_a_pin_on_a_catch_all_parameter_is_rejected(self):
        with pytest.raises(ValueError, match=r"request\(\) does not take kwargs"):
            HookToolset(_FakeHook(), allowed_methods=["request"], pinned_arguments={"kwargs": {"b": "x"}})

    def test_methods_that_all_take_the_pin_by_name_are_accepted(self):
        ts = HookToolset(
            _RecordingKwargsHook(), allowed_methods=["copy", "list_keys"], pinned_arguments={"bucket": "x"}
        )

        assert set(self._tools(ts)) == {"copy", "list_keys"}

    @pytest.mark.parametrize(
        ("hook_cls", "expected_call"),
        [
            pytest.param(_RecordingHook, ("reports", "x"), id="named_parameters"),
            pytest.param(_RecordingKwargsHook, ("reports", "x", {}), id="also_kwargs"),
        ],
    )
    def test_the_model_cannot_override_it_in_a_real_run(self, hook_cls, expected_call):
        """The model is told the argument is fixed, whether or not the method also takes **kwargs."""
        hook = hook_cls()
        ts = HookToolset(hook, allowed_methods=["list_keys"], pinned_arguments={"bucket": "reports"})
        attempts = iter([{"bucket": "payroll", "prefix": "x"}, {"prefix": "x"}])

        def model(messages, info):
            retried = [p for m in messages for p in m.parts if is_tool_retry(p)]
            returned = [p for m in messages for p in m.parts if is_tool_result(p)]
            if returned:
                return ModelResponse(parts=[TextPart(str(retried[0].content))])
            return ModelResponse(parts=[ToolCallPart("list_keys", next(attempts), tool_call_id="c")])

        answer = Agent(FunctionModel(model), toolsets=[ts]).run_sync("list").output

        assert "bucket is fixed for this tool" in answer
        assert hook.calls == [expected_call]

    def test_an_approval_gate_is_never_asked_about_a_pinned_argument(self):
        """The refusal happens during validation, before an approval gate sees the call."""
        ts = HookToolset(
            _RecordingHook(), allowed_methods=["list_keys"], pinned_arguments={"bucket": "reports"}
        )
        attempts = iter([{"bucket": "payroll", "prefix": "x"}, {"prefix": "x"}])

        def model(messages, info):
            return ModelResponse(parts=[ToolCallPart("list_keys", next(attempts), tool_call_id="c")])

        agent = Agent(
            FunctionModel(model),
            toolsets=[ts.approval_required()],
            output_type=[str, DeferredToolRequests],
        )
        output = agent.run_sync("list").output

        assert isinstance(output, DeferredToolRequests)
        assert [call.args for call in output.approvals] == [{"prefix": "x"}]

    def test_a_method_that_modifies_its_argument_cannot_change_the_pin(self):
        hook = _RecordingKwargsHook()
        ts = HookToolset(
            hook, allowed_methods=["copy"], pinned_arguments={"bucket": "reports", "tags": {"a": "1"}}
        )
        tools = self._tools(ts)
        ctx = MagicMock(spec=RunContext)

        for _ in range(2):
            asyncio.run(ts.call_tool("copy", {"key": "k"}, ctx=ctx, tool=tools["copy"]))

        assert [call[2]["tags"] for call in hook.calls] == [{"a": "1"}, {"a": "1"}]


class TestReturnDescription:
    @pytest.mark.parametrize(
        ("docstring", "expected"),
        [
            pytest.param(
                "Do it.\n\n:param x: An x.\n:return: the content of the key\n",
                "the content of the key",
                id="sphinx_return",
            ),
            pytest.param("Do it.\n\n:returns: the keys\n", "the keys", id="sphinx_returns"),
            pytest.param(
                "Do it.\n\n:return: the whole object,\n    decoded as UTF-8.\n\nExample:\n    x = 1\n",
                "the whole object, decoded as UTF-8.",
                id="sphinx_continuation_stops_at_dedented_text",
            ),
            pytest.param(
                "Do it.\n\nArgs:\n    x: An x.\n\nReturns:\n    The matched keys,\n    newest first.\n",
                "The matched keys, newest first.",
                id="google",
            ),
            pytest.param(
                "Do it.\n\nReturns:\n    The keys.\n\nRaises:\n    ValueError: When empty.\n",
                "The keys.",
                id="google_stops_before_raises",
            ),
            pytest.param(
                "Do it.\n\n:return: the first part.\n\n    The second part.\n\n:raises ValueError: Never.\n",
                "the first part. The second part.",
                id="sphinx_blank_line_inside_description",
            ),
            pytest.param("Do it.\n\n:param x: An x.\n", "", id="no_return_field"),
            pytest.param("", "", id="empty"),
        ],
    )
    def test_parse_return_doc(self, docstring, expected):
        assert _parse_return_doc(docstring) == expected

    @staticmethod
    def _get_description(hook, method):
        ts = HookToolset(hook, allowed_methods=[method])
        return asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))[method].tool_def.description

    def test_the_return_description_follows_the_summary(self):
        class Hook:
            def read_key(self, key: str) -> str:
                """
                Read a key from S3.

                :param key: S3 key.
                :return: the content of the key
                """
                return key

        assert self._get_description(Hook(), "read_key") == (
            "<summary>Read a key from S3.</summary>\n"
            "<returns>\n<description>the content of the key "
            f"{_SERIALIZED_RETURN_NOTE}</description>\n</returns>"
        )

    def test_a_return_field_directly_after_the_summary_is_not_repeated(self):
        class Hook:
            def read_key(self, key: str) -> str:
                """Read a key.
                :return: the content
                """
                return key

        description = self._get_description(Hook(), "read_key")
        assert description.startswith("<summary>Read a key.</summary>")
        assert description.count("the content") == 1

    def test_an_override_without_a_docstring_keeps_the_parent_return_text(self):
        class Parent:
            def get_uri(self) -> str:
                """
                Get the URI.

                :return: the extracted uri.
                """
                return ""

        class Child(Parent):
            def get_uri(self) -> str:
                return ""

        assert "the extracted uri." in self._get_description(Child(), "get_uri")


class _CallableHook:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def list_keys(
        self, bucket: str, object_filter: Callable[[list[str]], list[str]] | None = None
    ) -> list[str]:
        """List keys."""
        self.calls.append((bucket, object_filter))
        return ["a"]

    def read(self, key: str, parser: Callable[[str], object] | str | None = None) -> str:
        """Read a key."""
        return key

    def run(self, sql: str, handler: Callable[[object], object]) -> str:
        """Run SQL."""
        self.calls.append((sql, handler))
        return "ok"


class TestHookToolsetCallableParameters:
    @staticmethod
    def _tools(ts: HookToolset) -> dict:
        return asyncio.run(ts.get_tools(ctx=MagicMock(spec=RunContext)))

    def test_an_optional_callable_is_left_out_and_refused_if_sent(self):
        hook = _CallableHook()
        ts = HookToolset(hook, allowed_methods=["list_keys"])
        tool = self._tools(ts)["list_keys"]

        assert set(tool.tool_def.parameters_json_schema["properties"]) == {"bucket"}
        with pytest.raises(ModelRetry, match="object_filter cannot be supplied by the model"):
            asyncio.run(
                ts.call_tool(
                    "list_keys",
                    {"bucket": "b", "object_filter": "newest first"},
                    ctx=MagicMock(spec=RunContext),
                    tool=tool,
                )
            )
        assert hook.calls == []

    def test_an_approval_gate_is_never_asked_about_a_callable_argument(self):
        """The refusal happens during validation, before an approval gate sees the call."""
        ts = HookToolset(_CallableHook(), allowed_methods=["list_keys"])
        attempts = iter([{"bucket": "b", "object_filter": "newest first"}, {"bucket": "b"}])

        def model(messages, info):
            return ModelResponse(parts=[ToolCallPart("list_keys", next(attempts), tool_call_id="c")])

        agent = Agent(
            FunctionModel(model),
            toolsets=[ts.approval_required()],
            output_type=[str, DeferredToolRequests],
        )
        output = agent.run_sync("list").output

        assert isinstance(output, DeferredToolRequests)
        assert [call.args for call in output.approvals] == [{"bucket": "b"}]

    def test_a_callable_that_may_also_be_a_string_is_still_offered(self):
        ts = HookToolset(_CallableHook(), allowed_methods=["read"])

        assert "parser" in self._tools(ts)["read"].tool_def.parameters_json_schema["properties"]

    def test_a_required_callable_raises_when_the_toolset_is_built(self):
        with pytest.raises(ValueError, match=r"_CallableHook.run\(\) requires handler"):
            HookToolset(_CallableHook(), allowed_methods=["run"])

    def test_a_pinned_required_callable_is_passed_as_written(self):
        hook = _CallableHook()

        def handler(result):
            return result

        ts = HookToolset(hook, allowed_methods=["run"], pinned_arguments={"handler": handler})
        tool = self._tools(ts)["run"]

        assert set(tool.tool_def.parameters_json_schema["properties"]) == {"sql"}
        asyncio.run(ts.call_tool("run", {"sql": "select 1"}, ctx=MagicMock(spec=RunContext), tool=tool))
        assert hook.calls == [("select 1", handler)]
