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
A run started on one vendor is continued by another when a fallback chain fails over.

The primary and the target are both built by the hook from connections, and only the HTTP layer
is faked: ``httpx2`` for OpenAI, Anthropic, Google and Azure, ``botocore`` for Bedrock. The
assertions are on the request bodies the target vendor would receive.
"""

from __future__ import annotations

import base64
import json
import struct
import zlib
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass
from io import BytesIO
from unittest.mock import patch

import httpx2
import pytest
from pydantic_ai import Agent
from pydantic_ai.messages import ModelResponse, ThinkingPart

from airflow.models.connection import Connection
from airflow.providers.common.ai.durable.member_stamp import get_member_conn_id
from airflow.providers.common.ai.hooks.pydantic_ai import (
    PydanticAIAzureHook,
    PydanticAIBedrockHook,
    PydanticAIHook,
    PydanticAIVertexHook,
)

from unit.common.ai.hooks.test_pydantic_ai import _ConnRegistry

PRIMARY_HOST = "primary.invalid"
AZURE_HOST = "resource.openai.azure.com"
PROMPT = "Compare the weather in Paris and Tokyo."
FINAL_ANSWER = "Answered by the target."
THINKING = "I need the coordinates first."
SIGNATURE = "c2lnbmF0dXJlLWZyb20tYW50aHJvcGlj"
ENCRYPTED_REASONING = "ZW5jcnlwdGVkLXJlYXNvbmluZy1mcm9tLW9wZW5haQ=="

# The single call of the first turn, then the two parallel calls of the second.
TOOL_TURNS: list[list[tuple[str, dict]]] = [
    [("locate", {"city": "Paris", "options": {"precision": 2, "note": 'say "hi" \\ café'}})],
    [("forecast", {"city": "Paris", "days": [1, 2]}), ("forecast", {"city": "東京", "days": []})],
]


def build_locate_result(city: str, options: dict) -> dict:
    return {"city": city, "lat": 48.85, "note": options["note"], "tags": ["a", "b"], "exact": True}


def build_forecast_result(city: str, days: list[int]) -> str:
    return f"{city}: rain on days {days}"


EXPECTED_RESULTS = [
    [build_locate_result(**TOOL_TURNS[0][0][1])],
    [build_forecast_result(**args) for _, args in TOOL_TURNS[1]],
]


@dataclass
class Origin:
    """The vendor that starts the run."""

    sdk: str
    model: str
    host: str
    call_id_prefix: str

    def build_call_ids(self) -> list[list[str]]:
        return [
            [f"{self.call_id_prefix}{turn}{index}AbC9" for index in range(len(calls))]
            for turn, calls in enumerate(TOOL_TURNS)
        ]

    def build_tool_response(self, turn: int) -> dict:
        calls = list(zip(self.build_call_ids()[turn], TOOL_TURNS[turn]))
        if self.sdk == "openai":
            reasoning = [
                {"type": "reasoning", "id": "rs_0", "summary": [], "encrypted_content": ENCRYPTED_REASONING}
            ]
            return {
                "id": f"resp_{turn}",
                "object": "response",
                "created_at": 0,
                "model": "gpt-5",
                "status": "completed",
                "parallel_tool_calls": True,
                "tool_choice": "auto",
                "tools": [],
                "output": (reasoning if turn == 0 else [])
                + [
                    {
                        "type": "function_call",
                        "id": f"fc_{call_id}",
                        "call_id": call_id,
                        "name": name,
                        "arguments": json.dumps(args),
                        "status": "completed",
                    }
                    for call_id, (name, args) in calls
                ],
            }
        thinking = [{"type": "thinking", "thinking": THINKING, "signature": SIGNATURE}] if turn == 0 else []
        return {
            "id": f"msg_{turn}",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-5-5",
            "content": thinking
            + [
                {"type": "tool_use", "id": call_id, "name": name, "input": args}
                for call_id, (name, args) in calls
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }


ORIGINS = [
    pytest.param(Origin("openai", "openai:gpt-5", PRIMARY_HOST, "call_"), id="from-openai"),
    pytest.param(
        Origin("anthropic", "anthropic:claude-sonnet-5-5", PRIMARY_HOST, "toolu_"), id="from-anthropic"
    ),
]

# One turn of the history as a vendor receives it: the calls as (ID, name, arguments) and the
# results as (ID, content). Every parser below also checks how the vendor pairs the two.
Turn = tuple[list[tuple[str, str, dict]], list[tuple[str, object]]]


def parse_bedrock(body: dict) -> list[Turn]:
    messages = body["messages"]
    roles = [message["role"] for message in messages]
    assert roles == ["user", "assistant"] * (len(roles) // 2) + ["user"], "Converse roles must alternate"

    turns = []
    # Converse wants every result of an assistant turn in the user message right after it.
    for assistant, user in zip(messages[1::2], messages[2::2]):
        calls = [block["toolUse"] for block in assistant["content"] if "toolUse" in block]
        results = [block["toolResult"] for block in user["content"] if "toolResult" in block]
        assert [r["toolUseId"] for r in results] == [c["toolUseId"] for c in calls]
        assert all(r.get("status", "success") == "success" for r in results)
        contents = []
        for result in results:
            (block,) = result["content"]
            contents.append(block["json"] if "json" in block else _maybe_json(block["text"]))
        turns.append(
            (
                [(c["toolUseId"], c["name"], c["input"]) for c in calls],
                [(r["toolUseId"], content) for r, content in zip(results, contents)],
            )
        )
    return turns


def parse_gemini(body: dict) -> list[Turn]:
    contents = body["contents"]
    roles = [content["role"] for content in contents]
    assert roles == ["user", "model"] * (len(roles) // 2) + ["user"], "Gemini roles must alternate"

    turns = []
    # Gemini pairs by position and name: the responses follow their calls, in the same order.
    for model, user in zip(contents[1::2], contents[2::2]):
        call_parts = [part for part in model["parts"] if "functionCall" in part]
        calls = [part["functionCall"] for part in call_parts]
        responses = [part["functionResponse"] for part in user["parts"] if "functionResponse" in part]
        assert [(r["id"], r["name"]) for r in responses] == [(c["id"], c["name"]) for c in calls]
        # The first call of a turn is rejected without a thought signature.
        assert call_parts[0].get("thoughtSignature")
        turns.append(
            (
                [(c["id"], c["name"], c["args"]) for c in calls],
                [(r["id"], r["response"].get("return_value", r["response"])) for r in responses],
            )
        )
    return turns


def parse_azure_chat(body: dict) -> list[Turn]:
    messages = [m for m in body["messages"] if m["role"] not in ("system", "developer")]
    assert messages[0]["role"] == "user"

    turns = []
    index = 1
    while index < len(messages):
        assistant = messages[index]
        assert assistant["role"] == "assistant"
        calls = assistant["tool_calls"]
        # Each call needs its own ``tool`` message before anything else is said.
        results = messages[index + 1 : index + 1 + len(calls)]
        assert [(r["role"], r["tool_call_id"]) for r in results] == [("tool", c["id"]) for c in calls]
        assert all(c["type"] == "function" for c in calls)
        turns.append(
            (
                [(c["id"], c["function"]["name"], json.loads(c["function"]["arguments"])) for c in calls],
                [(r["tool_call_id"], _maybe_json(r["content"])) for r in results],
            )
        )
        index += 1 + len(calls)
    return turns


def parse_azure_responses(body: dict) -> list[Turn]:
    items = [item for item in body["input"] if item.get("type", "message") != "message"]
    # Anything else, a leaked ``reasoning`` item included, has no place between calls and results.
    assert {item["type"] for item in items} <= {"function_call", "function_call_output"}
    calls = [item for item in items if item["type"] == "function_call"]
    # Item IDs belong to the service that issued them; only ``call_id`` may cross over.
    assert all("id" not in call for call in calls)

    turns = []
    index = 0
    while index < len(items):
        turn_calls = []
        while index < len(items) and items[index]["type"] == "function_call":
            turn_calls.append(items[index])
            index += 1
        assert turn_calls, "a result without a call"
        results = items[index : index + len(turn_calls)]
        assert [(r["type"], r["call_id"]) for r in results] == [
            ("function_call_output", c["call_id"]) for c in turn_calls
        ]
        index += len(results)
        turns.append(
            (
                [(c["call_id"], c["name"], json.loads(c["arguments"])) for c in turn_calls],
                [(r["call_id"], _maybe_json(r["output"])) for r in results],
            )
        )
    return turns


def _maybe_json(text: str) -> object:
    # Only objects and arrays, so that a string result encoded twice stays visibly wrong.
    return json.loads(text) if text.startswith(("{", "[")) else text


@dataclass
class Target:
    """The vendor that takes the run over."""

    sdk: str
    hook_class: type[PydanticAIHook]
    conn_type: str
    model: str
    parse: Callable[[dict], list[Turn]]
    declared_tools: Callable[[dict], list[str]]
    response: dict
    password: str | None = None
    host: str | None = None
    extra: dict | None = None
    url_suffix: str = ""
    # Claude on Bedrock verifies the signatures the Anthropic API issues, so thinking goes back as is.
    keeps_anthropic_thinking: bool = False
    request_host: str | None = None


def get_bedrock_tool_names(body: dict) -> list[str]:
    return [tool["toolSpec"]["name"] for tool in body["toolConfig"]["tools"]]


def get_gemini_tool_names(body: dict) -> list[str]:
    return [declared["name"] for tool in body["tools"] for declared in tool["functionDeclarations"]]


def get_chat_tool_names(body: dict) -> list[str]:
    return [tool["function"]["name"] for tool in body["tools"]]


def get_responses_tool_names(body: dict) -> list[str]:
    return [tool["name"] for tool in body["tools"]]


BEDROCK_RESPONSE = {
    "output": {"message": {"role": "assistant", "content": [{"text": FINAL_ANSWER}]}},
    "stopReason": "end_turn",
    "usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
    "metrics": {"latencyMs": 1},
}
GEMINI_RESPONSE = {
    "candidates": [{"content": {"role": "model", "parts": [{"text": FINAL_ANSWER}]}, "finishReason": "STOP"}],
    "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
}
CHAT_RESPONSE = {
    "id": "chatcmpl-1",
    "object": "chat.completion",
    "created": 0,
    "model": "gpt-5",
    "choices": [
        {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": FINAL_ANSWER}}
    ],
}
RESPONSES_RESPONSE = {
    "id": "resp_target",
    "object": "response",
    "created_at": 0,
    "model": "gpt-5",
    "status": "completed",
    "parallel_tool_calls": True,
    "tool_choice": "auto",
    "tools": [],
    "output": [
        {
            "type": "message",
            "id": "msg_target",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": FINAL_ANSWER, "annotations": []}],
        }
    ],
}

_BEDROCK_EXTRA = {
    "region_name": "us-east-1",
    "aws_access_key_id": "test-key-id",
    "aws_secret_access_key": "test-secret",
}


def _build_bedrock_target(
    model_id: str, url_suffix: str, *, keeps_anthropic_thinking: bool = False
) -> Target:
    return Target(
        sdk="boto3",
        hook_class=PydanticAIBedrockHook,
        conn_type="pydanticai_bedrock",
        model=f"bedrock:{model_id}",
        parse=parse_bedrock,
        declared_tools=get_bedrock_tool_names,
        response=BEDROCK_RESPONSE,
        extra=_BEDROCK_EXTRA,
        url_suffix=url_suffix,
        keeps_anthropic_thinking=keeps_anthropic_thinking,
    )


def _build_azure_target(
    prefix: str,
    parse: Callable[[dict], list[Turn]],
    declared_tools: Callable[[dict], list[str]],
    response: dict,
    url_suffix: str,
) -> Target:
    return Target(
        sdk="openai",
        hook_class=PydanticAIAzureHook,
        conn_type="pydanticai_azure",
        model=f"{prefix}:gpt-5",
        parse=parse,
        declared_tools=declared_tools,
        response=response,
        password="test-key",
        host=f"https://{AZURE_HOST}/openai/v1",
        url_suffix=url_suffix,
        request_host=AZURE_HOST,
    )


TARGETS = [
    pytest.param(
        _build_bedrock_target(
            "us.anthropic.claude-sonnet-4-5-20250929-v1:0", "/converse-stream", keeps_anthropic_thinking=True
        ),
        id="to-bedrock-claude",
    ),
    pytest.param(_build_bedrock_target("us.amazon.nova-pro-v1:0", "/converse"), id="to-bedrock-nova"),
    pytest.param(
        Target(
            sdk="google.genai",
            hook_class=PydanticAIVertexHook,
            conn_type="pydanticai_vertex",
            model="google-cloud:gemini-2.5-flash",
            parse=parse_gemini,
            declared_tools=get_gemini_tool_names,
            response=GEMINI_RESPONSE,
            extra={"api_key": "test-key"},
            url_suffix=":generateContent",
        ),
        id="to-vertex-gemini",
    ),
    pytest.param(
        _build_azure_target(
            "azure", parse_azure_chat, get_chat_tool_names, CHAT_RESPONSE, "/chat/completions"
        ),
        id="to-azure-chat",
    ),
    pytest.param(
        _build_azure_target(
            "azure-responses",
            parse_azure_responses,
            get_responses_tool_names,
            RESPONSES_RESPONSE,
            "/responses",
        ),
        id="to-azure-responses",
    ),
]


def _render_anthropic_events(message: dict) -> bytes:
    """Render a Messages API response as the event stream the Anthropic model asks for."""
    events: list[dict] = [
        {"type": "message_start", "message": {**message, "content": [], "stop_reason": None}}
    ]
    for index, block in enumerate(message["content"]):
        if block["type"] == "thinking":
            start = {**block, "thinking": "", "signature": ""}
            deltas = [
                {"type": "thinking_delta", "thinking": block["thinking"]},
                {"type": "signature_delta", "signature": block["signature"]},
            ]
        else:
            start = {**block, "input": {}}
            deltas = [{"type": "input_json_delta", "partial_json": json.dumps(block["input"])}]
        events.append({"type": "content_block_start", "index": index, "content_block": start})
        events.extend({"type": "content_block_delta", "index": index, "delta": delta} for delta in deltas)
        events.append({"type": "content_block_stop", "index": index})
    events.append(
        {"type": "message_delta", "delta": {"stop_reason": message["stop_reason"]}, "usage": message["usage"]}
    )
    events.append({"type": "message_stop"})
    return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()


def _render_bedrock_events(response: dict) -> bytes:
    """Render a ``Converse`` response in the binary event stream of ``ConverseStream``."""
    (block,) = response["output"]["message"]["content"]
    events = [
        ("messageStart", {"role": "assistant"}),
        ("contentBlockDelta", {"contentBlockIndex": 0, "delta": block}),
        ("contentBlockStop", {"contentBlockIndex": 0}),
        ("messageStop", {"stopReason": response["stopReason"]}),
        ("metadata", {"usage": response["usage"], "metrics": response["metrics"]}),
    ]
    stream = b""
    for event_type, payload in events:
        headers = b""
        for name, value in ((":message-type", "event"), (":event-type", event_type)):
            # Name length, name, value type 7 (string), value length, value.
            headers += struct.pack("!B", len(name)) + name.encode()
            headers += struct.pack("!BH", 7, len(value)) + value.encode()
        body = json.dumps(payload).encode()
        prelude = struct.pack("!II", 16 + len(headers) + len(body), len(headers))
        message = prelude + struct.pack("!I", zlib.crc32(prelude)) + headers + body
        stream += message + struct.pack("!I", zlib.crc32(message))
    return stream


class FakeWire:
    """Stand in for every vendor's HTTP endpoint and keep what was sent to each."""

    def __init__(self, origin: Origin, target: Target) -> None:
        self.origin = origin
        self.target = target
        self.primary_requests: list[dict] = []
        self.target_requests: list[tuple[str, dict]] = []

    def _answer(self, host: str, url: str, body: bytes) -> tuple[int, dict]:
        if host == PRIMARY_HOST:
            turn = len(self.primary_requests)
            self.primary_requests.append(json.loads(body))
            if turn < len(TOOL_TURNS):
                return 200, self.origin.build_tool_response(turn)
            return 503, {"error": {"type": "overloaded_error", "message": "primary is down"}}
        self.target_requests.append((url, json.loads(body)))
        return 200, self.target.response

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        body = await request.aread()
        status, payload = self._answer(request.url.host, str(request.url), body)
        if status == 200 and request.url.host == PRIMARY_HOST and json.loads(body).get("stream"):
            return httpx2.Response(
                status,
                content=_render_anthropic_events(payload),
                headers={"content-type": "text/event-stream"},
            )
        # Without this the OpenAI and Anthropic SDKs sleep and retry the 503.
        return httpx2.Response(status, json=payload, headers={"x-should-retry": "false"})

    def send(self, request):
        from botocore.awsrequest import AWSResponse
        from urllib3 import HTTPResponse

        status, payload = self._answer("bedrock", request.url, request.body)
        if request.url.endswith("/converse-stream"):
            content, content_type = _render_bedrock_events(payload), "application/vnd.amazon.eventstream"
        else:
            content, content_type = json.dumps(payload).encode(), "application/json"
        raw = HTTPResponse(body=BytesIO(content), preload_content=False)
        return AWSResponse(request.url, status, {"content-type": content_type}, raw)


@pytest.fixture
def registry():
    reg = _ConnRegistry()
    with (
        patch.object(PydanticAIHook, "get_connection", new=reg.get_connection),
        patch.object(Connection, "get_hook", side_effect=reg.get_hook, autospec=True),
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai._get_registered_hooks",
            autospec=True,
            return_value=reg.hooks,
        ),
    ):
        yield reg


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("origin", ORIGINS)
def test_target_continues_a_run_the_primary_started(registry, monkeypatch, origin, target):
    pytest.importorskip(origin.sdk)
    pytest.importorskip(target.sdk)
    # A developer's own cloud settings must not change which endpoint or credentials are used.
    for name in (
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_CUSTOM_HEADERS",
        "AWS_BEARER_TOKEN_BEDROCK",
        "AWS_PROFILE",
        "GOOGLE_CLOUD_LOCATION",
        "GOOGLE_CLOUD_PROJECT",
        "OPENAI_API_VERSION",
    ):
        monkeypatch.delenv(name, raising=False)

    registry.add(
        "primary",
        password="test-key",
        host=f"https://{origin.host}",
        extra={"model": origin.model, "fallback_conn_ids": ["standby"]},
    )
    registry.add(
        "standby",
        conn_type=target.conn_type,
        hook_class=target.hook_class,
        password=target.password,
        host=target.host,
        extra={**(target.extra or {}), "model": target.model},
    )
    wire = FakeWire(origin, target)
    executed: list[tuple[str, dict]] = []

    def locate(city: str, options: dict) -> dict:
        executed.append(("locate", {"city": city, "options": options}))
        return build_locate_result(city, options)

    def forecast(city: str, days: list[int]) -> str:
        executed.append(("forecast", {"city": city, "days": days}))
        return build_forecast_result(city, days)

    async def handle_async_request(transport: httpx2.AsyncHTTPTransport, request: httpx2.Request):
        return await wire.handle_async_request(request)

    if target.sdk == "boto3":
        from botocore.httpsession import URLLib3Session

        bedrock_patch = patch.object(
            URLLib3Session, "send", autospec=True, side_effect=lambda _, request: wire.send(request)
        )
    else:
        bedrock_patch = nullcontext()

    with (
        patch.object(
            httpx2.AsyncHTTPTransport,
            "handle_async_request",
            autospec=True,
            side_effect=handle_async_request,
        ),
        bedrock_patch,
    ):
        model = PydanticAIHook(llm_conn_id="primary").get_conn()
        result = Agent(model, tools=[locate, forecast]).run_sync(PROMPT)

    assert result.output == FINAL_ANSWER
    assert get_member_conn_id(result.response) == "standby"
    # Parallel tools may finish in either order; each must still have run exactly once.
    expected_calls = [call for turn in TOOL_TURNS for call in turn]
    assert sorted(executed, key=repr) == sorted(expected_calls, key=repr)
    assert len(wire.primary_requests) == len(TOOL_TURNS) + 1

    ((url, body),) = wire.target_requests
    assert url.split("?")[0].endswith(target.url_suffix)
    if target.request_host:
        assert httpx2.URL(url).host == target.request_host
    assert sorted(target.declared_tools(body)) == ["forecast", "locate"]
    expected_turns = [
        (
            [(call_id, name, args) for call_id, (name, args) in zip(ids, calls)],
            list(zip(ids, results)),
        )
        for ids, calls, results in zip(origin.build_call_ids(), TOOL_TURNS, EXPECTED_RESULTS)
    ]
    assert target.parse(body) == expected_turns
    sent = json.dumps(body, ensure_ascii=False)
    # The history must hold the vendor's opaque reasoning, or its absence below proves nothing.
    opaque = SIGNATURE if origin.sdk == "anthropic" else ENCRYPTED_REASONING
    assert opaque in [
        part.signature
        for message in result.all_messages()
        if isinstance(message, ModelResponse)
        for part in message.parts
        if isinstance(part, ThinkingPart)
    ]
    assert PROMPT in sent
    if origin.sdk == "anthropic" and target.keeps_anthropic_thinking:
        assert body["messages"][1]["content"][0] == {
            "reasoningContent": {"reasoningText": {"text": THINKING, "signature": SIGNATURE}}
        }
    else:
        # A thinking signature or encrypted reasoning is only valid at the vendor that issued it.
        assert opaque not in sent
        assert base64.b64encode(opaque.encode()).decode() not in sent
        if origin.sdk == "anthropic":
            assert THINKING in sent
