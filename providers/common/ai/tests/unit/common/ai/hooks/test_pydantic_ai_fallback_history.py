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

The hook builds the primary and the target from connections. Connection lookup and the HTTP layer
are faked, the latter through ``httpx2`` for OpenAI, Anthropic, Google and Azure and ``botocore``
for Bedrock. The assertions are on the request bodies the target vendor would receive.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass
from io import BytesIO
from unittest.mock import patch

import httpx2
import pytest
from pydantic_ai import Agent
from pydantic_ai.messages import ModelResponse, ThinkingPart
from pydantic_ai.models.fallback import FallbackModel

from airflow.providers.common.ai.durable.member_stamp import get_member_conn_id
from airflow.providers.common.ai.hooks.pydantic_ai import (
    PydanticAIAzureHook,
    PydanticAIBedrockHook,
    PydanticAIHook,
    PydanticAIVertexHook,
)

PRIMARY_HOST = "primary.invalid"
ANTHROPIC_HOST = "anthropic.invalid"
AZURE_HOST = "resource.openai.azure.com"
INSTRUCTIONS = "Look the cities up before answering."
ASSISTANT_TEXT = "Let me locate Paris first."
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
    # Whether OpenAI returns a readable summary next to its encrypted reasoning.
    has_reasoning_summary: bool = False

    def build_call_ids(self) -> list[list[str]]:
        return [
            [f"{self.call_id_prefix}{turn}{index}AbC9" for index in range(len(calls))]
            for turn, calls in enumerate(TOOL_TURNS)
        ]

    def build_tool_response(self, turn: int) -> dict:
        calls = list(zip(self.build_call_ids()[turn], TOOL_TURNS[turn]))
        if self.sdk == "openai":
            summary = [{"type": "summary_text", "text": THINKING}] if self.has_reasoning_summary else []
            preamble = [
                {
                    "type": "reasoning",
                    "id": "rs_0",
                    "summary": summary,
                    "encrypted_content": ENCRYPTED_REASONING,
                },
                {
                    "type": "message",
                    "id": "msg_0",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": ASSISTANT_TEXT, "annotations": []}],
                },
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
                "output": (preamble if turn == 0 else [])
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
        preamble = [
            {"type": "thinking", "thinking": THINKING, "signature": SIGNATURE},
            {"type": "text", "text": ASSISTANT_TEXT},
        ]
        return {
            "id": f"msg_{turn}",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-5-5",
            "content": (preamble if turn == 0 else [])
            + [
                {"type": "tool_use", "id": call_id, "name": name, "input": args}
                for call_id, (name, args) in calls
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }


ORIGINS = {
    "from-openai": Origin("openai", "openai:gpt-5", PRIMARY_HOST, "call_"),
    "from-openai-with-summary": Origin(
        "openai", "openai:gpt-5", PRIMARY_HOST, "call_", has_reasoning_summary=True
    ),
    "from-anthropic": Origin("anthropic", "anthropic:claude-sonnet-5-5", PRIMARY_HOST, "toolu_"),
}

# One turn of the history as a vendor receives it: the assistant text, the calls as
# (ID, name, arguments) and the results as (ID, content). Every parser below also checks how the
# vendor pairs calls and results.
Turn = tuple[list[str], list[tuple[str, str, dict]], list[tuple[str, object]]]


def parse_bedrock(body: dict) -> list[Turn]:
    messages = body["messages"]
    roles = [message["role"] for message in messages]
    assert roles == ["user", "assistant"] * (len(roles) // 2) + ["user"], "Converse roles must alternate"
    assert [block.get("text") for block in messages[0]["content"]] == [PROMPT]
    # The later user turns carry tool results and nothing else.
    assert all("toolResult" in block for user in messages[2::2] for block in user["content"])

    turns = []
    # Converse wants every result of an assistant turn in the user message right after it.
    for assistant, user in zip(messages[1::2], messages[2::2]):
        assert all("text" in block or "toolUse" in block for block in assistant["content"])
        is_call = ["toolUse" in block for block in assistant["content"]]
        assert is_call == sorted(is_call), "calls must follow the text"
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
                [block["text"] for block in assistant["content"] if "text" in block],
                [(c["toolUseId"], c["name"], c["input"]) for c in calls],
                [(r["toolUseId"], content) for r, content in zip(results, contents)],
            )
        )
    return turns


def parse_anthropic(body: dict) -> list[Turn]:
    messages = body["messages"]
    roles = [message["role"] for message in messages]
    assert roles == ["user", "assistant"] * (len(roles) // 2) + ["user"], "Messages roles must alternate"
    assert [block.get("text") for block in messages[0]["content"]] == [PROMPT]
    assert all(block["type"] == "tool_result" for user in messages[2::2] for block in user["content"])

    turns = []
    for assistant, user in zip(messages[1::2], messages[2::2]):
        assert {block["type"] for block in assistant["content"]} <= {"text", "tool_use"}
        is_call = [block["type"] == "tool_use" for block in assistant["content"]]
        assert is_call == sorted(is_call), "calls must follow the text"
        calls = [block for block in assistant["content"] if block["type"] == "tool_use"]
        results = [block for block in user["content"] if block["type"] == "tool_result"]
        assert [r["tool_use_id"] for r in results] == [c["id"] for c in calls]
        assert not any(r.get("is_error") for r in results)
        contents = []
        for result in results:
            content = result["content"]
            if isinstance(content, list):
                (block,) = content
                content = block["text"]
            contents.append(_maybe_json(content))
        turns.append(
            (
                [block["text"] for block in assistant["content"] if block["type"] == "text"],
                [(c["id"], c["name"], c["input"]) for c in calls],
                [(r["tool_use_id"], content) for r, content in zip(results, contents)],
            )
        )
    return turns


def parse_gemini(body: dict) -> list[Turn]:
    contents = body["contents"]
    roles = [content["role"] for content in contents]
    assert roles == ["user", "model"] * (len(roles) // 2) + ["user"], "Gemini roles must alternate"
    assert [part.get("text") for part in contents[0]["parts"]] == [PROMPT]
    assert all("functionResponse" in part for user in contents[2::2] for part in user["parts"])

    turns = []
    # Gemini pairs by position and name: the responses follow their calls, in the same order.
    for model, user in zip(contents[1::2], contents[2::2]):
        assert all("text" in part or "functionCall" in part for part in model["parts"])
        # Gemini takes thinking as a thought part, so it needs no marks in the text.
        assert not any("<think>" in part.get("text", "") for part in model["parts"])
        is_call = ["functionCall" in part for part in model["parts"]]
        assert is_call == sorted(is_call), "calls must follow the text"
        call_parts = [part for part in model["parts"] if "functionCall" in part]
        calls = [part["functionCall"] for part in call_parts]
        responses = [part["functionResponse"] for part in user["parts"] if "functionResponse" in part]
        assert [(r["id"], r["name"]) for r in responses] == [(c["id"], c["name"]) for c in calls]
        # The first call of a turn is rejected without a thought signature.
        # A call that Gemini did not make has no signature of its own, so the documented
        # placeholder goes in its place.
        signature = base64.urlsafe_b64decode(call_parts[0]["thoughtSignature"])
        assert signature == b"skip_thought_signature_validator"
        turns.append(
            (
                [
                    build_thinking_text(part["text"]) if part.get("thought") else part["text"]
                    for part in model["parts"]
                    if "text" in part
                ],
                [(c["id"], c["name"], c["args"]) for c in calls],
                [(r["id"], r["response"].get("return_value", r["response"])) for r in responses],
            )
        )
    return turns


def parse_azure_chat(body: dict) -> list[Turn]:
    instructions, *messages = body["messages"]
    assert instructions["role"] in ("system", "developer")
    assert messages[0]["role"] == "user"
    assert messages[0]["content"] == PROMPT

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
                [assistant["content"]] if assistant.get("content") else [],
                [(c["id"], c["function"]["name"], json.loads(c["function"]["arguments"])) for c in calls],
                [(r["tool_call_id"], _maybe_json(r["content"])) for r in results],
            )
        )
        index += 1 + len(calls)
    return turns


def parse_azure_responses(body: dict) -> list[Turn]:
    types = [item.get("type", "message") for item in body["input"]]
    first_call = types.index("function_call")
    # Only the prompt and the assistant text lead up to the first call. From there on nothing else,
    # a message or a leaked ``reasoning`` item included, has a place between calls and results.
    assert set(types[:first_call]) == {"message"}
    roles = [item["role"] for item in body["input"][:first_call]]
    assert roles == ["user"] + ["assistant"] * (len(roles) - 1)
    assert set(types[first_call:]) <= {"function_call", "function_call_output"}
    # Item IDs belong to the service that issued them; only ``call_id`` may cross over.
    assert all("id" not in item for item in body["input"])
    assert [item["content"] for item in body["input"][:first_call] if item.get("role") == "user"] == [PROMPT]
    items = body["input"][first_call:]
    texts = []
    for item in body["input"][1:first_call]:
        content = item["content"]
        texts += [content] if isinstance(content, str) else [block["text"] for block in content]

    turns: list[Turn] = []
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
                [] if turns else texts,
                [(c["call_id"], c["name"], json.loads(c["arguments"])) for c in turn_calls],
                [(r["call_id"], _maybe_json(r["output"])) for r in results],
            )
        )
    return turns


def _maybe_json(text: str) -> object:
    # Only objects and arrays, so that a string result encoded twice stays visibly wrong.
    return json.loads(text) if text.startswith(("{", "[")) else text


def build_thinking_text(thinking: str) -> str:
    # How pydantic-ai marks thinking for a vendor that can only take it as text.
    return f"<think>\n{thinking}\n</think>"


def pop_bedrock_user_thinking(body: dict) -> str:
    return body["messages"][0]["content"].pop(1)["text"]


def pop_anthropic_user_thinking(body: dict) -> str:
    message = body["messages"].pop(1)
    assert message["role"] == "user"
    (block,) = message["content"]
    return block["text"]


@dataclass
class Target:
    """The vendor that takes the run over."""

    sdk: str
    hook_class: type[PydanticAIHook]
    conn_type: str
    model: str
    parse: Callable[[dict], list[Turn]]
    declared_tools: Callable[[dict], list[str]]
    instructions: Callable[[dict], list[str]]
    response: dict
    password: str | None = None
    host: str | None = None
    extra: dict | None = None
    url_suffix: str = ""
    # Claude on Bedrock verifies the signatures the Anthropic API issues, so thinking goes back as is.
    keeps_anthropic_thinking: bool = False
    # Up to pydantic-ai 2.83 Claude gets another vendor's thinking as marked user text, and this takes
    # it out of the body. From 2.84 that thinking is not sent to Claude.
    pop_user_thinking: Callable[[dict], str] | None = None
    request_host: str | None = None


def get_bedrock_tool_names(body: dict) -> list[str]:
    return [tool["toolSpec"]["name"] for tool in body["toolConfig"]["tools"]]


def get_gemini_tool_names(body: dict) -> list[str]:
    return [declared["name"] for tool in body["tools"] for declared in tool["functionDeclarations"]]


def get_chat_tool_names(body: dict) -> list[str]:
    return [tool["function"]["name"] for tool in body["tools"]]


def get_responses_tool_names(body: dict) -> list[str]:
    return [tool["name"] for tool in body["tools"]]


def get_anthropic_tool_names(body: dict) -> list[str]:
    return [tool["name"] for tool in body["tools"]]


def get_bedrock_instructions(body: dict) -> list[str]:
    return [block["text"] for block in body["system"]]


def get_gemini_instructions(body: dict) -> list[str]:
    return [part["text"] for part in body["systemInstruction"]["parts"]]


def get_chat_instructions(body: dict) -> list[str]:
    return [m["content"] for m in body["messages"] if m["role"] in ("system", "developer")]


def get_responses_instructions(body: dict) -> list[str]:
    return [body["instructions"]]


def get_anthropic_instructions(body: dict) -> list[str]:
    return [block["text"] for block in body["system"]]


ANTHROPIC_RESPONSE = {
    "id": "msg_target",
    "type": "message",
    "role": "assistant",
    "model": "claude-sonnet-5-5",
    "content": [{"type": "text", "text": FINAL_ANSWER}],
    "stop_reason": "end_turn",
    "usage": {"input_tokens": 1, "output_tokens": 1},
}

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


def _build_bedrock_target(model_id: str, *, is_claude: bool = False) -> Target:
    return Target(
        sdk="boto3",
        hook_class=PydanticAIBedrockHook,
        conn_type="pydanticai_bedrock",
        model=f"bedrock:{model_id}",
        parse=parse_bedrock,
        declared_tools=get_bedrock_tool_names,
        instructions=get_bedrock_instructions,
        response=BEDROCK_RESPONSE,
        extra=_BEDROCK_EXTRA,
        url_suffix="/converse",
        keeps_anthropic_thinking=is_claude,
        pop_user_thinking=pop_bedrock_user_thinking if is_claude else None,
    )


def _build_azure_target(
    prefix: str,
    parse: Callable[[dict], list[Turn]],
    declared_tools: Callable[[dict], list[str]],
    instructions: Callable[[dict], list[str]],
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
        instructions=instructions,
        response=response,
        password="test-key",
        host=f"https://{AZURE_HOST}/openai/v1",
        url_suffix=url_suffix,
        request_host=AZURE_HOST,
    )


TARGETS = {
    "to-bedrock-claude": _build_bedrock_target(
        "us.anthropic.claude-sonnet-4-5-20250929-v1:0", is_claude=True
    ),
    "to-bedrock-nova": _build_bedrock_target("us.amazon.nova-pro-v1:0"),
    "to-vertex-gemini": Target(
        sdk="google.genai",
        hook_class=PydanticAIVertexHook,
        conn_type="pydanticai_vertex",
        model="google-cloud:gemini-2.5-flash",
        parse=parse_gemini,
        declared_tools=get_gemini_tool_names,
        instructions=get_gemini_instructions,
        response=GEMINI_RESPONSE,
        extra={"api_key": "test-key"},
        url_suffix=":generateContent",
    ),
    "to-azure-chat": _build_azure_target(
        "azure",
        parse_azure_chat,
        get_chat_tool_names,
        get_chat_instructions,
        CHAT_RESPONSE,
        "/chat/completions",
    ),
    "to-azure-responses": _build_azure_target(
        "azure-responses",
        parse_azure_responses,
        get_responses_tool_names,
        get_responses_instructions,
        RESPONSES_RESPONSE,
        "/responses",
    ),
}

ANTHROPIC_TARGET = Target(
    sdk="anthropic",
    hook_class=PydanticAIHook,
    conn_type="pydanticai",
    model="anthropic:claude-sonnet-5-5",
    parse=parse_anthropic,
    declared_tools=get_anthropic_tool_names,
    instructions=get_anthropic_instructions,
    response=ANTHROPIC_RESPONSE,
    password="test-key",
    host=f"https://{ANTHROPIC_HOST}",
    url_suffix="/v1/messages",
    pop_user_thinking=pop_anthropic_user_thinking,
    request_host=ANTHROPIC_HOST,
)

CASES = [
    pytest.param(origin, target, id=f"{origin_id}-{target_id}")
    for origin_id, origin in ORIGINS.items()
    for target_id, target in TARGETS.items()
]
# Only a run from another vendor crosses vendors on its way to the Anthropic API.
CASES += [
    pytest.param(ORIGINS[origin_id], ANTHROPIC_TARGET, id=f"{origin_id}-to-anthropic")
    for origin_id in ("from-openai", "from-openai-with-summary")
]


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
        # Without this the OpenAI and Anthropic SDKs sleep and retry the 503.
        return httpx2.Response(status, json=payload, headers={"x-should-retry": "false"})

    def send(self, request):
        from botocore.awsrequest import AWSResponse
        from urllib3 import HTTPResponse

        status, payload = self._answer("bedrock", request.url, request.body)
        raw = HTTPResponse(body=BytesIO(json.dumps(payload).encode()), preload_content=False)
        return AWSResponse(request.url, status, {"content-type": "application/json"}, raw)


@pytest.mark.parametrize(("origin", "target"), CASES)
def test_target_continues_a_run_the_primary_started(registry, monkeypatch, origin, target):
    pytest.importorskip(origin.sdk)
    pytest.importorskip(target.sdk)
    # A developer's own cloud settings must not change which endpoint or credentials are used.
    for name in (
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_CUSTOM_HEADERS",
        "AWS_BEARER_TOKEN_BEDROCK",
        "AWS_DEFAULT_PROFILE",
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
        assert isinstance(model, FallbackModel)
        agent = Agent(
            model,
            instructions=INSTRUCTIONS,
            tools=[locate, forecast],
            # Without it, pydantic-ai's default for a model decides whether the request streams.
            model_settings={"max_tokens": 1024},
        )
        result = agent.run_sync(PROMPT)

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
    raw = json.dumps(body, ensure_ascii=False)
    # Response and item IDs belong to the vendor that issued them.
    assert not [i for i in ("resp_0", "resp_1", "rs_0", "msg_0", "msg_1", "fc_") if i in raw]
    assert raw.count(THINKING) <= 1
    instructions = target.instructions(body)
    keeps_thinking = origin.sdk == "anthropic" and target.keeps_anthropic_thinking
    first_text = ASSISTANT_TEXT
    drops_thinking = model.models[1].profile.get("drops_carried_thinking", False)
    # Readable thinking that the target cannot verify is passed on as text, or left out.
    if origin.has_reasoning_summary and drops_thinking:
        assert THINKING not in raw
    elif origin.has_reasoning_summary and target.pop_user_thinking:
        # pydantic-ai first explains how it marks text in user turns.
        _, *instructions = instructions
        user_text = target.pop_user_thinking(body)
        assert user_text == f"<assistant_thinking>\n{THINKING}\n</assistant_thinking>"
    elif origin.has_reasoning_summary or (origin.sdk == "anthropic" and not keeps_thinking):
        first_text = f"{build_thinking_text(THINKING)}\n\n{ASSISTANT_TEXT}"
    assert instructions == [INSTRUCTIONS]
    expected_turns = [
        (
            text,
            [(call_id, name, args) for call_id, (name, args) in zip(ids, calls)],
            list(zip(ids, results)),
        )
        for text, ids, calls, results in zip(
            [first_text, ""], origin.build_call_ids(), TOOL_TURNS, EXPECTED_RESULTS
        )
    ]
    if keeps_thinking:
        assert body["messages"][1]["content"].pop(0) == {
            "reasoningContent": {"reasoningText": {"text": THINKING, "signature": SIGNATURE}}
        }
    # Vendors differ in whether two pieces of text stay separate or are joined.
    turns = [("\n\n".join(texts), calls, results) for texts, calls, results in target.parse(body)]
    assert turns == expected_turns
    # ``==`` takes ``True``, ``1`` and ``1.0`` for the same value; their JSON differs.
    assert json.dumps(turns, sort_keys=True) == json.dumps(expected_turns, sort_keys=True)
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
    # A thinking signature or encrypted reasoning is only valid at the vendor that issued it. The one
    # block that may carry it is already taken out of ``body``.
    assert opaque not in sent
    assert base64.b64encode(opaque.encode()).decode() not in sent
