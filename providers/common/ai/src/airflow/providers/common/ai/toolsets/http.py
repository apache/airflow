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
"""Toolset that gives an agent one fixed HTTP GET endpoint from an HTTP connection."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

try:
    from airflow.providers.http.hooks.http import HttpHook
except ImportError as e:
    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(e)

from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import ToolDefinition
from pydantic_ai.toolsets.abstract import ToolsetTool

from airflow.providers.common.ai.sandbox.output import format_size
from airflow.providers.common.ai.utils.tool_definition import build_args_validator
from airflow.providers.common.ai.utils.tool_prefix import ToolPrefixMixin
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset, validate_max_retries

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pydantic_ai._run_context import RunContext

_TEXT_SUBTYPES = ("xml", "yaml")


class HttpToolset(ToolPrefixMixin, AirflowToolset):
    """
    Give an agent one fixed HTTP ``GET`` endpoint, reached through an HTTP connection.

    Exposes a single tool, named ``name``, that calls ``endpoint`` on the host of
    ``http_conn_id``. The model can only fill in the query parameters ``query_schema``
    declares; it cannot choose the path, the method, the headers, or any request option such
    as a proxy or ``verify``. ``headers`` are set by the Dag author and never appear in the
    tool schema. The connection's own settings, such as authentication and its extras, apply
    as they do for any ``HttpHook``, with one exception: redirects are never followed, whatever
    the connection's ``allow_redirects`` says. ``requests`` strips only the ``Authorization``
    header when a redirect leaves the origin, so a custom header such as an API key would
    otherwise be sent to another host. A ``3xx`` is handled like any other non-``2xx`` response.
    The connection should set the ``timeout`` extra: without it a server that never answers
    blocks the call indefinitely.

    The model gets the response body, not the ``requests`` response object: parsed JSON when
    the content type is JSON, otherwise the text. Text is cut at ``max_response_bytes`` on a
    UTF-8 boundary, with a note saying so. A JSON body that fits is returned parsed; one that
    does not fit is returned as its serialized text, cut the same way, so the model may
    receive invalid JSON in that case. A response that is neither text nor JSON, such as an
    image, is refused with a message the model can act on. Any response outside ``2xx``,
    including a ``3xx``, goes back to the model as a retry
    carrying the status code and the start of the body, and counts against ``max_retries``.
    Failures to reach the server are not handed to the model; they fail the task.

    :param http_conn_id: Airflow HTTP connection to call. Templated when the toolset is
        passed to ``AgentOperator`` / ``@task.agent``.
    :param endpoint: Path (and any fixed query string) on the connection's host, for example
        ``"api/v1/status"``. A parameter in the fixed query string cannot also be a property of
        ``query_schema``.
    :param name: Name of the tool, combined with ``tool_prefix``. Must be a valid Python
        identifier.
    :param description: What the tool returns, as the model reads it.
    :param query_schema: JSON Schema (an ``object``) for the query parameters the model may
        pass. No other property is accepted. ``None`` (the default) makes a tool that takes
        no arguments.
    :param headers: Extra request headers, set by the Dag author. Never shown to the model.
    :param max_response_bytes: Most bytes of a response body handed to the model. Default 64 KiB.
    :param tool_prefix: Prefix for the tool name, e.g. ``"weather"`` gives ``weather_<name>``.
        Set it when two toolsets would otherwise expose the same tool name.
    :param max_retries: How many times the model may correct a call that fails before the run
        fails. ``None`` (the default) uses the agent's tool retry budget, its ``retries``.
    """

    # Rendered, on a copy, by AgentOperator. Deliberately not ``template_fields``, which
    # Airflow's templater would render in place wherever the toolset is nested.
    agent_template_fields: Sequence[str] = ("_http_conn_id",)

    def __init__(
        self,
        http_conn_id: str,
        endpoint: str,
        name: str,
        description: str,
        query_schema: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        max_response_bytes: int = 64 * 1024,
        tool_prefix: str = "",
        max_retries: int | None = None,
    ) -> None:
        self._max_retries = validate_max_retries(max_retries)
        if not name.isidentifier():
            raise ValueError(f"name must be a valid Python identifier, got {name!r}.")
        if max_response_bytes < 1:
            raise ValueError(f"max_response_bytes must be at least 1, got {max_response_bytes}.")
        if query_schema is not None and query_schema.get("type", "object") != "object":
            raise ValueError("query_schema must be a JSON Schema of type 'object'.")
        fixed_query = parse_qs(urlsplit(endpoint).query, keep_blank_values=True)
        overlap = sorted(fixed_query.keys() & (query_schema or {}).get("properties", {}).keys())
        if overlap:
            raise ValueError(
                f"query_schema properties {overlap} also appear in the query string of endpoint; "
                "the model could otherwise override the value you fixed."
            )
        self._set_tool_prefix(tool_prefix)
        self._http_conn_id = http_conn_id
        self._endpoint = endpoint
        self._name = name
        self._description = description
        self._headers = dict(headers) if headers else None
        self._max_response_bytes = max_response_bytes
        # Whatever query_schema says, nothing beyond its properties is accepted.
        self._schema: dict[str, Any] = {
            **(query_schema or {}),
            "type": "object",
            "properties": dict((query_schema or {}).get("properties", {})),
            "additionalProperties": False,
        }

    @property
    def id(self) -> str:
        return f"http-{self._http_conn_id}{self._get_tool_prefix_id_suffix()}-{self._name}"

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        tool_name = self._build_tool_name(self._name)
        return {
            tool_name: ToolsetTool(
                toolset=self,
                tool_def=ToolDefinition(
                    name=tool_name,
                    description=self._description,
                    parameters_json_schema=self._schema,
                ),
                max_retries=self._get_tool_max_retries(ctx),
                args_validator=build_args_validator(self._schema),
            )
        }

    async def execute_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        *,
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> Any:
        if self._find_base_tool_name(name) != self._name:
            raise ValueError(f"Unknown tool: {name!r}")
        return await self.run_blocking(self._get, tool_args or None)

    def _get(self, params: dict[str, Any] | None) -> Any:
        # Built on use, not in __init__, so AgentOperator's rendering of _http_conn_id applies.
        hook = HttpHook(method="GET", http_conn_id=self._http_conn_id)
        # Nothing the model sent reaches extra_options, headers or request kwargs: only
        # ``params`` is model-derived. check_response is off so the status is judged here, and
        # redirects are off (this wins over the connection's extra) so custom headers stay on-origin.
        response = hook.run(
            self._endpoint,
            data=params,
            headers=self._headers,
            extra_options={"check_response": False, "allow_redirects": False},
        )
        if not 200 <= response.status_code < 300:
            raise ModelRetry(
                f"The request failed with HTTP status {response.status_code}.\n"
                f"{_cut(response.text, self._max_response_bytes)}"
            )
        content_type = response.headers.get("content-type", "").split(";")[0].strip().lower()
        if _is_json(content_type):
            try:
                body = response.json()
            except ValueError:
                return _cut(response.text, self._max_response_bytes)
            serialized = json.dumps(body, ensure_ascii=False)
            if len(serialized.encode("utf-8")) <= self._max_response_bytes:
                return body
            return _cut(serialized, self._max_response_bytes)
        if _is_text(content_type, response.content):
            return _cut(response.text, self._max_response_bytes)
        raise ModelRetry(
            f"The response is {content_type or 'of unknown type'}, which this tool cannot read as text."
        )


def _is_json(content_type: str) -> bool:
    return content_type == "application/json" or content_type.endswith("+json")


def _is_text(content_type: str, content: bytes) -> bool:
    if content_type.startswith("text/"):
        return True
    if content_type.endswith(_TEXT_SUBTYPES):
        return True
    if content_type:
        return False
    try:
        content.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _cut(text: str, max_bytes: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    kept = encoded[:max_bytes].decode("utf-8", "ignore")
    return f"{kept}\n[... cut at {format_size(max_bytes)}]"
