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

import math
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
from pydantic_core import SchemaError, SchemaValidator, core_schema

from airflow.providers.common.ai.sandbox.output import format_size
from airflow.providers.common.ai.utils.attempt_failure import mark_attempt_failing
from airflow.providers.common.ai.utils.masking import dumps_masked, mask_secrets
from airflow.providers.common.ai.utils.tool_prefix import ToolPrefixMixin
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset, validate_max_retries
from airflow.providers.common.compat.sdk import mask_secret

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pydantic_ai._run_context import RunContext
    from requests import Response

_TEXT_SUBTYPES = ("xml", "yaml")

_SCALAR_TYPES = ("string", "integer", "number")
_OBJECT_KEYWORDS = frozenset(
    {"type", "properties", "required", "additionalProperties", "description", "title"}
)
_ANNOTATION_KEYWORDS = frozenset({"description", "title", "examples"})
_STRING_KEYWORDS = frozenset({"pattern", "minLength", "maxLength"})
_LENGTH_KEYWORDS = frozenset({"minLength", "maxLength"})
_NUMBER_KEYWORDS = frozenset({"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"})
_KEYWORDS_BY_TYPE = {
    "string": frozenset({"type", "enum", "const"}) | _ANNOTATION_KEYWORDS | _STRING_KEYWORDS,
    "integer": frozenset({"type", "enum", "const"}) | _ANNOTATION_KEYWORDS | _NUMBER_KEYWORDS,
    "number": frozenset({"type", "enum", "const"}) | _ANNOTATION_KEYWORDS | _NUMBER_KEYWORDS,
}
_ALL_PROPERTY_KEYWORDS = frozenset().union(*_KEYWORDS_BY_TYPE.values())
_SUPPORTED_SUMMARY = (
    "Each property needs a 'type' of 'string', 'integer' or 'number', and may add 'enum', 'const', "
    "'description', 'title' and 'examples'; a string may add 'pattern', 'minLength' and 'maxLength'; "
    "a number or integer may add 'minimum', 'maximum', 'exclusiveMinimum' and 'exclusiveMaximum'."
)
_FLAT_HINT = "query parameters are flat, so declare one scalar property per value."
_UNSUPPORTED_KEYWORD_HINTS = {
    "format": "describe the shape with 'pattern' instead.",
    "default": (
        "the model is not given defaults. Put a value you always want sent in the query string of "
        "'endpoint' instead."
    ),
    "$ref": "write the property out inline, with a single 'type'.",
    "$defs": "write the property out inline, with a single 'type'.",
    "anyOf": "declare a single 'type', and 'enum' for a fixed set of values.",
    "oneOf": "declare a single 'type', and 'enum' for a fixed set of values.",
    "allOf": "declare a single 'type', and 'enum' for a fixed set of values.",
    "not": "declare a single 'type', and 'enum' for a fixed set of values.",
    "items": _FLAT_HINT,
    "properties": _FLAT_HINT,
    "additionalProperties": _FLAT_HINT,
    "patternProperties": _FLAT_HINT,
}
_UNSUPPORTED_TYPE_HINTS = {
    "boolean": (
        "requests would send it as 'True' or 'False', which most APIs do not read. Declare "
        "{'type': 'string', 'enum': ['true', 'false']} with the spelling the API expects."
    ),
    "array": (
        "requests would send one repeated key per item, which APIs read differently. Declare a "
        "'string' (with 'enum' or 'pattern') in the format the API expects, or one property per value."
    ),
    "object": _FLAT_HINT,
    "null": "declare a single scalar 'type'.",
}


class HttpToolset(ToolPrefixMixin, AirflowToolset):
    """
    Give an agent one fixed HTTP ``GET`` endpoint, reached through an HTTP connection.

    Exposes a single tool, named ``name``, that calls ``endpoint`` on the host of
    ``http_conn_id``. The model can only fill in the query parameters ``query_schema``
    declares; it cannot choose the path, the method, the headers, or any request option such
    as a proxy or ``verify``. ``headers`` are set by the Dag author and are not part of the
    tool schema. The connection's own settings, such as authentication and its extras, apply
    as they do for any ``HttpHook``, with two exceptions the toolset takes over. Redirects are
    never followed, whatever the connection's ``allow_redirects`` says: ``requests`` keeps a
    custom header such as an API key when a redirect leaves the origin, so it would otherwise
    be sent to another host. A ``3xx`` is handled like any other non-``2xx`` response. And
    ``timeout`` (30 seconds by default) wins over the connection's ``timeout`` extra; pass
    ``timeout=None`` to use the connection's value instead. With neither set, a server that
    never answers blocks the call, and the other blocking tool calls in the same process, for
    good.

    The model gets the response body, not the ``requests`` response object: parsed JSON when
    the content type is JSON, otherwise the text. Text is cut at about ``max_response_bytes``, on
    a UTF-8 boundary, followed by a note saying so, so the result is a few bytes longer. A JSON
    body is judged by its size after it is serialized again: one that fits is returned parsed;
    one that does not is returned as its serialized text, cut the same way, so the model may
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
        no arguments. Only a subset of JSON Schema is supported, and every keyword in it is
        enforced when an agent calls the tool, before the request is sent (the agent's tool layer
        does the validation, so a direct call of ``call_tool()`` does not check it). Each property
        needs a ``type`` of ``string``, ``integer`` or ``number``, and may add ``enum`` or
        ``const``; a string may add ``pattern``
        (matched anywhere in the value, with the syntax of the Rust ``regex`` crate: no look-around
        assertions and no references back to an earlier group), ``minLength`` and
        ``maxLength``; a number may add ``minimum``, ``maximum``, ``exclusiveMinimum`` and
        ``exclusiveMaximum``. Any other keyword, such as
        ``format``, ``default``, ``$ref``, ``anyOf`` or a ``boolean`` or ``array`` type, raises
        ``ValueError`` when the toolset is created.
    :param headers: Extra request headers, set by the Dag author. They are not part of the tool
        schema. If the server echoes a request header back in a response, a value whose header
        name Airflow's secrets masker treats as sensitive is masked as ``***`` before the model
        sees it. Hyphens in the name are registered as ``_``, so ``X-API-Key`` counts on every
        supported Airflow version. A value under any other name, a value shorter than the masker's minimum length, and the
        base64 form of Basic auth are not masked. Keep a secret in the connection (its password
        or a sensitive extra) rather
        than in ``headers``.
    :param max_response_bytes: About the most bytes of a response body handed to the model; the
        note added when it is cut comes on top. Default 64 KiB.
    :param timeout: Seconds to wait for the connection, and for each read of the response; not a
        limit on the whole request. Default 30. It wins over the connection's ``timeout`` extra.
        ``None`` uses the connection's value, and waits without limit if the connection sets
        none.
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
        *,
        http_conn_id: str,
        endpoint: str,
        name: str,
        description: str,
        query_schema: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        max_response_bytes: int = 64 * 1024,
        timeout: float | None = 30.0,
        tool_prefix: str = "",
        max_retries: int | None = None,
    ) -> None:
        self._max_retries = validate_max_retries(max_retries)
        if not name.isidentifier():
            raise ValueError(f"name must be a valid Python identifier, got {name!r}.")
        if max_response_bytes < 1:
            raise ValueError(f"max_response_bytes must be at least 1, got {max_response_bytes}.")
        if timeout is not None and timeout <= 0:
            raise ValueError(f"timeout must be a positive number of seconds or None, got {timeout}.")
        if query_schema is not None:
            if query_schema.get("type", "object") != "object":
                raise ValueError("query_schema must be a JSON Schema of type 'object'.")
            _validate_query_schema(query_schema)
        fixed_query = parse_qs(urlsplit(endpoint).query, keep_blank_values=True)
        if overlap := sorted(fixed_query.keys() & (query_schema or {}).get("properties", {}).keys()):
            raise ValueError(
                f"query_schema properties {overlap} also appear in the query string of endpoint; "
                "the model could otherwise override the value you fixed."
            )
        self._set_tool_prefix(tool_prefix)
        self._http_conn_id = http_conn_id
        self._endpoint = endpoint
        self._name = name
        self._description = description
        self._headers: dict[str, Any] | None = dict(headers) if headers else None
        self._max_response_bytes = max_response_bytes
        self._timeout = timeout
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
                args_validator=_build_query_validator(self._schema),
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
        if self._headers:
            # Register the whole dict, not each value: the masker then registers only the values whose
            # header name it treats as sensitive, so ``Accept: application/json`` is not turned into
            # ``***`` in every response. Done here and not in __init__, which runs when the Dag is
            # parsed, in a process that is not the worker. Hyphens become ``_`` because Airflow before
            # 3.3 matches the lowercased name as written, and ``x_api_key`` contains ``api_key``.
            mask_secret({name.replace("-", "_"): value for name, value in self._headers.items()})
        # Nothing the model sent reaches extra_options, headers or request kwargs: only
        # ``params`` is model-derived. check_response is off so the status is judged here, and
        # redirects are off (this wins over the connection's extra) so custom headers stay on-origin.
        # Likewise a timeout given here wins over the connection's, which the hook applies only
        # when extra_options has none.
        extra_options: dict[str, Any] = {"check_response": False, "allow_redirects": False}
        if self._timeout is not None:
            extra_options["timeout"] = self._timeout
        try:
            response = hook.run(
                self._endpoint,
                data=params,
                headers=self._headers,
                extra_options=extra_options,
            )
        except Exception as e:
            # Called directly, the error fails the attempt; this keeps it doing so from CodeMode's run_code.
            marked = mark_attempt_failing(e)
            if marked is e:
                raise
            raise marked
        if not 200 <= response.status_code < 300:
            raise ModelRetry(
                f"The request failed with HTTP status {response.status_code}.\n"
                f"{_build_text(response, self._max_response_bytes)}"
            )
        content_type = response.headers.get("content-type", "").split(";")[0].strip().lower()
        if _is_json(content_type):
            try:
                body = response.json()
            except ValueError:
                return _build_text(response, self._max_response_bytes)
            serialized = dumps_masked(body, ensure_ascii=False)
            if len(serialized.encode("utf-8")) <= self._max_response_bytes:
                return body
            return _cut(serialized, self._max_response_bytes)
        if _is_text(content_type, response.content):
            return _build_text(response, self._max_response_bytes)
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
    if b"\x00" in content:
        return False
    try:
        content.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _decode_body(response: Response) -> str:
    # requests decodes ``text/*`` without a charset as ISO-8859-1, which garbles UTF-8 and stops a
    # non-ASCII secret from matching the masker. Without a charset in the header, read UTF-8.
    if "charset" in response.headers.get("content-type", "").lower():
        return response.text
    return response.content.decode("utf-8", "replace")


def _build_text(response: Response, max_bytes: int) -> str:
    # Decoded, then masked whole, then cut: a cut inside a secret would leave a prefix the masker
    # no longer recognizes.
    return _cut(mask_secrets(_decode_body(response)), max_bytes)


def _cut(text: str, max_bytes: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    kept = encoded[:max_bytes].decode("utf-8", "ignore")
    return f"{kept}\n[... cut at {format_size(max_bytes)}]"


def _validate_query_schema(query_schema: dict[str, Any]) -> None:
    """Raise ``ValueError`` unless every keyword in ``query_schema`` is one the toolset enforces."""
    if unsupported := sorted(query_schema.keys() - _OBJECT_KEYWORDS):
        raise ValueError(
            f"query_schema uses {unsupported}, which HttpToolset does not support at the top level. "
            f"Supported keywords there: {sorted(_OBJECT_KEYWORDS)}."
        )
    properties = query_schema.get("properties", {})
    if not isinstance(properties, dict):
        raise ValueError("query_schema 'properties' must be a dict of property name to schema.")
    required = query_schema.get("required", [])
    if not isinstance(required, list) or not all(isinstance(name, str) for name in required):
        raise ValueError("query_schema 'required' must be a list of property names.")
    if undeclared := sorted(set(required) - properties.keys()):
        raise ValueError(f"query_schema 'required' names {undeclared}, which are not in its 'properties'.")
    for name, prop in properties.items():
        _validate_query_property(name, prop)
        try:
            SchemaValidator(_build_property_schema(prop))
        except SchemaError as e:
            if "pattern" in prop and _builds_without_pattern(prop):
                raise ValueError(
                    f"query_schema property {name!r} has a 'pattern' that cannot be compiled. HttpToolset "
                    f"matches patterns with the Rust regex syntax, which has no look-around assertions and "
                    f"no references to an earlier group: {e}"
                ) from e
            raise ValueError(f"query_schema property {name!r} cannot be built into a validator: {e}") from e


def _builds_without_pattern(prop: dict[str, Any]) -> bool:
    try:
        SchemaValidator(_build_property_schema({k: v for k, v in prop.items() if k != "pattern"}))
    except SchemaError:
        return False
    return True


def _validate_query_property(name: str, prop: Any) -> None:
    if not isinstance(prop, dict):
        raise ValueError(f"query_schema property {name!r} must be a dict, got {type(prop).__name__}.")
    if unsupported := sorted(prop.keys() - _ALL_PROPERTY_KEYWORDS):
        hints = " ".join(
            f"{keyword!r}: {_UNSUPPORTED_KEYWORD_HINTS[keyword]}"
            for keyword in unsupported
            if keyword in _UNSUPPORTED_KEYWORD_HINTS
        )
        raise ValueError(
            f"query_schema property {name!r} uses {unsupported}, which HttpToolset cannot enforce, so it "
            f"refuses them instead of ignoring them. {hints} {_SUPPORTED_SUMMARY}"
        )
    kind = prop.get("type")
    if kind not in _SCALAR_TYPES:
        if "type" not in prop:
            problem = "has no 'type'"
            hint = ""
        else:
            problem = f"has 'type' {kind!r}, which is not supported"
            hint = (
                _UNSUPPORTED_TYPE_HINTS.get(kind, "")
                if isinstance(kind, str)
                else "declare a single 'type', and 'enum' for a fixed set of values."
            )
        raise ValueError(
            f"query_schema property {name!r} {problem}; use one of {list(_SCALAR_TYPES)}. "
            f"{hint} {_SUPPORTED_SUMMARY}"
        )
    if misplaced := sorted(prop.keys() - _KEYWORDS_BY_TYPE[kind]):
        raise ValueError(
            f"query_schema property {name!r} is a {kind!r} but uses {misplaced}, which do not apply to it."
        )
    values = []
    if "enum" in prop:
        values = prop["enum"]
        if not isinstance(values, list) or not values:
            raise ValueError(f"query_schema property {name!r}: 'enum' must be a non-empty list.")
    if "const" in prop:
        values = [*values, prop["const"]]
    if mismatched := [value for value in values if not _matches_type(value, kind)]:
        raise ValueError(
            f"query_schema property {name!r} is of 'type' {kind!r} but its 'enum' or 'const' holds "
            f"{mismatched!r}."
        )
    for keyword in sorted(_LENGTH_KEYWORDS & prop.keys()):
        if not _is_int(prop[keyword]) or prop[keyword] < 0:
            raise ValueError(
                f"query_schema property {name!r}: {keyword!r} must be a non-negative integer, "
                f"got {prop[keyword]!r}."
            )
    if "pattern" in prop and not isinstance(prop["pattern"], str):
        raise ValueError(f"query_schema property {name!r}: 'pattern' must be a string.")
    for keyword in sorted(_NUMBER_KEYWORDS & prop.keys()):
        if not _matches_type(prop[keyword], kind) or not math.isfinite(prop[keyword]):
            raise ValueError(
                f"query_schema property {name!r}: {keyword!r} must be a finite "
                f"{'integer' if kind == 'integer' else 'number'}, got {prop[keyword]!r}."
            )


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _matches_type(value: Any, kind: str) -> bool:
    if kind == "string":
        return isinstance(value, str)
    if kind == "integer":
        return _is_int(value)
    return _is_int(value) or isinstance(value, float)


def _keep_int(value: Any, handler: core_schema.ValidatorFunctionWrapHandler) -> Any:
    validated = handler(value)
    return value if type(value) is int else validated


def _build_property_schema(prop: dict[str, Any]) -> core_schema.CoreSchema:
    match prop["type"]:
        case "string":
            base: core_schema.CoreSchema = core_schema.str_schema(
                pattern=prop.get("pattern"),
                min_length=prop.get("minLength"),
                max_length=prop.get("maxLength"),
            )
        case "integer":
            base = core_schema.int_schema(
                strict=True,
                ge=prop.get("minimum"),
                le=prop.get("maximum"),
                gt=prop.get("exclusiveMinimum"),
                lt=prop.get("exclusiveMaximum"),
            )
        case _:
            # Strict float takes an int but returns it as 5.0, which would go out on the wire as
            # ``5.0``; the wrapper hands the int back.
            base = core_schema.no_info_wrap_validator_function(
                _keep_int,
                core_schema.float_schema(
                    strict=True,
                    ge=prop.get("minimum"),
                    le=prop.get("maximum"),
                    gt=prop.get("exclusiveMinimum"),
                    lt=prop.get("exclusiveMaximum"),
                    allow_inf_nan=False,
                ),
            )
    steps = [base]
    if "enum" in prop:
        steps.append(core_schema.literal_schema(prop["enum"]))
    if "const" in prop:
        steps.append(core_schema.literal_schema([prop["const"]]))
    return core_schema.chain_schema(steps) if len(steps) > 1 else base


def _build_query_validator(schema: dict[str, Any]) -> SchemaValidator:
    """Build the validator for tool arguments from a schema that passed ``_validate_query_schema``."""
    required = set(schema.get("required", []))
    fields = {
        name: core_schema.typed_dict_field(_build_property_schema(prop), required=name in required)
        for name, prop in schema["properties"].items()
    }
    return SchemaValidator(core_schema.typed_dict_schema(fields, extra_behavior="forbid"))
