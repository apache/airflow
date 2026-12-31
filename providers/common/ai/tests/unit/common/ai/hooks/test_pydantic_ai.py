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
import contextlib
import functools
import inspect
import json
import logging
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from pathlib import Path
from unittest.mock import MagicMock, call, create_autospec, patch

import httpx2
import pytest
from pydantic_ai import Agent
from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering
from pydantic_ai.exceptions import FallbackExceptionGroup, ModelAPIError
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models import Model, ModelRequestParameters
from pydantic_ai.models.fallback import FallbackModel
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.models.instrumented import InstrumentationSettings
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.models.test import TestModel
from pydantic_ai.providers import infer_provider_class
from pydantic_ai.tools import Tool
from pydantic_ai_harness.code_mode import CodeMode

from airflow.models.connection import Connection
from airflow.providers.common.ai.durable.member_stamp import (
    MemberStampingModel,
    get_member_conn_id,
    get_member_model_id,
)
from airflow.providers.common.ai.exceptions import SQLToolsetConnectionError
from airflow.providers.common.ai.get_provider_info import get_provider_info
from airflow.providers.common.ai.hooks.lmstudio import LMStudioBackend
from airflow.providers.common.ai.hooks.pydantic_ai import (
    ModelReadinessBackend,
    PydanticAIAzureHook,
    PydanticAIBedrockHook,
    PydanticAIHook,
    PydanticAIVertexHook,
    _get_registered_hooks,
    _has_recognized_provider_prefix,
    _looks_like_unrecognized_provider_prefix,
)
from airflow.providers.common.ai.utils.attempt_failure import AttemptFailureCapability
from airflow.providers.common.ai.utils.toolset_base import MaskingCapability
from airflow.providers.common.compat.module_loading import import_string, qualname
from airflow.providers.common.compat.sdk import AirflowNotFoundException, BaseHook
from airflow.providers_manager import HookInfo

from unit.common.ai.code_mode_snippets import AWAIT_SEQUENTIAL

# Matches the `google...` provider key pydantic-ai expects before the `:model-name`
# separator, e.g. "google-cloud" out of "google-cloud:gemini-2.5-flash".
_GOOGLE_MODEL_PREFIX_RE = re.compile(r"google[\w-]*(?=:)")


def get_chain_members(model: FallbackModel) -> list[Model]:
    """Return the models of a chain with the member-stamping wrapper taken off."""
    members = []
    for member in model.models:
        assert isinstance(member, MemberStampingModel)
        members.append(member.wrapped)
    return members


def build_backend(*, model_name: str, base_url: str | None) -> ModelReadinessBackend:
    raise NotImplementedError


def _assert_prefix_is_known_provider(prefix: str) -> None:
    """
    Assert pydantic-ai's provider registry recognizes ``prefix``.

    ``infer_provider_class`` raises ``ValueError: Unknown provider: ...`` for a
    name it doesn't recognize, but ``ImportError`` for a recognized name whose
    optional dependency (``google-genai``) isn't installed in this test env.
    Only the former indicates the advertised prefix has drifted out of sync
    with what's actually installed.
    """
    try:
        with contextlib.suppress(ImportError):
            infer_provider_class(prefix)
    except ValueError as exc:
        pytest.fail(f"{prefix!r} is not a recognized pydantic-ai provider: {exc}")


def _extract_google_cloud_prefix(text: str) -> str:
    """
    Extract the ``google...`` model prefix out of ``text`` and assert it is exactly
    ``"google-cloud"``.

    ``_GOOGLE_MODEL_PREFIX_RE`` alone would also match the bare ``"google"``
    provider (the Generative Language API, which pydantic-ai also recognizes),
    so a documented prefix that silently regressed from ``google-cloud:`` to
    ``google:`` would still pass a plain "is it a known provider" check. The
    exact-match assertion here is what actually catches that drift.
    """
    match = _GOOGLE_MODEL_PREFIX_RE.search(text)
    assert match, f"no google model prefix found in: {text!r}"
    assert match.group() == "google-cloud", f"expected 'google-cloud' prefix, got {match.group()!r}"
    return match.group()


_KNOWN_SERVABLE_VERTEX_GEMINI_MODELS = frozenset({"gemini-2.5-flash"})

_GOOGLE_CLOUD_MODEL_NAME_RE = re.compile(r"google-cloud:([\w.-]+)")


def _assert_model_name_is_known_servable(text: str) -> None:
    """
    Extract the model name following a ``google-cloud:`` prefix in ``text`` and
    assert it is in ``_KNOWN_SERVABLE_VERTEX_GEMINI_MODELS``.

    The prefix-only checks above (``_assert_prefix_is_known_provider``) only
    confirm pydantic-ai recognizes ``google-cloud`` as a provider; they never
    check whether the specific model advertised after the colon is actually
    servable, which is how a retired model name went unnoticed in the docs and
    connection form.
    """
    match = _GOOGLE_CLOUD_MODEL_NAME_RE.search(text)
    assert match, f"no google-cloud:<model> found in: {text!r}"
    model_name = match.group(1)
    assert model_name in _KNOWN_SERVABLE_VERTEX_GEMINI_MODELS, (
        f"{model_name!r} is not in the maintained allowlist of known-servable Vertex "
        f"Gemini models ({sorted(_KNOWN_SERVABLE_VERTEX_GEMINI_MODELS)}). If it has been "
        "confirmed retired, replace it with a current model everywhere it's documented; "
        "if it's a new, confirmed-servable model, add it to the allowlist."
    )


class TestPydanticAIHookInit:
    def test_default_conn_id(self):
        hook = PydanticAIHook()
        assert hook.llm_conn_id == "pydanticai_default"
        assert hook.model_id is None

    def test_custom_conn_id(self):
        hook = PydanticAIHook(llm_conn_id="my_llm", model_id="openai:gpt-5.6-sol")
        assert hook.llm_conn_id == "my_llm"
        assert hook.model_id == "openai:gpt-5.6-sol"

    def test_azure_hook_uses_own_default_conn_name(self):
        """Subclass default_conn_name is used, not the base class value."""
        hook = PydanticAIAzureHook()
        assert hook.llm_conn_id == "pydanticai_azure_default"

    def test_bedrock_hook_uses_own_default_conn_name(self):
        hook = PydanticAIBedrockHook()
        assert hook.llm_conn_id == "pydanticai_bedrock_default"

    def test_vertex_hook_uses_own_default_conn_name(self):
        hook = PydanticAIVertexHook()
        assert hook.llm_conn_id == "pydanticai_vertex_default"


class TestPydanticAIHookGetConn:
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_with_api_key_and_base_url(self, mock_infer_provider_class, mock_infer_model):
        """Credentials are injected via provider_factory, not as direct kwargs."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model
        mock_infer_provider_class.return_value = create_autospec(infer_provider_class("openai"))

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            password="sk-test-key",
            host="https://api.openai.com/v1",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            result = hook.get_conn()

        assert result is mock_model
        mock_infer_model.assert_called_once()
        call_args = mock_infer_model.call_args
        assert call_args[0][0] == "openai:gpt-5.6-sol"
        # provider_factory should be passed as keyword arg
        assert "provider_factory" in call_args[1]

        # Call the factory to verify it creates the provider with credentials
        factory = call_args[1]["provider_factory"]
        factory("openai")
        mock_infer_provider_class.assert_called_with("openai")
        mock_infer_provider_class.return_value.assert_called_with(
            api_key="sk-test-key", base_url="https://api.openai.com/v1"
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_with_model_from_extra(self, mock_infer_provider_class, mock_infer_model):
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            password="sk-test-key",
            extra='{"model": "anthropic:claude-opus-4-6"}',
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            result = hook.get_conn()

        assert result is mock_model
        assert mock_infer_model.call_args[0][0] == "anthropic:claude-opus-4-6"

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_model_id_param_overrides_extra(self, mock_infer_provider_class, mock_infer_model):
        mock_infer_model.return_value = MagicMock(spec=Model)

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            password="sk-test-key",
            extra='{"model": "anthropic:claude-opus-4-6"}',
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        # model_id param takes priority over extra
        assert mock_infer_model.call_args[0][0] == "openai:gpt-5.6-sol"

    def test_get_conn_raises_when_no_model(self):
        hook = PydanticAIHook(llm_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            password="sk-test-key",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            with pytest.raises(ValueError, match="No model specified"):
                hook.get_conn()

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_without_credentials_uses_default_provider(self, mock_infer_model):
        """No api_key or base_url means env-based auth (Bedrock, Vertex, etc.)."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="bedrock:us.anthropic.claude-v2")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        # No provider_factory — uses default infer_provider which reads env vars
        mock_infer_model.assert_called_once_with("bedrock:us.anthropic.claude-v2")

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_with_base_url_only(self, mock_infer_provider_class, mock_infer_model):
        """Ollama / vLLM: base_url but no API key."""
        mock_infer_model.return_value = MagicMock(spec=Model)
        mock_infer_provider_class.return_value = create_autospec(infer_provider_class("openai"))

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:llama3")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            host="http://localhost:11434/v1",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        # provider_factory should be used since base_url is set
        factory = mock_infer_model.call_args[1]["provider_factory"]
        factory("openai")
        mock_infer_provider_class.return_value.assert_called_with(base_url="http://localhost:11434/v1")

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_caches_model(self, mock_infer_model):
        """get_conn() should resolve the model once and cache it."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            first = hook.get_conn()
            second = hook.get_conn()

        assert first is second
        mock_infer_model.assert_called_once()


class _ConnRegistry:
    """
    In-memory stand-in for connection and hook lookup.

    ``_resolve_fallback_models`` calls ``PydanticAIHook.get_connection`` and then
    ``Connection.get_hook`` on the result, both of which need the metadata DB and
    provider discovery; this resolves both from a dict instead.
    """

    def __init__(self) -> None:
        self.conns: dict[str, Connection] = {}
        self.hook_classes: dict[str, type[PydanticAIHook]] = {}
        # Stands in for the providers manager's connection-type registry, seeded with what
        # this provider really registers; other providers' types are added per test.
        self.hooks: dict[str, HookInfo] = {}
        for connection_type in get_provider_info()["connection-types"]:
            self.register_hook(connection_type["connection-type"], connection_type["hook-class-name"])

    def register_hook(self, conn_type: str, hook_class_name: str | None) -> None:
        self.hooks[conn_type] = HookInfo(
            # ``HookInfo`` types this as ``str``, but the providers manager registers ``None`` for
            # types like ``generic``.
            hook_class_name=hook_class_name,  # type: ignore[arg-type]
            connection_id_attribute_name="llm_conn_id",
            package_name="apache-airflow-providers-test",
            hook_name=conn_type,
            connection_type=conn_type,
            connection_testable=False,
        )

    def add(
        self,
        conn_id: str,
        *,
        conn_type: str = "pydanticai",
        hook_class: type[PydanticAIHook] = PydanticAIHook,
        password: str | None = None,
        host: str | None = None,
        extra: dict | None = None,
    ) -> None:
        self.conns[conn_id] = Connection(
            conn_id=conn_id,
            conn_type=conn_type,
            password=password,
            host=host,
            extra=json.dumps(extra) if extra else None,
        )
        self.hook_classes[conn_id] = hook_class

    def get_connection(self, conn_id: str) -> Connection:
        try:
            return self.conns[conn_id]
        except KeyError:
            raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined") from None

    def get_hook(self, conn: Connection, *, hook_params: dict | None = None):
        """Side effect for the patched ``Connection.get_hook`` -- ``conn`` is bound as ``self``
        (via ``autospec=True`` on the patch), so the connection to dispatch from is this
        argument's ``conn_id``, not a value the caller passes in.
        """
        if conn.conn_id not in self.conns:
            raise AirflowNotFoundException(f"The conn_id `{conn.conn_id}` isn't defined")
        hook_class = self.hook_classes[conn.conn_id]
        return hook_class(llm_conn_id=conn.conn_id, **(hook_params or {}))


@pytest.fixture
def registry():
    """Patch connection and hook lookup onto a registry the test populates."""
    reg = _ConnRegistry()
    with (
        patch.object(BaseHook, "get_connection", side_effect=reg.get_connection, autospec=True),
        # autospec=True is required here: it's what makes the mock bind `self` (the
        # Connection instance `.get_hook()` was called on) as the side effect's first
        # argument -- without it, `conn.get_hook()` calls the mock with zero arguments and
        # `reg.get_hook` would have no way to know which connection dispatched it.
        patch.object(Connection, "get_hook", side_effect=reg.get_hook, autospec=True),
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai._get_registered_hooks",
            autospec=True,
            return_value=reg.hooks,
        ),
    ):
        yield reg


class _OtherProviderHook(BaseHook):
    """Another provider's hook, registered under a type that is easy to confuse with ``pydanticai``."""

    conn_type = "openai"


class TestPydanticAIHookGetHook:
    def test_builds_the_connection_hook_with_hook_params(self, registry):
        """Airflow 2's ``BaseHook.get_hook`` takes no ``hook_params``; the hook's own override does."""
        registry.add("llm")

        hook = PydanticAIHook.get_hook(
            "llm", hook_params={"model_id": "openai:gpt-5", "fallback_conn_ids": []}
        )

        assert isinstance(hook, PydanticAIHook)
        assert hook.llm_conn_id == "llm"
        assert hook.model_id == "openai:gpt-5"
        assert hook.fallback_conn_ids == []

    def test_seeds_the_hook_with_the_connection_it_fetched(self, registry, infer_model_stub):
        registry.add("llm", extra={"model": "openai:gpt-5"})

        PydanticAIHook.get_hook("llm").get_conn()

        PydanticAIHook.get_connection.assert_called_once_with("llm")

    def test_registers_the_pydanticai_hook_without_patching_the_registry(self):
        assert _get_registered_hooks()["pydanticai"].hook_class_name == qualname(PydanticAIHook)

    @pytest.mark.parametrize(
        ("conn_type", "hook_class_name"),
        [
            pytest.param("openai", qualname(_OtherProviderHook), id="other-provider-hook"),
            pytest.param("generic", None, id="no-hook-class"),
        ],
    )
    def test_rejects_a_connection_of_another_type_before_dispatching(
        self, registry, conn_type, hook_class_name
    ):
        registry.add("llm", conn_type=conn_type)
        registry.register_hook(conn_type, hook_class_name)
        expected_types = ["pydanticai", "pydanticai_azure", "pydanticai_bedrock", "pydanticai_vertex"]

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"Connection 'llm' has type {conn_type!r}, but a Pydantic AI hook needs one of {expected_types}"
            ),
        ):
            PydanticAIHook.get_hook("llm", hook_params={"model_id": "openai:gpt-5"})

        Connection.get_hook.assert_not_called()

    def test_accepts_a_subclass_from_a_module_not_imported_yet(self, registry, tmp_path, monkeypatch):
        """Another provider's subclass (e.g. Snowflake's) is only imported when its type is looked up."""
        module_name = "pydanticai_subclass_not_imported_yet"
        (tmp_path / f"{module_name}.py").write_text(
            "from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook\n\n\n"
            "class PydanticAIElsewhereHook(PydanticAIHook):\n"
            "    conn_type = 'snowflake_llm'\n"
        )
        monkeypatch.syspath_prepend(tmp_path)
        registry.add("llm", conn_type="snowflake_llm")
        registry.register_hook("snowflake_llm", f"{module_name}.PydanticAIElsewhereHook")
        assert module_name not in sys.modules

        try:
            PydanticAIHook.get_hook("llm", hook_params={"model_id": "openai:gpt-5"})
            # The type has no ``pydanticai`` prefix, so only resolving its hook class lets it through.
            assert module_name in sys.modules
        finally:
            sys.modules.pop(module_name, None)

        Connection.get_hook.assert_called_once_with(
            registry.conns["llm"], hook_params={"model_id": "openai:gpt-5"}
        )

    def test_leaves_an_unregistered_connection_type_to_connection_get_hook(self, registry):
        """``Connection.get_hook`` raises for it with a hint about the '-'/'_' spelling."""
        registry.add("llm", conn_type="pydanticai-azure")

        PydanticAIHook.get_hook("llm")

        Connection.get_hook.assert_called_once_with(registry.conns["llm"], hook_params=None)

    @pytest.mark.parametrize(
        ("conn_type", "hook_class"),
        [
            (connection_type["connection-type"], import_string(connection_type["hook-class-name"]))
            for connection_type in get_provider_info()["connection-types"]
            if connection_type["connection-type"].startswith("pydanticai")
        ],
    )
    def test_accepts_every_pydanticai_connection_type(self, registry, conn_type, hook_class):
        registry.add("llm", conn_type=conn_type, hook_class=hook_class)

        hook = PydanticAIHook.get_hook("llm")

        assert type(hook) is hook_class
        Connection.get_hook.assert_called_once_with(registry.conns["llm"], hook_params=None)


class _InferModelStub:
    """Resolve every model string to its own recognisable model, and record how it was built."""

    def __init__(self, mock: MagicMock) -> None:
        self.mock = mock
        self.models: dict[str, MagicMock] = {}

    def __call__(self, model_name: str, **kwargs) -> MagicMock:
        return self.models.setdefault(model_name, MagicMock(spec=Model, name=model_name))

    def provider_kwargs_for(self, model_name: str, mock_infer_provider_class: MagicMock) -> dict:
        """Return the kwargs the provider for *model_name* would be constructed with."""
        factory = next(
            call.kwargs["provider_factory"] for call in self.mock.call_args_list if call.args[0] == model_name
        )
        provider_name = model_name.split(":")[0]
        mock_provider_cls = create_autospec(infer_provider_class(provider_name))
        mock_infer_provider_class.return_value = mock_provider_cls
        factory(provider_name)
        return mock_provider_cls.call_args.kwargs


@pytest.fixture
def infer_model_stub():
    """Patch ``infer_model`` so tests can tell the models of a chain apart."""
    with patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True) as mock:
        stub = _InferModelStub(mock)
        mock.side_effect = stub
        yield stub


class TestPydanticAIHookModelProviderResolution:
    """Bare model names get qualified with a connection's own platform prefix."""

    @pytest.mark.parametrize(
        ("hook_class", "conn_type", "prefix"),
        [
            pytest.param(PydanticAIAzureHook, "pydanticai_azure", "azure", id="azure"),
            pytest.param(PydanticAIBedrockHook, "pydanticai_bedrock", "bedrock", id="bedrock"),
            pytest.param(PydanticAIVertexHook, "pydanticai_vertex", "google-cloud", id="vertex"),
        ],
    )
    def test_bare_model_id_gets_platform_prefix(
        self, registry, infer_model_stub, hook_class, conn_type, prefix
    ):
        registry.add("primary", conn_type=conn_type, hook_class=hook_class, extra={"model": "foo"})
        hook = hook_class(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models[f"{prefix}:foo"]

    @pytest.mark.parametrize(
        ("hook_class", "conn_type"),
        [
            pytest.param(PydanticAIHook, "pydanticai", id="generic"),
            pytest.param(PydanticAIAzureHook, "pydanticai_azure", id="azure"),
            pytest.param(PydanticAIBedrockHook, "pydanticai_bedrock", id="bedrock"),
            pytest.param(PydanticAIVertexHook, "pydanticai_vertex", id="vertex"),
        ],
    )
    def test_test_sentinel_is_never_platform_prefixed(
        self, registry, infer_model_stub, hook_class, conn_type
    ):
        """The literal ``"test"`` model name is pydantic-ai's dry-run sentinel and must reach
        ``infer_model`` unprefixed on every connection type, including ones with a platform.

        Mutation canary: dropping the ``model_name == "test"`` early return in
        ``_qualify_model_name`` makes this raise on the generic hook (no default model
        provider) and resolve to e.g. ``"azure:test"`` on the vendor hooks -- either way the
        ``is infer_model_stub.models["test"]`` identity assertion fails.
        """
        registry.add("primary", conn_type=conn_type, hook_class=hook_class, extra={"model": "test"})
        hook = hook_class(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["test"]

    def test_prefixed_model_id_used_verbatim(self, registry, infer_model_stub):
        """A name that already contains ``:`` pins its own platform and is never re-prefixed."""
        registry.add(
            "primary",
            conn_type="pydanticai_azure",
            hook_class=PydanticAIAzureHook,
            extra={"model": "openai:gpt-4"},
        )
        hook = PydanticAIAzureHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["openai:gpt-4"]

    def test_generic_connection_bare_name_raises_actionable_error(self, registry, infer_model_stub):
        """The generic ``pydanticai`` connection type has no platform of its own."""
        registry.add("primary", extra={"model": "gpt-4"})
        hook = PydanticAIHook(llm_conn_id="primary")

        with pytest.raises(ValueError, match="primary") as exc_info:
            hook.get_conn()

        assert "gpt-4" in str(exc_info.value)

    def test_vertex_bare_model_id_ignores_credential_shape(self, registry, infer_model_stub):
        """Vertex's default platform never depends on which credential fields are set.

        ``api_key`` in this hook's extra can mean either the Generative Language API or
        Vertex API-key auth, so it cannot decide the platform -- there is deliberately no
        inference here, only the class-level default.
        """
        registry.add(
            "primary",
            conn_type="pydanticai_vertex",
            hook_class=PydanticAIVertexHook,
            extra={"model": "gemini-2.5-flash", "api_key": "some-key"},
        )
        hook = PydanticAIVertexHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["google-cloud:gemini-2.5-flash"]

    def test_bedrock_bare_model_id_with_embedded_colon_gets_platform_prefix(self, registry, infer_model_stub):
        """A ``:`` alone doesn't pin a platform -- Bedrock's own ids contain one.

        Bedrock's version-suffixed ids (e.g. ``us.anthropic.claude-opus-4-6-v1:0``) contain
        a ``:`` that is not a pydantic-ai provider name, so a bare copy of one must still get
        the ``bedrock:`` prefix, not be treated as already-qualified.

        Mutation canary: reverting ``_qualify_model_name``/``_has_recognized_provider_prefix``
        to the old ``":" in model_name`` check makes this resolve to the unprefixed
        ``"us.anthropic.claude-opus-4-6-v1:0"`` instead, failing the ``is`` identity assertion
        (a different key in ``infer_model_stub.models``).
        """
        registry.add(
            "primary",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={"model": "us.anthropic.claude-opus-4-6-v1:0"},
        )
        hook = PydanticAIBedrockHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-6-v1:0"]

    def test_prefixed_model_id_with_embedded_colon_used_verbatim(self, registry, infer_model_stub):
        """A name already pinning a recognized platform is never re-prefixed, even with an
        embedded ``:`` of its own.

        Mutation canary: dropping the ``infer_provider_class`` recognition check (treating
        every ``:`` split the same) has no effect on *this* test by itself since the string
        already starts with a recognized prefix -- what would catch a regression here is a
        mutation that re-adds prefixing unconditionally (e.g. always prepending
        ``model_provider`` regardless of ``_has_recognized_provider_prefix``'s result), which
        would turn the resolved key into
        ``"bedrock:bedrock:us.anthropic.claude-opus-4-6-v1:0"`` and fail the identity assertion.
        """
        registry.add(
            "primary",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={"model": "bedrock:us.anthropic.claude-opus-4-6-v1:0"},
        )
        hook = PydanticAIBedrockHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-6-v1:0"]

    def test_generic_connection_unrecognized_prefix_raises_actionable_error(self, registry, infer_model_stub):
        """A ``:`` whose left segment isn't a real provider must not slip past as "prefixed".

        On the generic connection type (no platform of its own) a name like
        ``"us.anthropic.claude-opus-4-6-v1:0"`` must raise this hook's own actionable error
        naming the connection, not be forwarded to pydantic-ai's ``infer_model`` where it
        would instead raise the less actionable ``UserError: Unknown model``.

        Mutation canary: reverting to the old ``":" in model_name`` check makes this string
        look "already prefixed" (since it contains a ``:``) and skips the ``ValueError`` raise
        entirely -- the ``pytest.raises(ValueError, match="primary")`` block would then fail
        because no exception is raised (the stubbed ``infer_model`` would resolve it instead).
        """
        registry.add("primary", extra={"model": "us.anthropic.claude-opus-4-6-v1:0"})
        hook = PydanticAIHook(llm_conn_id="primary")

        with pytest.raises(ValueError, match="primary") as exc_info:
            hook.get_conn()

        assert "us.anthropic.claude-opus-4-6-v1:0" in str(exc_info.value)

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_import_error_from_recognized_provider_counts_as_prefixed(self, mock_infer_provider_class):
        """A recognized provider name whose optional dependency isn't installed still counts
        as a platform prefix -- ``infer_provider_class`` raises ``ImportError`` (not
        ``ValueError``) for a name it recognizes but can't import.

        Mutation canary: changing the ``except ImportError`` branch to ``return False``
        makes this assert ``True`` fail.
        """
        mock_infer_provider_class.side_effect = ImportError("Please install the 'azure' extra")

        assert _has_recognized_provider_prefix("azure:foo") is True

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_value_error_from_unknown_provider_counts_as_bare(self, mock_infer_provider_class):
        """An unrecognized name raises ``ValueError`` and is treated as a bare model name --
        the counterpart to the ``ImportError`` case above, proving the two exceptions are
        told apart rather than both mapping to the same answer.

        Mutation canary: changing the ``except ValueError`` branch to ``return True``
        makes this assert ``False`` fail.
        """
        mock_infer_provider_class.side_effect = ValueError("Unknown provider: bogus")

        assert _has_recognized_provider_prefix("bogus:foo") is False

    @pytest.mark.parametrize(
        ("prefix", "expected"),
        [
            ("google-vertex", True),
            ("google-gla", True),
            ("openi", True),
            ("us.anthropic.claude-opus-4-6-v1", False),  # Bedrock native id: contains '.'
            (
                "azure",
                True,
            ),  # shape-only check; caller only invokes this after ruling out recognized prefixes
        ],
    )
    def test_looks_like_unrecognized_provider_prefix(self, prefix, expected):
        assert _looks_like_unrecognized_provider_prefix(prefix) is expected

    def test_vertex_stale_gateway_prefix_warns_but_still_resolves(self, registry, infer_model_stub, caplog):
        registry.add(
            "primary",
            conn_type="pydanticai_vertex",
            hook_class=PydanticAIVertexHook,
            extra={"model": "google-vertex:gemini-2.5-flash", "api_key": "some-key"},
        )
        hook = PydanticAIVertexHook(llm_conn_id="primary")

        with caplog.at_level(logging.WARNING):
            model = hook.get_conn()

        assert model is infer_model_stub.models["google-cloud:google-vertex:gemini-2.5-flash"]
        assert any("google-vertex" in r.message and "typo" in r.message for r in caplog.records)

    def test_bedrock_native_id_does_not_warn(self, registry, infer_model_stub, caplog):
        """Mutation canary: dropping the '.' exclusion (or the shape check entirely) makes this
        assert fail -- the legitimate Bedrock id would start logging a warning on every resolution.
        """
        registry.add(
            "primary",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={"model": "us.anthropic.claude-opus-4-6-v1:0"},
        )
        hook = PydanticAIBedrockHook(llm_conn_id="primary")

        with caplog.at_level(logging.WARNING):
            hook.get_conn()

        assert not any("typo" in r.message for r in caplog.records)

    def test_generic_connection_typo_prefix_names_the_bad_segment(self, registry, infer_model_stub):
        """A colon-bearing name with an unrecognized prefix must name that prefix, not tell the
        user their already-set 'provider:model' string doesn't exist.
        """
        registry.add("primary", extra={"model": "openi:gpt-5"})
        hook = PydanticAIHook(llm_conn_id="primary")

        with pytest.raises(ValueError, match="primary") as exc_info:
            hook.get_conn()

        assert "openi" in str(exc_info.value)
        assert "openi:gpt-5" in str(exc_info.value)

    @pytest.mark.parametrize(
        ("model_id", "extra_model"),
        [
            pytest.param(None, "claude-sonnet-4-5", id="model-in-extra"),
            pytest.param("claude-sonnet-4-5", None, id="model-id-param"),
        ],
    )
    def test_generic_connection_provider_extra_qualifies_bare_name(
        self, registry, infer_model_stub, model_id, extra_model
    ):
        """The extra's ``model_provider`` gives the generic connection type a platform for bare names."""
        extra = {"model_provider": "openai-chat"}
        if extra_model:
            extra["model"] = extra_model
        registry.add("gateway", extra=extra)
        hook = PydanticAIHook(llm_conn_id="gateway", model_id=model_id)

        assert hook.get_conn() is infer_model_stub.models["openai-chat:claude-sonnet-4-5"]

    def test_generic_connection_provider_extra_leaves_prefixed_name_alone(self, registry, infer_model_stub):
        """A name already pinning a recognized provider wins over the extra's default."""
        registry.add(
            "gateway", extra={"model_provider": "openai-chat", "model": "anthropic:claude-sonnet-4-5"}
        )
        hook = PydanticAIHook(llm_conn_id="gateway")

        assert hook.get_conn() is infer_model_stub.models["anthropic:claude-sonnet-4-5"]

    def test_generic_connection_provider_extra_name_tag_does_not_warn(
        self, registry, infer_model_stub, caplog
    ):
        """Behind a gateway, Ollama-style ``name:tag`` ids are the normal spelling, not a typo."""
        registry.add("gateway", extra={"model_provider": "openai-chat", "model": "llama3:70b"})
        hook = PydanticAIHook(llm_conn_id="gateway")

        with caplog.at_level(logging.WARNING):
            model = hook.get_conn()

        assert model is infer_model_stub.models["openai-chat:llama3:70b"]
        assert not any("typo" in r.message for r in caplog.records)

    def test_generic_connection_provider_extra_builds_the_gateway_model(self):
        """The documented gateway connection yields a Chat Completions model aimed at its host."""
        conn = Connection(
            conn_id="gateway",
            conn_type="pydanticai",
            password="gateway-key",
            host="https://llm-gateway.example.com/v1",
            extra=json.dumps({"model_provider": "openai-chat"}),
        )
        hook = PydanticAIHook(llm_conn_id="gateway", model_id="claude-sonnet-4-5")

        with patch.object(BaseHook, "get_connection", autospec=True, return_value=conn):
            model = hook.get_conn()

        assert isinstance(model, OpenAIChatModel)
        assert model.model_name == "claude-sonnet-4-5"
        assert model.base_url.rstrip("/") == "https://llm-gateway.example.com/v1"

    @pytest.mark.parametrize(
        ("provider", "model"),
        [
            pytest.param("opneai-chat", "gpt-5", id="typo-bare-model"),
            pytest.param("opneai-chat", "openai:gpt-5", id="typo-prefixed-model"),
            pytest.param(["openai-chat"], "gpt-5", id="not-a-string"),
        ],
    )
    def test_generic_connection_unknown_provider_extra_raises(
        self, registry, infer_model_stub, provider, model
    ):
        """A bad ``model_provider`` fails at resolve time even when the model name would not need it."""
        registry.add("gateway", extra={"model_provider": provider, "model": model})
        hook = PydanticAIHook(llm_conn_id="gateway")

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"Connection 'gateway' sets 'model_provider' to {provider!r}, which is not a provider"
            ),
        ):
            hook.get_conn()

    @pytest.mark.parametrize("provider", [pytest.param(None, id="null"), pytest.param("", id="empty")])
    def test_generic_connection_without_provider_extra_raises(self, registry, infer_model_stub, provider):
        """An unset or blank ``model_provider`` (the form can save either) leaves the error pointing at the fix."""
        registry.add("primary", extra={"model": "gpt-4", "model_provider": provider})
        hook = PydanticAIHook(llm_conn_id="primary")

        with pytest.raises(ValueError, match="has no default model provider") as exc_info:
            hook.get_conn()

        assert "set a default 'model_provider' in the connection's extra" in str(exc_info.value)

    def test_vendor_connection_ignores_provider_extra(self, registry, infer_model_stub):
        """A vendor type's credential fields only fit its own platform, so its class attribute wins."""
        registry.add(
            "primary",
            conn_type="pydanticai_azure",
            hook_class=PydanticAIAzureHook,
            extra={"model": "gpt-5", "model_provider": "openai-chat"},
        )
        hook = PydanticAIAzureHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["azure:gpt-5"]


class TestPydanticAIHookFallback:
    def test_no_fallback_returns_the_bare_model(self, registry, infer_model_stub):
        """Without a chain the resolved model is not wrapped at all."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")

        assert hook.get_conn() is infer_model_stub.models["openai:gpt-5.6-sol"]

    def test_get_primary_model_skips_the_fallback_chain(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])

        assert isinstance(hook.get_conn(), FallbackModel)
        assert hook.get_primary_model() is infer_model_stub.models["openai:gpt-5.6-sol"]

    def test_get_primary_model_builds_the_requested_model_on_this_connection(
        self, registry, infer_model_stub
    ):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")

        model = hook.get_primary_model("anthropic:claude-opus-4-6")

        assert model is infer_model_stub.models["anthropic:claude-opus-4-6"]

    def test_explicit_credentials_are_logged_once_per_hook_however_many_models_it_builds(
        self, registry, infer_model_stub, caplog
    ):
        registry.add("primary", password="sk-test", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")

        with caplog.at_level(logging.INFO):
            hook.get_primary_model()
            hook.get_primary_model()
            hook.get_primary_model("openai:gpt-5")

        logged = [r for r in caplog.records if "Using explicit credentials" in r.message]
        assert [r.levelno for r in logged] == [logging.INFO]

    @pytest.mark.asyncio
    async def test_aget_primary_model_matches_the_sync_one(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])

        assert await hook.aget_primary_model() is infer_model_stub.models["openai:gpt-5.6-sol"]

    def test_param_builds_chain_in_order(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        registry.add("third", extra={"model": "groq:llama-4"})

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second", "third"])
        model = hook.get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
            infer_model_stub.models["groq:llama-4"],
        ]

    def test_get_fallback_model_returns_the_rest_of_the_chain(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        registry.add("third", extra={"model": "groq:llama-4"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second", "third"])

        rest = hook.get_fallback_model("primary")

        assert isinstance(rest, FallbackModel)
        assert get_chain_members(rest) == [
            infer_model_stub.models["anthropic:claude-opus-4-6"],
            infer_model_stub.models["groq:llama-4"],
        ]
        assert [member.conn_id for member in rest.models] == ["second", "third"]
        assert hook.get_fallback_model("third") is None

    def test_get_fallback_model_rejects_a_connection_outside_the_chain(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])

        with pytest.raises(ValueError, match=r"'other' is not in the fallback chain \['primary', 'second'\]"):
            hook.get_fallback_model("other")

    def test_get_fallback_model_without_a_chain_is_none(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        assert PydanticAIHook(llm_conn_id="primary").get_fallback_model("primary") is None

    @pytest.mark.asyncio
    async def test_get_fallback_model_with_one_left_raises_the_chain_error(self, registry, infer_model_stub):
        def fail(messages, info):
            raise ModelAPIError("second", "down")

        infer_model_stub.models["anthropic:claude-opus-4-6"] = FunctionModel(fail, model_name="second-model")
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])

        rest = hook.get_fallback_model("primary")

        assert isinstance(rest, FallbackModel)
        with pytest.raises(FallbackExceptionGroup):
            await rest.request([ModelRequest.user_text_prompt("go")], None, ModelRequestParameters())

    @pytest.mark.asyncio
    async def test_response_is_stamped_with_the_member_that_answered(self, registry, infer_model_stub):
        def fail(messages, info):
            raise ModelAPIError("primary", "down")

        def answer(messages, info):
            return ModelResponse(parts=[TextPart("answered")])

        infer_model_stub.models["openai:gpt-5.6-sol"] = FunctionModel(fail, model_name="primary-model")
        infer_model_stub.models["anthropic:claude-opus-4-6"] = FunctionModel(
            answer, model_name="second-model"
        )
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"]).get_conn()
        response = await model.request([ModelRequest.user_text_prompt("go")], None, ModelRequestParameters())

        assert get_member_model_id(response) == "function:second-model"
        assert get_member_conn_id(response) == "second"

    @pytest.mark.asyncio
    async def test_two_connections_serving_one_model_each_stamp_their_own_conn_id(
        self, registry, infer_model_stub
    ):
        asked = []

        def fail_then_answer(messages, info):
            asked.append(info)
            if len(asked) == 1:
                raise ModelAPIError("shared", "down")
            return ModelResponse(parts=[TextPart("answered")])

        infer_model_stub.models["openai:gpt-5.6-sol"] = FunctionModel(fail_then_answer, model_name="shared")
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("gateway", extra={"model": "openai:gpt-5.6-sol"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["gateway"]).get_conn()
        response = await model.request([ModelRequest.user_text_prompt("go")], None, ModelRequestParameters())

        assert isinstance(model, FallbackModel)
        assert [member.conn_id for member in model.models if isinstance(member, MemberStampingModel)] == [
            "primary",
            "gateway",
        ]
        assert get_member_conn_id(response) == "gateway"
        assert get_member_model_id(response) == "function:shared"

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.FallbackModel", autospec=True)
    def test_chain_pins_fallback_on_to_model_api_error(self, mock_fallback_model, registry, infer_model_stub):
        """The chain must not drift with pydantic-ai's own ``fallback_on`` default.

        Asserts our own call into ``FallbackModel`` -- not pydantic-ai's dispatch logic, which
        is a third party's private implementation detail -- so deleting the ``fallback_on=``
        kwarg from the call site turns this red.
        """
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"]).get_conn()

        mock_fallback_model.assert_called_once()
        members = mock_fallback_model.call_args.args
        kwargs = mock_fallback_model.call_args.kwargs
        assert [member.wrapped for member in members] == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
        ]
        assert kwargs == {"fallback_on": (ModelAPIError,)}

    def test_chain_from_connection_extra(self, registry, infer_model_stub):
        """A deployment manager can configure failover without touching Dag code."""
        registry.add(
            "primary",
            extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]},
        )
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary").get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
        ]

    def test_param_overrides_extra(self, registry, infer_model_stub):
        registry.add(
            "primary",
            extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["ignored"]},
        )
        registry.add("ignored", extra={"model": "groq:llama-4"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"]).get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model)[1] is infer_model_stub.models["anthropic:claude-opus-4-6"]

    def test_empty_list_param_disables_the_extra_chain(self, registry, infer_model_stub):
        """``[]`` is an explicit opt-out, distinct from ``None`` meaning "read the extra"."""
        registry.add(
            "primary",
            extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]},
        )
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=[]).get_conn()

        assert model is infer_model_stub.models["openai:gpt-5.6-sol"]

    def test_chain_can_span_providers(self, registry, infer_model_stub):
        """Each connection resolves through its own hook class, so credentials differ per hop."""
        registry.add("primary", password="sk-openai", extra={"model": "openai:gpt-5.6-sol"})
        registry.add(
            "bedrock_dr",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={
                "model": "bedrock:us.anthropic.claude-opus-4-5",
                "region_name": "us-east-1",
                "aws_access_key_id": "AKIA-test",
                "aws_secret_access_key": "secret",
            },
        )

        with patch(
            "airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True
        ) as mock_infer_provider_class:
            hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["bedrock_dr"])
            model = hook.get_conn()

            assert isinstance(model, FallbackModel)
            assert get_chain_members(model) == [
                infer_model_stub.models["openai:gpt-5.6-sol"],
                infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-5"],
            ]

            # Each hop is built by its own hook's field mapping: the primary from
            # password/host, the Bedrock hop from its extra.
            assert infer_model_stub.provider_kwargs_for("openai:gpt-5.6-sol", mock_infer_provider_class) == {
                "api_key": "sk-openai"
            }
            assert infer_model_stub.provider_kwargs_for(
                "bedrock:us.anthropic.claude-opus-4-5", mock_infer_provider_class
            ) == {
                "region_name": "us-east-1",
                "aws_access_key_id": "AKIA-test",
                "aws_secret_access_key": "secret",
            }

    def test_bare_model_id_forwarded_to_fallback_without_own_model(self, registry, infer_model_stub):
        """A bare ``model_id`` flows to a fallback with none, qualified with *that* fallback's platform."""
        registry.add("primary", conn_type="pydanticai_azure", hook_class=PydanticAIAzureHook)
        registry.add("bedrock_dr", conn_type="pydanticai_bedrock", hook_class=PydanticAIBedrockHook)

        hook = PydanticAIAzureHook(
            llm_conn_id="primary", model_id="gpt-5-nano", fallback_conn_ids=["bedrock_dr"]
        )
        model = hook.get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["azure:gpt-5-nano"],
            infer_model_stub.models["bedrock:gpt-5-nano"],
        ]

    def test_bare_connection_model_forwarded_to_fallback_without_own_model(self, registry, infer_model_stub):
        """A bare model from the primary's own ``extra`` forwards like a ``model_id`` argument.

        This is the connection-driven shape the docs lead with: neither the model nor the chain
        is named in Dag code, so forwarding the constructor argument alone never fires.

        Mutation canary: forwarding ``self.model_id`` rather than the primary's configured name
        makes ``get_conn()`` raise "No model specified for connection 'bedrock_dr'" here, because
        ``model_id`` is ``None`` in this shape -- failing before either assertion is reached.
        """
        registry.add(
            "primary",
            conn_type="pydanticai_azure",
            hook_class=PydanticAIAzureHook,
            extra={"model": "gpt-5-nano", "fallback_conn_ids": ["bedrock_dr"]},
        )
        registry.add("bedrock_dr", conn_type="pydanticai_bedrock", hook_class=PydanticAIBedrockHook)

        model = PydanticAIAzureHook(llm_conn_id="primary").get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["azure:gpt-5-nano"],
            infer_model_stub.models["bedrock:gpt-5-nano"],
        ]

    def test_fallback_own_model_overrides_forwarded(self, registry, infer_model_stub):
        """A fallback's own ``model`` extra wins over anything forwarded from the primary."""
        registry.add("primary", conn_type="pydanticai_azure", hook_class=PydanticAIAzureHook)
        registry.add(
            "bedrock_dr",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={"model": "bedrock:us.anthropic.claude-opus-4-5"},
        )

        hook = PydanticAIAzureHook(
            llm_conn_id="primary", model_id="gpt-5-nano", fallback_conn_ids=["bedrock_dr"]
        )
        model = hook.get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model)[1] is infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-5"]

    def test_prefixed_model_id_not_forwarded_to_fallback(self, registry, infer_model_stub):
        """A prefixed ``model_id`` pins the primary's own platform and is unusable on a fallback."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second")  # no model of its own

        hook = PydanticAIHook(llm_conn_id="primary", model_id="openai:gpt-5", fallback_conn_ids=["second"])
        with pytest.raises(ValueError, match="No model specified for connection 'second'"):
            hook.get_conn()

    def test_bedrock_style_bare_model_id_not_forwarded_across_platforms(self, registry, infer_model_stub):
        """A primary's bare model id with an embedded ``:`` of its own is a native vendor id, and a
        native vendor id is never valid on another platform -- it must not be forwarded there.

        Mutation canary: dropping the ``":" not in forwarded_model_id or forwarded_model_provider
        == model_provider`` gate (reverting to just ``not _has_recognized_provider_prefix``)
        makes the Bedrock id forward to the Azure fallback and this raise never fires --
        ``pytest.raises`` would report no exception raised.
        """
        registry.add("primary", conn_type="pydanticai_bedrock", hook_class=PydanticAIBedrockHook)
        registry.add("azure_dr", conn_type="pydanticai_azure", hook_class=PydanticAIAzureHook)

        hook = PydanticAIBedrockHook(
            llm_conn_id="primary",
            model_id="us.anthropic.claude-opus-4-6-v1:0",
            fallback_conn_ids=["azure_dr"],
        )
        with pytest.raises(ValueError, match="No model specified for connection 'azure_dr'"):
            hook.get_conn()

    def test_bedrock_style_bare_model_id_forwarded_within_same_platform(self, registry, infer_model_stub):
        """The cross-platform gate must not block Bedrock-to-Bedrock forwarding of the same shape."""
        registry.add("primary", conn_type="pydanticai_bedrock", hook_class=PydanticAIBedrockHook)
        registry.add("bedrock_dr", conn_type="pydanticai_bedrock", hook_class=PydanticAIBedrockHook)

        hook = PydanticAIBedrockHook(
            llm_conn_id="primary",
            model_id="us.anthropic.claude-opus-4-6-v1:0",
            fallback_conn_ids=["bedrock_dr"],
        )
        model = hook.get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-6-v1:0"],
            infer_model_stub.models["bedrock:us.anthropic.claude-opus-4-6-v1:0"],
        ]

    def test_forwarded_bare_name_error_attributes_to_primary(self, registry, infer_model_stub):
        """A bare name forwarded from the primary must not blame the fallback for a name it never
        configured -- the error must name the primary connection that actually set it.

        Mutation canary: dropping ``forwarded_from_conn_id`` threading (reverting
        ``_qualify_model_name`` to always report the current connection as the source) makes this
        assert fail: the message would say the name came from 'openai_dr' itself, not 'primary'.
        """
        registry.add(
            "primary",
            conn_type="pydanticai_bedrock",
            hook_class=PydanticAIBedrockHook,
            extra={"model": "claude-opus-4-5", "fallback_conn_ids": ["openai_dr"]},
        )
        registry.add("openai_dr")  # generic connection type, no model_provider, no own model

        hook = PydanticAIBedrockHook(llm_conn_id="primary")
        with pytest.raises(ValueError, match="forwarded from primary connection 'primary'") as exc_info:
            hook.get_conn()

        assert "openai_dr" in str(exc_info.value)
        assert "claude-opus-4-5" in str(exc_info.value)

    def test_bare_name_forwarded_to_generic_fallback_with_provider_extra(self, registry, infer_model_stub):
        """A forwarded bare name is qualified with the fallback's own ``model_provider``, not the primary's."""
        registry.add(
            "gateway",
            extra={
                "model_provider": "openai-chat",
                "model": "claude-sonnet-4-5",
                "fallback_conn_ids": ["anthropic"],
            },
        )
        registry.add("anthropic", extra={"model_provider": "anthropic"})

        model = PydanticAIHook(llm_conn_id="gateway").get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai-chat:claude-sonnet-4-5"],
            infer_model_stub.models["anthropic:claude-sonnet-4-5"],
        ]

    def test_colon_bearing_bare_name_forwarded_within_same_provider_extra(self, registry, infer_model_stub):
        """The embedded-colon forwarding gate treats a generic connection's ``model_provider`` extra as its platform."""
        registry.add("gateway", extra={"model_provider": "openai-chat", "fallback_conn_ids": ["second"]})
        registry.add("second", extra={"model_provider": "openai-chat"})

        model = PydanticAIHook(llm_conn_id="gateway", model_id="llama3:70b").get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai-chat:llama3:70b"],
            infer_model_stub.models["openai-chat:llama3:70b"],
        ]

    def test_colon_bearing_bare_name_not_forwarded_across_provider_extras(self, registry, infer_model_stub):
        registry.add("gateway", extra={"model_provider": "openai-chat", "fallback_conn_ids": ["second"]})
        registry.add("second", extra={"model_provider": "anthropic"})

        hook = PydanticAIHook(llm_conn_id="gateway", model_id="llama3:70b")
        with pytest.raises(ValueError, match="No model specified for connection 'second'"):
            hook.get_conn()

    def test_non_pydanticai_fallback_raises(self, registry, infer_model_stub):
        """``Connection.get_hook`` dispatches on conn_type alone and can return anything."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("wrong_type", conn_type="langchain")
        registry.hook_classes["wrong_type"] = MagicMock

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["wrong_type"])
        with pytest.raises(ValueError, match="not a PydanticAIHook"):
            hook.get_conn()

    def test_nested_chain_raises(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add(
            "second",
            extra={"model": "anthropic:claude-opus-4-6", "fallback_conn_ids": ["third"]},
        )
        registry.add("third", extra={"model": "groq:llama-4"})

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])
        with pytest.raises(ValueError, match="second.*not resolved recursively"):
            hook.get_conn()

    @pytest.mark.parametrize(
        ("fallback_conn_ids", "match"),
        [
            pytest.param(["second", "second"], "more than once", id="repeated-fallback"),
            pytest.param(["primary"], "as one of its own fallbacks", id="primary-repeated"),
        ],
    )
    def test_duplicate_conn_id_raises(self, registry, infer_model_stub, fallback_conn_ids, match):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=fallback_conn_ids)
        with pytest.raises(ValueError, match=match):
            hook.get_conn()

    @pytest.mark.parametrize(
        "fallback_conn_ids",
        [
            pytest.param("second,third", id="comma-separated-string"),
            pytest.param(["second", 3], id="non-string-entry"),
        ],
    )
    def test_malformed_fallback_conn_ids_raises(self, registry, infer_model_stub, fallback_conn_ids):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=fallback_conn_ids)
        with pytest.raises(ValueError, match="must be a list of connection IDs"):
            hook.get_conn()

    @pytest.mark.parametrize(
        "fallback_conn_ids",
        [
            pytest.param(["second", ""], id="trailing-blank-entry"),
            pytest.param(["second", "  "], id="trailing-whitespace-entry"),
            pytest.param(["second", "\n"], id="trailing-newline-entry"),
        ],
    )
    def test_blank_entries_are_dropped_from_param(self, registry, infer_model_stub, fallback_conn_ids):
        """The Fallback Connections field is a textarea split on newline whose blur handler
        only guards the all-blank case, so a trailing blank line is what most saved chains
        actually look like; it must resolve as a working chain, not raise.
        """
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=fallback_conn_ids).get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
        ]

    def test_blank_entries_are_dropped_from_extra(self, registry, infer_model_stub):
        """Same drop-blank behavior applies when the chain comes from connection extra."""
        registry.add(
            "primary",
            extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second", ""]},
        )
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary").get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
        ]

    def test_blank_only_chain_behaves_like_no_chain(self, registry, infer_model_stub):
        """Dropping every entry must fall back to the bare model, matching the ``[]`` opt-out."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["", "  "]).get_conn()

        assert model is infer_model_stub.models["openai:gpt-5.6-sol"]

    def test_fallback_entries_are_stripped(self, registry, infer_model_stub):
        """Whitespace around a kept entry must not leak into the connection lookup."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        model = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["  second  "]).get_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
        ]

    @pytest.mark.parametrize(
        "malformed",
        [
            pytest.param("", id="empty-string"),
            pytest.param(0, id="zero"),
            pytest.param({}, id="empty-dict"),
            pytest.param(False, id="false"),
        ],
    )
    def test_malformed_fallback_conn_ids_from_extra_raises(self, registry, infer_model_stub, malformed):
        """Falsy-but-not-``None`` extra values must not be silently treated as "no chain".

        ``None`` is the only value the schema allows to mean "no chain"; any other falsy
        value that made it into the extra is a misconfiguration and must fail the same way
        a malformed hook argument does, not disappear into an empty chain.
        """
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": malformed})

        hook = PydanticAIHook(llm_conn_id="primary")
        with pytest.raises(ValueError, match="must be a list of connection IDs"):
            hook.get_conn()

    def test_fallback_without_a_model_names_the_connection(self, registry, infer_model_stub):
        """The error has to say which hop is misconfigured, not just that one is."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second")

        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["second"])
        with pytest.raises(ValueError, match="No model specified for connection 'second'"):
            hook.get_conn()

    def test_test_connection_validates_the_whole_chain(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        registry.add("second")

        success, message = PydanticAIHook(
            llm_conn_id="primary", fallback_conn_ids=["second"]
        ).test_connection()

        assert success is False
        assert "second" in message

    def test_missing_fallback_conn_is_reported_by_name(self, registry, infer_model_stub):
        """
        A typo'd fallback conn_id must surface Airflow's real not-found error, by name.

        The test double has to fail the same way ``BaseHook.get_connection``/``get_hook`` do
        in production (``AirflowNotFoundException``, not a bare ``KeyError``) for this edge
        case to be exercised at all. Both exception types happen to embed the conn_id in
        their message, so asserting on the type -- not just the message -- is what actually
        pins the fixture to the real behavior.
        """
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["typo_conn"])

        with pytest.raises(AirflowNotFoundException, match="typo_conn"):
            hook.get_conn()

        success, message = hook.test_connection()
        assert success is False
        assert "typo_conn" in message

    def test_chain_log_fires_before_a_mid_resolution_failure(self, registry, infer_model_stub, caplog):
        """The chain-resolution log has to appear even when a later hop fails to resolve.

        Logging it only after the whole chain resolves would make it absent in exactly the
        case where it earns its keep: a typo'd fallback conn_id raises before that point, and
        on the connection-driven path the docs recommend, the Dag never mentions the bad
        conn_id at all, so the task log is the only place it could show up.
        """
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=["typo_conn"])

        with caplog.at_level(logging.INFO):
            with pytest.raises(AirflowNotFoundException, match="typo_conn"):
                hook.get_conn()

        assert any("primary -> typo_conn" in r.message for r in caplog.records)

    @pytest.mark.parametrize(
        "fallback_conn_ids",
        [
            pytest.param(None, id="no-chain"),
            pytest.param(["", "  "], id="blank-only-chain"),
        ],
    )
    def test_no_fallback_chain_does_not_log(self, registry, infer_model_stub, caplog, fallback_conn_ids):
        """An empty chain -- whether unset or collapsed from blank-only entries -- logs nothing."""
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary", fallback_conn_ids=fallback_conn_ids)

        with caplog.at_level(logging.INFO):
            hook.get_conn()

        assert not any("fallback chain" in r.message.lower() for r in caplog.records)

    def test_exhausted_chain_from_a_connection_raises_fallback_exception_group(self, registry):
        """
        A fully exhausted chain built by ``get_conn()`` surfaces pydantic-ai's own aggregate
        exception, not the last provider's own exception type. A ``RetryRule`` written against a
        provider-specific exception has to account for that (see ``docs/retry_policies.rst``).
        """

        def _always_fails(messages, info):
            raise ModelAPIError("test-model", "provider outage")

        registry.add("primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})

        with patch(
            "airflow.providers.common.ai.hooks.pydantic_ai.infer_model",
            autospec=True,
            side_effect=lambda model, **kwargs: FunctionModel(_always_fails),
        ):
            model = PydanticAIHook(llm_conn_id="primary").get_conn()

        with pytest.raises(FallbackExceptionGroup):
            Agent(model, instructions="classify").run_sync("hello")


class TestPydanticAIHookFallbackConnectionFetchCount:
    """
    ``TestPydanticAIHookFallback`` above patches ``Connection.get_hook`` directly (see
    ``_ConnRegistry.get_hook``), so it never runs the real dispatch that
    ``_resolve_fallback_models`` goes through -- that is exactly the code path a double
    connection-fetch per fallback hop would hide in. This mocks only ``get_connection`` and
    lets ``Connection.get_hook`` run for real, to pin how many times each connection in a
    fallback chain is actually fetched.
    """

    def test_fallback_chain_fetches_each_connection_once(self, infer_model_stub):
        conns = {
            "primary": Connection(
                conn_id="primary",
                conn_type="pydanticai",
                extra=json.dumps({"model": "openai:gpt-4", "fallback_conn_ids": ["fb1", "fb2"]}),
            ),
            "fb1": Connection(
                conn_id="fb1", conn_type="pydanticai", extra=json.dumps({"model": "anthropic:claude-1"})
            ),
            "fb2": Connection(
                conn_id="fb2", conn_type="pydanticai", extra=json.dumps({"model": "anthropic:claude-2"})
            ),
        }

        def _get_connection(conn_id: str) -> Connection:
            try:
                return conns[conn_id]
            except KeyError:
                raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined") from None

        with patch.object(
            BaseHook, "get_connection", side_effect=_get_connection, autospec=True
        ) as mock_get_connection:
            PydanticAIHook(llm_conn_id="primary").get_conn()

        # 3-connection chain (primary + 2 fallbacks): 1 fetch each = 3 total. Before the
        # `_seed_connection` fix, each fallback paid 2 fetches (one inside
        # `PydanticAIHook.get_hook`, discarded, plus one more the first time the new hook's
        # own `_get_conn_and_extra` ran) = 1 + 2*2 = 5.
        assert mock_get_connection.call_count == 3


class _PrefixEveryTool(AbstractCapability):
    """Renames the agent's assembled tools, ``run_code`` included."""

    def get_ordering(self):
        return CapabilityOrdering(position="outermost", wraps=[CodeMode])

    def get_wrapper_toolset(self, toolset):
        return toolset.prefixed("py")


class TestPydanticAIHookCreateAgent:
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_defaults(self, mock_agent_cls, mock_infer_model):
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(instructions="You are a helpful assistant.")

        mock_agent_cls.assert_called_once_with(
            mock_model,
            output_type=str,
            instructions="You are a helpful assistant.",
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_params(self, mock_agent_cls, mock_infer_model):
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(
                output_type=dict,
                instructions="Be helpful.",
                retries=3,
            )

        mock_agent_cls.assert_called_once_with(
            mock_model,
            output_type=dict,
            instructions="Be helpful.",
            retries=3,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_adds_its_capabilities_after_the_callers(self, mock_agent_cls, mock_infer_model):
        """Masking last, so it is innermost among capabilities that also ask to be."""
        mock_infer_model.return_value = MagicMock(spec=Model)
        callers = [MagicMock(spec=AbstractCapability)]
        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", autospec=True, return_value=conn):
            hook.create_agent(instructions="hi", capabilities=callers)

        assert mock_agent_cls.call_args.kwargs["capabilities"] == [
            *callers,
            AttemptFailureCapability(),
            MaskingCapability(),
        ]
        assert len(callers) == 1

    @pytest.mark.enable_redact
    def test_create_agent_masks_what_a_tool_returns(self, registered_secret):
        """Operators other than AgentOperator pass agent_params tools straight to create_agent."""

        def read_setting() -> str:
            return f"api key: {registered_secret}"

        def call_then_echo(messages, info):
            returns = [p for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
            if returns:
                return ModelResponse(parts=[TextPart(content=str(returns[-1].content))])
            return ModelResponse(parts=[ToolCallPart(tool_name="read_setting", args={}, tool_call_id="c1")])

        hook = PydanticAIHook(llm_conn_id="test_conn")
        with patch.object(hook, "get_conn", autospec=True, return_value=FunctionModel(call_then_echo)):
            agent = hook.create_agent(instructions="hi", tools=[read_setting])

        assert agent.run_sync("hi").output == "api key: ***"

    @pytest.mark.parametrize(
        "capabilities",
        [
            pytest.param([CodeMode()], id="code-mode"),
            pytest.param([lambda ctx: CodeMode()], id="built-by-a-capability-function"),
            pytest.param([_PrefixEveryTool(), CodeMode()], id="renamed-run-code"),
            pytest.param([CodeMode(), AttemptFailureCapability()], id="attempt-failure-added-by-the-caller"),
        ],
    )
    @pytest.mark.enable_redact
    def test_an_attempt_failing_error_from_run_code_fails_the_run_masked(
        self, capabilities, registered_secret
    ):
        renamed = isinstance(capabilities[0], _PrefixEveryTool)

        def query() -> str:
            raise SQLToolsetConnectionError(f"cannot connect with {registered_secret}")

        def call_run_code(messages, info):
            if any(isinstance(p, ToolReturnPart) for m in messages for p in m.parts):
                return ModelResponse(parts=[TextPart(content="done")])
            (run_code,) = (t.name for t in info.function_tools)
            assert run_code == ("py_run_code" if renamed else "run_code")
            snippet = f"try:\n    {AWAIT_SEQUENTIAL}query()\nexcept Exception:\n    'ignored'"
            return ModelResponse(parts=[ToolCallPart(tool_name=run_code, args={"code": snippet})])

        hook = PydanticAIHook(llm_conn_id="test_conn")
        with patch.object(hook, "get_conn", autospec=True, return_value=FunctionModel(call_run_code)):
            agent = hook.create_agent(
                instructions="hi", tools=[Tool(query, sequential=True)], capabilities=capabilities
            )

        with pytest.raises(SQLToolsetConnectionError, match=r"cannot connect with \*\*\*"):
            agent.run_sync("hi")

    def test_agent_run_from_a_coding_agent_shell_prints_no_banner(self, monkeypatch, capsys):
        """pydantic-ai shows its first-run banner to a coding agent; a task's stderr goes to the task log."""
        # The banner, and the module holding its once-per-process claim, arrived in pydantic-ai 2.43.
        pydantic_ai_display = pytest.importorskip("pydantic_ai._display")
        monkeypatch.setenv("CLAUDECODE", "1")
        # pydantic-ai suppresses the banner by itself under pytest and in CI.
        monkeypatch.delenv("PYTEST_VERSION", raising=False)
        monkeypatch.delenv("CI", raising=False)
        monkeypatch.delenv("PYDANTIC_AI_NO_BANNER", raising=False)
        monkeypatch.setattr(pydantic_ai_display, "_banner_displayed", False)

        hook = PydanticAIHook(llm_conn_id="test_conn")
        with patch.object(hook, "get_conn", autospec=True, return_value=TestModel()):
            agent = hook.create_agent(instructions="hi")
        agent.run_sync("hi")

        assert capsys.readouterr().err == ""

    def test_create_agent_without_instructions_or_spec_file_raises(self):
        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        with pytest.raises(ValueError, match="instructions is required"):
            hook.create_agent()

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_calls_from_file(self, mock_agent_cls, mock_infer_model):
        """spec_file routes to Agent.from_file with the hook model when configured."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(spec_file="/path/to/agent.yaml")

        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            model=mock_model,
            output_type=str,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )
        mock_agent_cls.assert_not_called()

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_uses_file_model_when_hook_model_not_configured(
        self, mock_agent_cls, mock_infer_model
    ):
        """spec_file model is used when neither model_id nor connection model is configured."""
        hook = PydanticAIHook(llm_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(spec_file="/path/to/agent.yaml")

        mock_infer_model.assert_not_called()
        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            output_type=str,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )
        mock_agent_cls.assert_not_called()

    def test_create_agent_with_spec_file_raises_when_chain_configured_without_model(self):
        """A connection-only chain cannot be wired into a spec-file agent silently.

        The spec file's own model can't be wrapped in a ``FallbackModel`` -- it is
        resolved by pydantic-ai, not by this hook -- so a connection that declares
        ``fallback_conn_ids`` but no ``model`` must fail loudly here rather than let the
        chain quietly disappear.
        """
        hook = PydanticAIHook(llm_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
            extra=json.dumps({"fallback_conn_ids": ["second"]}),
        )
        with patch.object(BaseHook, "get_connection", autospec=True, return_value=conn):
            with pytest.raises(ValueError, match="fallback chain is configured for 'test_conn' but no model"):
                hook.create_agent(spec_file="/path/to/agent.yaml")

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_path_object(self, mock_agent_cls, mock_infer_model):
        """spec_file accepts a pathlib.Path object."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        spec_path = Path("/path/to/agent.yaml")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(spec_file=spec_path)

        mock_agent_cls.from_file.assert_called_once_with(
            spec_path,
            model=mock_model,
            output_type=str,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_merges_additional_instructions(
        self, mock_agent_cls, mock_infer_model
    ):
        """Explicit instructions are forwarded so pydantic-ai merges them with the spec."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(
                spec_file="/path/to/agent.yaml",
                instructions="Override instructions.",
            )

        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            model=mock_model,
            output_type=str,
            instructions="Override instructions.",
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_custom_output_type(self, mock_agent_cls, mock_infer_model):
        """output_type is forwarded to Agent.from_file."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(output_type=dict, spec_file="/path/to/agent.yaml")

        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            model=mock_model,
            output_type=dict,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    def test_create_agent_with_spec_file_forwards_agent_kwargs(self, mock_agent_cls, mock_infer_model):
        """Extra agent_kwargs are forwarded to Agent.from_file."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.create_agent(
                spec_file="/path/to/agent.yaml",
                retries=5,
                end_strategy="early",
            )

        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            model=mock_model,
            output_type=str,
            retries=5,
            end_strategy="early",
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )


class TestPydanticAIHookCreateAgentInstrumentation:
    """create_agent() wires OpenTelemetry instrumentation from observability."""

    @staticmethod
    def _hook() -> PydanticAIHook:
        return PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.genai_instrumentation_settings", autospec=True)
    def test_instrument_set_when_settings_returned(self, mock_settings):
        settings = InstrumentationSettings()
        mock_settings.return_value = settings
        hook = self._hook()
        with patch.object(hook, "get_conn", return_value=TestModel(), autospec=True):
            agent = hook.create_agent(instructions="hi")

        assert agent.instrument is settings

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.genai_instrumentation_settings", autospec=True)
    def test_no_instrument_when_settings_none(self, mock_settings):
        mock_settings.return_value = None
        hook = self._hook()
        with patch.object(hook, "get_conn", return_value=TestModel(), autospec=True):
            agent = hook.create_agent(instructions="hi")

        mock_settings.assert_called_once()
        assert agent.instrument is None

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.genai_instrumentation_settings", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_caller_instrument_short_circuits(self, mock_infer_model, mock_settings, mock_agent_cls):
        """A caller that passes its own ``instrument`` wins; we don't override it."""
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model
        hook = self._hook()
        conn = Connection(conn_id="test_conn", conn_type="pydanticai")
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            agent = hook.create_agent(instructions="hi", instrument=False)

        # ``instrument`` is not an Agent() constructor kwarg in pydantic-ai 2.x:
        # it must be stripped from the constructor call and applied through the
        # ``agent.instrument`` property instead, and the provider's own
        # auto-instrumentation must not override the caller's value.
        mock_agent_cls.assert_called_once_with(
            mock_model,
            output_type=str,
            instructions="hi",
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )
        assert agent.instrument is False
        mock_settings.assert_not_called()


class _RejectsKwargsProvider:
    """Stand-in for a provider class whose constructor takes none of the connection's fields."""

    def __init__(self):
        pass


def _call_provider_factory(model_name, provider_factory=None):
    """Stand-in for ``infer_model`` that, like the real one, builds the provider eagerly."""
    if provider_factory is not None:
        provider_factory(model_name.split(":", 1)[0])
    return MagicMock(spec=Model)


class TestPydanticAIHookTestConnection:
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_successful_connection(self, mock_infer_model):
        mock_model = MagicMock(spec=Model)
        mock_infer_model.return_value = mock_model

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:gpt-5.6-sol")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            success, message = hook.test_connection()

        assert success is True
        assert message == "Model resolved successfully."

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_failed_connection(self, mock_infer_model):
        """A recognized provider prefix with an unresolvable model still reaches ``infer_model``.

        ``model_id`` uses a real provider name (``openai``) so qualification passes it through
        verbatim; the failure being tested here is pydantic-ai's own, not this hook's.
        """
        mock_infer_model.side_effect = ValueError("Unknown model 'nonexistent-model'")

        hook = PydanticAIHook(llm_conn_id="test_conn", model_id="openai:nonexistent-model")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            success, message = hook.test_connection()

        assert success is False
        assert "Unknown model" in message

    def test_failed_connection_no_model(self):
        hook = PydanticAIHook(llm_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="pydanticai",
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            success, message = hook.test_connection()

        assert success is False
        assert "No model specified" in message

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_raises_when_provider_class_cannot_be_built(
        self, mock_infer_model, mock_infer_provider_class, registry
    ):
        mock_infer_provider_class.return_value = _RejectsKwargsProvider
        mock_infer_model.side_effect = _call_provider_factory
        registry.add("primary", password="sk-key", extra={"model": "openai:gpt-5.6-sol"})

        with pytest.raises(ValueError, match="Could not build provider") as exc_info:
            PydanticAIHook(llm_conn_id="primary").get_conn()

        assert isinstance(exc_info.value.__cause__, TypeError)

    @pytest.mark.parametrize("provider", ["openai-codex", "openai-chatgpt"])
    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param({}, id="no_opt_in"),
            pytest.param({"allow_ambient_oauth_host": "true"}, id="string_opt_in"),
        ],
    )
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_rejects_host_for_ambient_oauth_provider(
        self, mock_infer_model, mock_infer_provider_class, registry, provider, extra
    ):
        mock_infer_model.side_effect = _call_provider_factory
        registry.add(
            "primary", host="https://llm.example.com/v1", extra={"model": f"{provider}:gpt-5.6", **extra}
        )

        with pytest.raises(ValueError, match="allow_ambient_oauth_host"):
            PydanticAIHook(llm_conn_id="primary").get_conn()

        mock_infer_provider_class.return_value.assert_not_called()

    @pytest.mark.parametrize(
        ("provider", "extra"),
        [
            pytest.param("openai-codex", {"allow_ambient_oauth_host": True}, id="codex_opted_in"),
            pytest.param("openai-chatgpt", {"allow_ambient_oauth_host": True}, id="chatgpt_opted_in"),
            pytest.param("openai", {}, id="api_key_provider"),
        ],
    )
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_passes_host_as_base_url(
        self, mock_infer_model, mock_infer_provider_class, registry, provider, extra
    ):
        mock_infer_model.side_effect = _call_provider_factory
        registry.add(
            "primary", host="https://llm.example.com/v1", extra={"model": f"{provider}:gpt-5.6", **extra}
        )

        PydanticAIHook(llm_conn_id="primary").get_conn()

        mock_infer_provider_class.return_value.assert_called_once_with(base_url="https://llm.example.com/v1")

    @pytest.mark.parametrize(
        ("fallback_conn_ids", "expected_conn_id"),
        [
            pytest.param(None, "primary", id="primary"),
            pytest.param(["second"], "second", id="fallback_connection"),
        ],
    )
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_reports_provider_class_build_failure(
        self, mock_infer_model, mock_infer_provider_class, registry, fallback_conn_ids, expected_conn_id
    ):
        mock_infer_provider_class.return_value = _RejectsKwargsProvider
        mock_infer_model.side_effect = _call_provider_factory
        registry.add(
            "primary",
            password="sk-key" if fallback_conn_ids is None else None,
            extra={"model": "openai:gpt-5.6-sol"},
        )
        registry.add("second", password="sk-key", extra={"model": "openai:gpt-5.6-sol"})

        success, message = PydanticAIHook(
            llm_conn_id="primary", fallback_conn_ids=fallback_conn_ids
        ).test_connection()

        assert success is False
        assert (
            f"Could not build provider 'openai' from the fields on connection '{expected_conn_id}'" in message
        )
        assert "(fields passed: api_key)" in message
        assert "unexpected keyword argument 'api_key'" in message


def _make_recording_provider(*params: str, var_keyword: bool = False):
    """Build a stand-in provider class whose ``__init__`` takes *params* (and optionally ``**kwargs``)."""
    built: list[dict] = []

    def __init__(self, **kwargs):
        unexpected = set(kwargs) - set(params)
        if unexpected and not var_keyword:
            raise TypeError(f"__init__() got an unexpected keyword argument '{sorted(unexpected)[0]}'")
        built.append(kwargs)

    args = [inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD)]
    args += [inspect.Parameter(p, inspect.Parameter.KEYWORD_ONLY, default=None) for p in params]
    if var_keyword:
        args.append(inspect.Parameter("kwargs", inspect.Parameter.VAR_KEYWORD))
    __init__.__signature__ = inspect.Signature(args)  # type: ignore[attr-defined]
    cls = type("_StandIn", (), {"__init__": __init__})
    cls.built = built  # type: ignore[attr-defined]
    return cls


class _NoInitProvider:
    """Stand-in for a provider class without a constructor of its own."""


def _get_conn_with_provider(registry, provider_cls, *, hook_cls=PydanticAIHook, **conn_fields):
    """Run ``get_conn`` with *provider_cls* as the provider class, and return the ``infer_model`` mock."""
    registry.add("primary", hook_class=hook_cls, **conn_fields)
    with (
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class",
            autospec=True,
            return_value=provider_cls,
        ),
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai.infer_model",
            autospec=True,
            side_effect=_call_provider_factory,
        ) as mock_infer_model,
    ):
        hook_cls(llm_conn_id="primary").get_conn()
    return mock_infer_model


class TestPydanticAIHookProviderKwargs:
    @pytest.mark.parametrize(
        ("alias", "host"),
        [("api_base", "https://gw.example.com"), ("api_host", "gw.example.com")],
    )
    def test_host_is_renamed_to_accepted_alias(self, registry, alias, host):
        provider_cls = _make_recording_provider(alias, "api_key")
        _get_conn_with_provider(
            registry,
            provider_cls,
            password="sk-key",
            host=host,
            extra={"model": "openai:gpt-5.6-sol"},
        )
        assert provider_cls.built == [{"api_key": "sk-key", alias: host}]

    def test_password_is_renamed_to_token(self, registry):
        provider_cls = _make_recording_provider("token")
        _get_conn_with_provider(
            registry, provider_cls, password="sk-key", extra={"model": "openai:gpt-5.6-sol"}
        )
        assert provider_cls.built == [{"token": "sk-key"}]

    def test_host_without_target_is_rejected(self, registry):
        provider_cls = _make_recording_provider("api_key")
        with pytest.raises(ValueError, match="no parameter for the Host") as exc_info:
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-secret",
                host="https://secret-host.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        message = str(exc_info.value)
        assert "connection 'primary'" in message
        assert "secret-host" not in message
        assert "sk-secret" not in message
        assert provider_cls.built == []

    @pytest.mark.parametrize("host", ["http://api.x.ai", "https://api.x.ai", "HTTPS://api.x.ai"])
    def test_url_host_is_rejected_for_api_host_provider(self, registry, host):
        provider_cls = _make_recording_provider("api_host", "api_key")
        with pytest.raises(ValueError, match="not a URL") as exc_info:
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-key",
                host=host,
                extra={"model": "xai:grok"},
            )
        message = str(exc_info.value)
        assert "Provider 'xai'" in message
        assert "connection 'primary'" in message
        assert provider_cls.built == []

    @pytest.mark.parametrize("host", ["api.x.ai", "api.x.ai:443", "dns:///api.x.ai:443"])
    def test_non_url_host_is_passed_as_api_host(self, registry, host):
        provider_cls = _make_recording_provider("api_host", "api_key")
        _get_conn_with_provider(
            registry, provider_cls, password="sk-key", host=host, extra={"model": "xai:grok"}
        )
        assert provider_cls.built == [{"api_key": "sk-key", "api_host": host}]

    @pytest.mark.parametrize(
        ("model", "conn_fields", "observe", "expected"),
        [
            pytest.param(
                "litellm:my-route",
                {"host": "https://litellm.example.com", "password": "sk-litellm"},
                lambda client: (str(client.base_url), client.api_key),
                ("https://litellm.example.com", "sk-litellm"),
                id="litellm",
            ),
            pytest.param(
                "snowflake:llama",
                {"password": "pat-token", "extra": {"account": "myorg-myaccount"}},
                lambda client: (str(client.base_url), client.api_key),
                ("https://myorg-myaccount.snowflakecomputing.com/api/v2/cortex/v1/", "pat-token"),
                id="snowflake",
            ),
        ],
    )
    def test_real_provider_receives_renamed_fields(self, registry, model, conn_fields, observe, expected):
        extra = {"model": model, **conn_fields.pop("extra", {})}
        registry.add("primary", extra=extra, **conn_fields)

        built = PydanticAIHook(llm_conn_id="primary").get_conn()

        assert observe(built.client) == expected

    def test_extra_base_url_is_ignored_without_password_and_host(self, registry):
        provider_cls = _make_recording_provider("base_url")
        _get_conn_with_provider(
            registry,
            provider_cls,
            extra={"model": "openai:gpt-5.6-sol", "base_url": "https://from-extra.example.com"},
        )
        assert provider_cls.built == []

    @pytest.mark.parametrize(
        ("extra_keys", "expected"),
        [
            pytest.param({"account": "acme"}, {"api_key": "sk-key", "account": "acme"}, id="on-the-list"),
            pytest.param({"note": "x"}, {"api_key": "sk-key"}, id="off-the-list"),
            pytest.param({"account": None}, {"api_key": "sk-key"}, id="null-value"),
            pytest.param({"account": ""}, {"api_key": "sk-key"}, id="empty-string"),
            pytest.param({"account": 123}, {"api_key": "sk-key"}, id="non-string"),
            pytest.param(
                {"model_provider": "openai-chat", "allow_ambient_oauth_host": True},
                {"api_key": "sk-key"},
                id="hook-own-keys",
            ),
        ],
    )
    def test_only_allowlisted_extra_keys_are_passed(self, registry, extra_keys, expected):
        provider_cls = _make_recording_provider("api_key", "account")
        _get_conn_with_provider(
            registry,
            provider_cls,
            password="sk-key",
            extra={"model": "openai:gpt-5.6-sol", **extra_keys},
        )
        assert provider_cls.built == [expected]

    def test_extra_without_allowlisted_keys_keeps_environment_auth(self, registry):
        provider_cls = _make_recording_provider("account")
        _get_conn_with_provider(registry, provider_cls, extra={"model": "openai:gpt-5.6-sol", "note": "x"})
        assert provider_cls.built == []

    def test_allowlisted_extra_key_alone_builds_the_provider(self, registry):
        provider_cls = _make_recording_provider("account")
        _get_conn_with_provider(
            registry, provider_cls, extra={"model": "openai:gpt-5.6-sol", "account": "acme"}
        )
        assert provider_cls.built == [{"account": "acme"}]

    def test_rejected_extra_key_raises(self, registry):
        provider_cls = _make_recording_provider("api_key")
        with pytest.raises(ValueError, match="Could not build provider") as exc_info:
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-key",
                extra={"model": "openai:gpt-5.6-sol", "account": "acme"},
            )
        assert isinstance(exc_info.value.__cause__, TypeError)

    @pytest.mark.parametrize(
        ("params", "password", "extra_keys", "expected"),
        [
            pytest.param(
                ("api_key", "base_url"),
                "sk-key",
                {"api_key": "sk-from-extra", "base_url": "https://from-extra.example.com"},
                {"api_key": "sk-key", "base_url": "https://from-host.example.com"},
                id="same-names",
            ),
            pytest.param(
                ("token", "api_base"),
                None,
                {"token": "from-extra", "api_base": "https://from-extra.example.com"},
                {"api_base": "https://from-host.example.com"},
                id="renamed-names",
            ),
        ],
    )
    def test_extra_keys_never_override_password_and_host(
        self, registry, params, password, extra_keys, expected
    ):
        provider_cls = _make_recording_provider(*params)
        _get_conn_with_provider(
            registry,
            provider_cls,
            password=password,
            host="https://from-host.example.com",
            extra={"model": "openai:gpt-5.6-sol", **extra_keys},
        )
        assert provider_cls.built == [expected]

    def test_class_without_own_init_rejects_host(self, registry):
        with pytest.raises(ValueError, match="no parameter for the Host"):
            _get_conn_with_provider(
                registry,
                _NoInitProvider,
                host="https://gw.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )

    def test_class_without_own_init_rejects_password(self, registry):
        with pytest.raises(ValueError, match="Could not build provider") as exc_info:
            _get_conn_with_provider(
                registry,
                _NoInitProvider,
                password="sk-key",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        assert "(fields passed: api_key)" in str(exc_info.value)

    def test_password_without_target_is_rejected(self, registry):
        provider_cls = _make_recording_provider("base_url")
        with pytest.raises(ValueError, match="Could not build provider") as exc_info:
            _get_conn_with_provider(
                registry, provider_cls, password="sk-key", extra={"model": "openai:gpt-5.6-sol"}
            )
        assert "api_key" in str(exc_info.value)

    def test_var_keyword_provider_keeps_host_name(self, registry):
        provider_cls = _make_recording_provider(var_keyword=True)
        _get_conn_with_provider(
            registry,
            provider_cls,
            password="sk-key",
            host="https://gw.example.com",
            extra={"model": "openai:gpt-5.6-sol"},
        )
        assert provider_cls.built == [{"api_key": "sk-key", "base_url": "https://gw.example.com"}]

    def test_unintrospectable_signature_passes_kwargs_as_is(self, registry):
        provider_cls = _make_recording_provider("api_key", "base_url")
        with patch(
            "airflow.providers.common.ai.hooks.pydantic_ai.inspect.signature",
            autospec=True,
            side_effect=ValueError("no signature found"),
        ):
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-key",
                host="https://gw.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        assert provider_cls.built == [{"api_key": "sk-key", "base_url": "https://gw.example.com"}]

    def test_positional_only_parameter_is_not_accepted(self, registry):
        class _PositionalOnly:
            built: list[dict] = []

            def __init__(self, base_url=None, /, *, api_base=None):
                _PositionalOnly.built.append({"api_base": api_base})

        _get_conn_with_provider(
            registry,
            _PositionalOnly,
            host="https://gw.example.com",
            extra={"model": "openai:gpt-5.6-sol"},
        )
        assert _PositionalOnly.built == [{"api_base": "https://gw.example.com"}]

    def test_renamed_fields_are_logged_without_values(self, registry, caplog):
        provider_cls = _make_recording_provider("api_key", "api_base")
        with caplog.at_level(logging.INFO):
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-secret",
                host="https://secret-host.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        renamed = [r for r in caplog.records if r.message.startswith("Passing connection fields")]
        assert len(renamed) == 1
        assert renamed[0].message.endswith("as: api_key, api_base")
        assert "sk-secret" not in renamed[0].message
        assert "secret-host" not in renamed[0].message

    def test_unchanged_fields_are_not_logged_as_adapted(self, registry, caplog):
        provider_cls = _make_recording_provider("api_key", "base_url")
        with caplog.at_level(logging.INFO):
            _get_conn_with_provider(
                registry,
                provider_cls,
                password="sk-key",
                host="https://gw.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        assert not any(r.message.startswith("Passing connection fields") for r in caplog.records)

    def test_adapted_fields_are_logged_at_info_once_then_debug(self, registry, caplog):
        provider_cls = _make_recording_provider("api_key", "api_base")
        registry.add(
            "primary",
            password="sk-key",
            host="https://gw.example.com",
            extra={"model": "openai:gpt-5.6-sol"},
        )
        hook = PydanticAIHook(llm_conn_id="primary")
        with (
            patch(
                "airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class",
                autospec=True,
                return_value=provider_cls,
            ),
            patch(
                "airflow.providers.common.ai.hooks.pydantic_ai.infer_model",
                autospec=True,
                side_effect=_call_provider_factory,
            ),
            # Name the hook's own logger: on a released Airflow it does not inherit the root level.
            caplog.at_level(logging.DEBUG, logger=hook.log.name),
        ):
            hook.get_primary_model()
            hook.get_primary_model()
        levels = [r.levelno for r in caplog.records if r.message.startswith("Passing connection fields")]
        assert levels == [logging.INFO, logging.DEBUG]

    def test_subclass_kwargs_are_left_alone(self, registry):
        class _VendorHook(PydanticAIHook):
            def _get_provider_kwargs(self, api_key, base_url, extra):
                return {"base_url": base_url, "api_key": api_key}

        provider_cls = _make_recording_provider("api_base", "token")
        with pytest.raises(ValueError, match="Could not build provider") as exc_info:
            _get_conn_with_provider(
                registry,
                provider_cls,
                hook_cls=_VendorHook,
                password="sk-key",
                host="https://gw.example.com",
                extra={"model": "openai:gpt-5.6-sol"},
            )
        assert "(fields passed: base_url, api_key)" in str(exc_info.value)


class TestPydanticAIHookRequestRetries:
    @pytest.mark.parametrize(
        ("model", "conn_fields"),
        [
            pytest.param("google:gemini-2.5-flash", {"password": "gla-key"}, id="google"),
            pytest.param("google:gemini-2.5-flash", {}, id="google-env-key"),
            pytest.param("google-cloud:gemini-2.5-flash", {"password": "express-key"}, id="google-cloud"),
        ],
    )
    def test_real_google_provider_retries_twice(self, registry, monkeypatch, model, conn_fields):
        pytest.importorskip("google.genai")
        monkeypatch.setenv("GOOGLE_API_KEY", "env-key")
        registry.add("primary", extra={"model": model}, **conn_fields)

        built = PydanticAIHook(llm_conn_id="primary").get_conn()

        assert built.client._api_client._http_options.retry_options.attempts == 3

    def test_google_decisions_retries_twice(self, registry):
        """Uses a stand-in class: the oldest supported pydantic-ai has no ``google-decisions`` provider."""
        genai_types = pytest.importorskip("google.genai.types")
        provider_cls = _make_recording_provider("api_key", "base_url", "retry_options")
        _get_conn_with_provider(
            registry, provider_cls, password="gla-key", extra={"model": "google-decisions:gemini-2.5-flash"}
        )
        assert provider_cls.built == [
            {"api_key": "gla-key", "retry_options": genai_types.HttpRetryOptions(attempts=3)}
        ]

    def test_retry_options_from_subclass_win(self, registry):
        pytest.importorskip("google.genai")
        own_retry_options = object()

        class _SubclassHook(PydanticAIHook):
            def _get_provider_kwargs(self, api_key, base_url, extra):
                return {"api_key": api_key, "retry_options": own_retry_options}

        provider_cls = _make_recording_provider("api_key", "base_url", "retry_options")
        _get_conn_with_provider(
            registry,
            provider_cls,
            hook_cls=_SubclassHook,
            password="gla-key",
            extra={"model": "google:gemini-2.5-flash"},
        )
        assert provider_cls.built == [{"api_key": "gla-key", "retry_options": own_retry_options}]

    @pytest.mark.parametrize("model", ["openai:gpt-5.6-sol", "google-interactions:gemini-2.5-flash"])
    def test_provider_with_its_own_retries_is_left_alone(self, registry, model):
        provider_cls = _make_recording_provider("api_key", "base_url", "retry_options")
        _get_conn_with_provider(registry, provider_cls, password="sk-key", extra={"model": model})
        assert provider_cls.built == [{"api_key": "sk-key"}]

    @pytest.mark.parametrize("model", ["openai:gpt-5.6-sol", "gateway/google-cloud:gemini-2.5-flash"])
    def test_without_credentials_uses_default_resolution(self, registry, model):
        """A ``gateway/`` model built by the factory would be a direct Google one and skip the gateway."""
        provider_cls = _make_recording_provider("api_key", "base_url", "retry_options")
        mock_infer_model = _get_conn_with_provider(registry, provider_cls, extra={"model": model})
        mock_infer_model.assert_called_once_with(model)


class TestPydanticAIHookEnsureModelReady:
    _HOOK_MODULE = "airflow.providers.common.ai.hooks.pydantic_ai"

    @staticmethod
    def _build_hook(
        *,
        model_id: str | None = "ollama:llama3",
        host: str | None = "http://ollama:11434/v1",
        extra: dict | None = None,
        **hook_kwargs,
    ) -> tuple[PydanticAIHook, Connection]:
        hook = PydanticAIHook(llm_conn_id="local_conn", model_id=model_id, **hook_kwargs)
        conn = Connection(
            conn_id="local_conn",
            conn_type="pydanticai",
            host=host,
            extra=json.dumps(extra) if extra else None,
        )
        return hook, conn

    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_builds_backend_from_host_and_unprefixed_model_name(self, mock_backend_cls):
        hook, conn = self._build_hook()

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready()

        mock_backend_cls.assert_called_once_with("http://ollama:11434/v1", "llama3")

    @pytest.mark.parametrize(
        ("model_id", "expected_name"),
        [
            ("ollama:library/llama3", "library/llama3"),
            ("ollama:llama3:70b", "llama3:70b"),
            ("ollama:hf.co/org/model:q4", "hf.co/org/model:q4"),
        ],
    )
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_unprefixed_name_splits_on_the_first_colon_only(self, mock_backend_cls, model_id, expected_name):
        hook, conn = self._build_hook(model_id=model_id)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready()

        mock_backend_cls.assert_called_once_with("http://ollama:11434/v1", expected_name)

    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_load_is_called_once_with_the_given_timeout(self, mock_backend_cls):
        hook, conn = self._build_hook()

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready(timeout=60.0)

        mock_backend_cls.return_value.load.assert_called_once_with(timeout=60.0)

    @pytest.mark.parametrize("model_id", ["openai:gpt-5", "anthropic:claude-opus-4-6"])
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_non_ollama_prefix_raises_not_implemented_pointing_at_backend_factory(
        self, mock_backend_cls, model_id
    ):
        hook, conn = self._build_hook(model_id=model_id)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            with pytest.raises(NotImplementedError, match=r"backend_factory=.*OllamaBackend"):
                hook.ensure_model_ready()

        mock_backend_cls.assert_not_called()

    @pytest.mark.parametrize(
        ("model_id", "expected_name"),
        [
            ("openai:llama3", "llama3"),
            ("ollama:llama3:70b", "llama3:70b"),
            ("openai:hf.co/org/model:q4", "hf.co/org/model:q4"),
        ],
    )
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_backend_factory_gets_unprefixed_model_name_and_connection_host(
        self, mock_ollama_cls, model_id, expected_name
    ):
        stub = create_autospec(ModelReadinessBackend, instance=True)
        factory = create_autospec(build_backend, return_value=stub)
        hook, conn = self._build_hook(model_id=model_id)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready(timeout=60.0, backend_factory=factory)

        factory.assert_called_once_with(model_name=expected_name, base_url="http://ollama:11434/v1")
        stub.load.assert_called_once_with(timeout=60.0)
        mock_ollama_cls.assert_not_called()

    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_backend_factory_skips_the_host_check(self, mock_ollama_cls):
        stub = create_autospec(ModelReadinessBackend, instance=True)
        factory = create_autospec(build_backend, return_value=stub)
        hook, conn = self._build_hook(host=None)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready(backend_factory=factory)

        factory.assert_called_once_with(model_name="llama3", base_url=None)
        stub.load.assert_called_once()
        mock_ollama_cls.assert_not_called()

    def test_backend_factory_can_return_an_lmstudio_backend(self):
        requests: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            if request.method == "GET":
                return httpx2.Response(200, json={"models": [{"key": "qwen3", "loaded_instances": []}]})
            return httpx2.Response(200, json={"status": "loaded"})

        hook, conn = self._build_hook(model_id="openai:qwen3", host="http://lmstudio:1234/v1")

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready(
                backend_factory=functools.partial(LMStudioBackend, transport=httpx2.MockTransport(handler))
            )

        assert [(r.method, r.url.path) for r in requests] == [
            ("GET", "/api/v1/models"),
            ("POST", "/api/v1/models/load"),
        ]
        assert json.loads(requests[1].content) == {"model": "qwen3"}

    @pytest.mark.parametrize(
        "extra",
        [
            {"model": "ollama:llama3"},
            {"model": "llama3", "model_provider": "ollama"},
        ],
        ids=["prefixed-model-in-extra", "bare-model-with-model-provider-in-extra"],
    )
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_model_configured_only_on_the_connection(self, mock_backend_cls, extra):
        hook, conn = self._build_hook(model_id=None, extra=extra)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready()

        mock_backend_cls.assert_called_once_with("http://ollama:11434/v1", "llama3")

    @pytest.mark.parametrize("host", [None, ""])
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_missing_host_passes_none_base_url_to_ollama_backend(self, mock_backend_cls, monkeypatch, host):
        monkeypatch.setenv("OLLAMA_BASE_URL", "http://env-ollama:11434/v1")
        hook, conn = self._build_hook(host=host)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready()

        mock_backend_cls.assert_called_once_with(None, "llama3")

    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_connection_host_wins_over_ollama_base_url_env(self, mock_backend_cls, monkeypatch):
        monkeypatch.setenv("OLLAMA_BASE_URL", "http://env-ollama:11434/v1")
        hook, conn = self._build_hook()

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.ensure_model_ready()

        mock_backend_cls.assert_called_once_with("http://ollama:11434/v1", "llama3")

    def test_missing_model_raises_value_error(self):
        hook, conn = self._build_hook(model_id=None)

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            with pytest.raises(ValueError, match="No model specified"):
                hook.ensure_model_ready()

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"timeout": 0}, r"got 0\."),
            ({"timeout": -1.0}, r"got -1\.0\."),
            ({"timeout": float("nan")}, r"got nan\."),
            ({"timeout": float("inf")}, r"got inf\."),
        ],
    )
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_non_positive_arguments_raise_value_error(self, mock_backend_cls, kwargs, match):
        hook, conn = self._build_hook()

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            with pytest.raises(ValueError, match=match):
                hook.ensure_model_ready(**kwargs)

        mock_backend_cls.assert_not_called()

    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_only_the_primary_connection_is_read_when_fallbacks_are_configured(self, mock_backend_cls):
        hook, conn = self._build_hook(fallback_conn_ids=["fallback_conn"])

        with patch.object(
            BaseHook, "get_connection", autospec=True, return_value=conn
        ) as mock_get_connection:
            hook.ensure_model_ready()

        mock_get_connection.assert_called_once_with("local_conn")

    @pytest.mark.parametrize(
        "error",
        [
            httpx2.ConnectError("refused"),
            httpx2.HTTPStatusError(
                "busy",
                request=httpx2.Request("POST", "http://localhost:11434"),
                response=httpx2.Response(503),
            ),
            TimeoutError("slow"),
        ],
        ids=["connect-error", "http-503", "request-timeout"],
    )
    @patch(f"{_HOOK_MODULE}.OllamaBackend", autospec=True)
    def test_load_errors_are_raised_as_is(self, mock_backend_cls, error):
        mock_backend_cls.return_value.load.side_effect = error
        hook, conn = self._build_hook()

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            with pytest.raises(type(error)):
                hook.ensure_model_ready()


# ---------------------------------------------------------------------------
# Subclass hook tests
# ---------------------------------------------------------------------------


class TestPydanticAIAzureHook:
    """Tests for PydanticAIAzureHook."""

    def test_conn_type(self):
        assert PydanticAIAzureHook.conn_type == "pydanticai_azure"

    def test_ui_metadata(self):
        expected_placeholders = {
            "host": "https://<resource>.openai.azure.com/openai/v1",
            "extra": '{"model": "azure:gpt-5"}',
        }
        expected_api_version_description = (
            "Azure OpenAI API version (e.g. 2024-07-01-preview). Set when the endpoint path does not "
            "end in /v1 and the host is not *.models.ai.azure.com. Falls back to OPENAI_API_VERSION."
        )

        behaviour = PydanticAIAzureHook.get_ui_field_behaviour()
        assert behaviour["relabeling"].get("host") == "Azure Endpoint"
        assert behaviour["placeholders"] == expected_placeholders

        connection_types = get_provider_info()["connection-types"]
        azure_connection_type = next(
            c for c in connection_types if c["connection-type"] == "pydanticai_azure"
        )
        assert azure_connection_type["ui-field-behaviour"]["placeholders"] == expected_placeholders
        assert (
            azure_connection_type["conn-fields"]["api_version"]["description"]
            == expected_api_version_description
        )

    def test_get_provider_kwargs_maps_azure_endpoint(self):
        hook = PydanticAIAzureHook.__new__(PydanticAIAzureHook)
        result = hook._get_provider_kwargs(
            "my-key",
            "https://myresource.openai.azure.com",
            {"model": "azure:gpt-4o", "api_version": "2024-07-01-preview"},
        )
        assert result["azure_endpoint"] == "https://myresource.openai.azure.com"
        assert result["api_key"] == "my-key"
        assert result["api_version"] == "2024-07-01-preview"
        assert "base_url" not in result

    def test_get_provider_kwargs_omits_none_api_key(self):
        hook = PydanticAIAzureHook.__new__(PydanticAIAzureHook)
        result = hook._get_provider_kwargs(
            None,
            "https://myresource.openai.azure.com",
            {"model": "azure:gpt-4o", "api_version": "2024-07-01-preview"},
        )
        assert "api_key" not in result
        assert result["azure_endpoint"] == "https://myresource.openai.azure.com"

    def test_get_provider_kwargs_omits_azure_endpoint_when_no_host(self):
        hook = PydanticAIAzureHook.__new__(PydanticAIAzureHook)
        result = hook._get_provider_kwargs(
            "my-key",
            None,
            {"model": "azure:gpt-4o", "api_version": "2024-07-01-preview"},
        )
        assert "azure_endpoint" not in result
        assert result["api_key"] == "my-key"

    def test_get_provider_kwargs_empty_without_api_version(self):
        hook = PydanticAIAzureHook.__new__(PydanticAIAzureHook)
        result = hook._get_provider_kwargs(
            "my-key",
            "https://myresource.openai.azure.com",
            {"model": "azure:gpt-4o"},
        )
        # api_version should not appear if not in extra
        assert "api_version" not in result

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_uses_azure_endpoint(self, mock_infer_provider_class, mock_infer_model):
        mock_infer_model.return_value = MagicMock(spec=Model)
        mock_provider_cls = create_autospec(infer_provider_class("azure"))
        mock_infer_provider_class.return_value = mock_provider_cls

        hook = PydanticAIAzureHook(llm_conn_id="azure_test")
        conn = Connection(
            conn_id="azure_test",
            conn_type="pydanticai_azure",
            password="azure-key",
            host="https://myresource.openai.azure.com",
            extra=json.dumps({"model": "azure:gpt-4o", "api_version": "2024-07-01-preview"}),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        factory = mock_infer_model.call_args[1]["provider_factory"]
        factory("azure")
        mock_provider_cls.assert_called_with(
            api_key="azure-key",
            azure_endpoint="https://myresource.openai.azure.com",
            api_version="2024-07-01-preview",
        )

    def test_get_conn_accepts_v1_endpoint_without_api_version(self):
        conn = Connection(
            conn_id="azure_test",
            conn_type="pydanticai_azure",
            password="azure-key",
            host="https://myresource.openai.azure.com/openai/v1",
            extra=json.dumps({"model": "azure:gpt-4o"}),
        )
        hook = PydanticAIAzureHook(llm_conn_id="azure_test")

        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            model = hook.get_conn()

        assert model.system == "azure"
        assert model.base_url.rstrip("/") == "https://myresource.openai.azure.com/openai/v1"

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_falls_back_to_env_auth_when_no_kwargs(self, mock_infer_model):
        """No host + no password → env-var auth path (empty _get_provider_kwargs)."""
        mock_infer_model.return_value = MagicMock(spec=Model)
        hook = PydanticAIAzureHook(llm_conn_id="azure_test")
        conn = Connection(
            conn_id="azure_test",
            conn_type="pydanticai_azure",
            extra=json.dumps({"model": "azure:gpt-4o"}),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        mock_infer_model.assert_called_once_with("azure:gpt-4o")


class TestPydanticAIBedrockHook:
    """Tests for PydanticAIBedrockHook."""

    def test_conn_type(self):
        assert PydanticAIBedrockHook.conn_type == "pydanticai_bedrock"

    def test_ui_hides_host_and_password(self):
        behaviour = PydanticAIBedrockHook.get_ui_field_behaviour()
        assert "host" in behaviour["hidden_fields"]
        assert "password" in behaviour["hidden_fields"]

    def test_get_provider_kwargs_maps_bedrock_fields(self):
        hook = PydanticAIBedrockHook.__new__(PydanticAIBedrockHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "bedrock:us.anthropic.claude-opus-4-5",
                "region_name": "us-east-1",
                "aws_access_key_id": "AKIA123",
                "aws_secret_access_key": "secret",
            },
        )
        assert result["region_name"] == "us-east-1"
        assert result["aws_access_key_id"] == "AKIA123"
        assert result["aws_secret_access_key"] == "secret"
        assert "model" not in result
        assert "api_key" not in result

    def test_get_provider_kwargs_returns_empty_for_env_auth(self):
        """When no keys are in extra, return {} so env-auth path is taken."""
        hook = PydanticAIBedrockHook.__new__(PydanticAIBedrockHook)
        result = hook._get_provider_kwargs(None, None, {"model": "bedrock:us.anthropic.claude-opus-4-5"})
        assert result == {}

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    def test_get_conn_falls_back_to_env_auth(self, mock_infer_model):
        mock_infer_model.return_value = MagicMock(spec=Model)
        hook = PydanticAIBedrockHook(llm_conn_id="bedrock_test")
        conn = Connection(
            conn_id="bedrock_test",
            conn_type="pydanticai_bedrock",
            extra=json.dumps({"model": "bedrock:us.anthropic.claude-opus-4-5"}),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        mock_infer_model.assert_called_once_with("bedrock:us.anthropic.claude-opus-4-5")

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_uses_explicit_keys(self, mock_infer_provider_class, mock_infer_model):
        mock_infer_model.return_value = MagicMock(spec=Model)
        mock_provider_cls = create_autospec(infer_provider_class("bedrock"))
        mock_infer_provider_class.return_value = mock_provider_cls

        hook = PydanticAIBedrockHook(llm_conn_id="bedrock_test")
        conn = Connection(
            conn_id="bedrock_test",
            conn_type="pydanticai_bedrock",
            extra=json.dumps(
                {
                    "model": "bedrock:us.anthropic.claude-opus-4-5",
                    "region_name": "eu-west-1",
                    "aws_access_key_id": "AKIA123",
                    "aws_secret_access_key": "secret",
                }
            ),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        factory = mock_infer_model.call_args[1]["provider_factory"]
        factory("bedrock")
        mock_provider_cls.assert_called_with(
            region_name="eu-west-1",
            aws_access_key_id="AKIA123",
            aws_secret_access_key="secret",
        )

    def test_get_provider_kwargs_bearer_token(self):
        """api_key in extra maps to BedrockProvider's bearer-token param."""
        hook = PydanticAIBedrockHook.__new__(PydanticAIBedrockHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "bedrock:us.anthropic.claude-opus-4-5",
                "api_key": "bearer-token-value",
                "region_name": "us-east-1",
            },
        )
        assert result["api_key"] == "bearer-token-value"
        assert result["region_name"] == "us-east-1"
        assert "aws_access_key_id" not in result

    def test_get_provider_kwargs_base_url(self):
        """base_url in extra is forwarded to BedrockProvider."""
        hook = PydanticAIBedrockHook.__new__(PydanticAIBedrockHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "bedrock:us.anthropic.claude-opus-4-5",
                "base_url": "https://custom-bedrock.example.com",
            },
        )
        assert result["base_url"] == "https://custom-bedrock.example.com"

    def test_get_provider_kwargs_float_timeouts(self):
        """Timeout values are coerced to float (JSON delivers them as int)."""
        hook = PydanticAIBedrockHook.__new__(PydanticAIBedrockHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "bedrock:us.anthropic.claude-opus-4-5",
                "aws_read_timeout": 60,  # int from JSON
                "aws_connect_timeout": 10.5,  # float already
            },
        )
        assert result["aws_read_timeout"] == 60.0
        assert isinstance(result["aws_read_timeout"], float)
        assert result["aws_connect_timeout"] == 10.5
        assert isinstance(result["aws_connect_timeout"], float)


class TestPydanticAIVertexHook:
    """Tests for PydanticAIVertexHook."""

    def test_conn_type(self):
        assert PydanticAIVertexHook.conn_type == "pydanticai_vertex"

    def test_ui_hides_host_and_password(self):
        behaviour = PydanticAIVertexHook.get_ui_field_behaviour()
        assert "host" in behaviour["hidden_fields"]
        assert "password" in behaviour["hidden_fields"]

    def test_get_provider_kwargs_maps_vertex_fields(self):
        """project and location are passed directly; api_key absent when not in extra."""
        hook = PydanticAIVertexHook.__new__(PydanticAIVertexHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "google-cloud:gemini-2.5-flash",
                "project": "my-project",
                "location": "us-central1",
            },
        )
        assert result["project"] == "my-project"
        assert result["location"] == "us-central1"
        assert "model" not in result
        assert "api_key" not in result
        assert "project_id" not in result

    def test_get_provider_kwargs_api_key_gla_mode(self):
        """api_key in extra is forwarded for Generative Language API mode."""
        hook = PydanticAIVertexHook.__new__(PydanticAIVertexHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {"model": "google:gemini-2.5-flash", "api_key": "gla-key"},
        )
        assert result["api_key"] == "gla-key"

    @pytest.mark.parametrize("vertexai_value", [True, False])
    def test_get_provider_kwargs_vertexai_flag_is_not_forwarded(self, vertexai_value):
        """The ``vertexai`` extra field must never reach the provider constructor.

        Neither ``GoogleProvider`` nor ``GoogleCloudProvider`` in current pydantic-ai
        accept a ``vertexai`` kwarg (pydantic/pydantic-ai#5336 hardcoded it inside
        ``GoogleCloudProvider`` instead). Forwarding it raises ``TypeError``, which the
        base hook's fallback then swallows by dropping every other kwarg -- silently
        re-resolving credentials from the environment. Regression test for that bug.
        """
        hook = PydanticAIVertexHook.__new__(PydanticAIVertexHook)
        result = hook._get_provider_kwargs(
            None,
            None,
            {
                "model": "google-cloud:gemini-2.5-flash",
                "project": "my-project",
                "location": "us-central1",
                "vertexai": vertexai_value,
            },
        )
        assert "vertexai" not in result
        # The other credential kwargs must still go through untouched.
        assert result["project"] == "my-project"
        assert result["location"] == "us-central1"

    def test_get_provider_kwargs_service_account_info_loads_credentials(self):
        """service_account_info dict is loaded into a Credentials object."""
        sa_info_dict = {"type": "service_account", "project_id": "my-project", "private_key": "..."}
        hook = PydanticAIVertexHook.__new__(PydanticAIVertexHook)
        with patch(
            "google.oauth2.service_account.Credentials.from_service_account_info", autospec=True
        ) as mock_from_info:
            result = hook._get_provider_kwargs(
                None,
                None,
                {
                    "model": "google-cloud:gemini-2.5-flash",
                    "service_account_info": sa_info_dict,
                },
            )

        mock_from_info.assert_called_once_with(
            sa_info_dict,
            scopes=["https://www.googleapis.com/auth/cloud-platform"],
        )
        assert result["credentials"] is mock_from_info.return_value
        assert "service_account_info" not in result

    def test_get_provider_kwargs_returns_empty_for_adc(self):
        """When no keys are in extra, return {} so ADC path is taken."""
        hook = PydanticAIVertexHook.__new__(PydanticAIVertexHook)
        result = hook._get_provider_kwargs(None, None, {"model": "google-cloud:gemini-2.5-flash"})
        assert result == {}

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_falls_back_to_adc(self, mock_infer_provider_class, mock_infer_model):
        genai_types = pytest.importorskip("google.genai.types")
        mock_infer_model.return_value = MagicMock(spec=Model)
        provider_cls = _make_recording_provider(
            "api_key", "credentials", "project", "location", "retry_options"
        )
        mock_infer_provider_class.return_value = provider_cls
        hook = PydanticAIVertexHook(llm_conn_id="vertex_test")
        conn = Connection(
            conn_id="vertex_test",
            conn_type="pydanticai_vertex",
            extra=json.dumps({"model": "google-cloud:gemini-2.5-flash"}),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        mock_infer_model.assert_called_once()
        factory = mock_infer_model.call_args.kwargs["provider_factory"]
        factory("google-cloud")
        assert provider_cls.built == [{"retry_options": genai_types.HttpRetryOptions(attempts=3)}]

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_uses_explicit_project(self, mock_infer_provider_class, mock_infer_model):
        genai_types = pytest.importorskip("google.genai.types")
        mock_infer_model.return_value = MagicMock(spec=Model)
        mock_provider_cls = create_autospec(infer_provider_class("google-cloud"))
        mock_infer_provider_class.return_value = mock_provider_cls

        hook = PydanticAIVertexHook(llm_conn_id="vertex_test")
        conn = Connection(
            conn_id="vertex_test",
            conn_type="pydanticai_vertex",
            extra=json.dumps(
                {
                    "model": "google-cloud:gemini-2.5-flash",
                    "project": "my-project",
                    "location": "europe-west4",
                }
            ),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        factory = mock_infer_model.call_args[1]["provider_factory"]
        factory("google-cloud")
        mock_provider_cls.assert_called_with(
            project="my-project",
            location="europe-west4",
            retry_options=genai_types.HttpRetryOptions(attempts=3),
        )

    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_model", autospec=True)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.infer_provider_class", autospec=True)
    def test_get_conn_vertexai_flag_does_not_trigger_typeerror_rejection(
        self, mock_infer_provider_class, mock_infer_model
    ):
        """Setting ``vertexai`` must not make the provider class reject the connection's
        kwargs with ``TypeError``, which ``get_conn`` turns into a ``ValueError``.

        The stand-in below has the exact keyword-only signature of the real
        ``GoogleCloudProvider.__init__`` (verified against the installed pydantic-ai) so
        it raises ``TypeError`` on an unexpected ``vertexai`` kwarg exactly like the real
        class would.
        """
        pytest.importorskip("google.genai")

        class FakeGoogleCloudProvider:
            def __init__(
                self,
                *,
                api_key=None,
                credentials=None,
                project=None,
                location=None,
                client=None,
                http_client=None,
                base_url=None,
                retry_options=None,
            ):
                self.kwargs = {
                    "api_key": api_key,
                    "credentials": credentials,
                    "project": project,
                    "location": location,
                }

        mock_infer_model.return_value = MagicMock(spec=Model)
        mock_infer_provider_class.return_value = FakeGoogleCloudProvider

        hook = PydanticAIVertexHook(llm_conn_id="vertex_test")
        conn = Connection(
            conn_id="vertex_test",
            conn_type="pydanticai_vertex",
            extra=json.dumps(
                {
                    "model": "google-cloud:gemini-2.5-flash",
                    "project": "my-project",
                    "location": "us-central1",
                    "vertexai": True,
                }
            ),
        )
        with patch.object(BaseHook, "get_connection", return_value=conn, autospec=True):
            hook.get_conn()

        factory = mock_infer_model.call_args[1]["provider_factory"]
        provider = factory("google-cloud")

        assert isinstance(provider, FakeGoogleCloudProvider)
        assert provider.kwargs["project"] == "my-project"
        assert provider.kwargs["location"] == "us-central1"

    def test_documented_model_prefix_is_a_valid_pydantic_ai_provider(self):
        """Regression test: the model-prefix documented in the connection form and
        docstrings must be a provider id pydantic-ai actually recognizes (see
        pydantic/pydantic-ai#5336, which renamed the old Vertex provider id shortly
        before Airflow's docstrings/placeholders were written).
        """
        _assert_prefix_is_known_provider("google-cloud")

    def test_conn_fields_model_description_prefix_is_valid_provider(self):
        """
        Drift tripwire for the ``provider.yaml`` conn-field, the actual UI source.

        Once a hook's ``provider.yaml`` declares ``conn-fields``, the connection
        form renders those and ``get_ui_field_behaviour`` placeholders are never
        shown (``providers_manager.py``'s ``ui_metadata_loaded``, deprecated
        since 3.2.0) — so this description, not the placeholder below, is what
        a user actually copies the model prefix from.
        """
        connection_types = get_provider_info()["connection-types"]
        vertex_conn_fields = next(
            c["conn-fields"] for c in connection_types if c["connection-type"] == "pydanticai_vertex"
        )
        description = vertex_conn_fields["model"]["description"]
        prefix = _extract_google_cloud_prefix(description)
        _assert_prefix_is_known_provider(prefix)

    def test_conn_fields_default_provider_example_and_suggestions_are_valid_providers(self):
        """Drift tripwire for the Default Model Provider description example and form suggestions."""
        connection_types = get_provider_info()["connection-types"]
        generic_conn_fields = next(
            c["conn-fields"] for c in connection_types if c["connection-type"] == "pydanticai"
        )
        field = generic_conn_fields["model_provider"]
        example = re.search(r"\(e\.g\. ([a-z0-9-]+)\)", field["description"])
        assert example is not None, field["description"]
        assert field["schema"]["examples"]
        for provider in [example.group(1), *field["schema"]["examples"]]:
            _assert_prefix_is_known_provider(provider)

    def test_conn_types_ui_field_behaviour_placeholder_prefix_is_valid_provider(self):
        """
        Drift tripwire for the ``provider.yaml`` ``ui-field-behaviour.placeholders.extra``,
        a sibling of ``conn-fields`` under the same connection-type block.

        This placeholder is superseded at runtime by the ``conn-fields`` description
        above (once ``conn-fields`` is declared, the connection form no longer shows
        ``ui-field-behaviour`` placeholders), but ``provider.yaml`` still carries its
        own independent copy of the model prefix here, and nothing was covering it.
        """
        connection_types = get_provider_info()["connection-types"]
        vertex_connection_type = next(
            c for c in connection_types if c["connection-type"] == "pydanticai_vertex"
        )
        placeholder = vertex_connection_type["ui-field-behaviour"]["placeholders"]["extra"]
        prefix = _extract_google_cloud_prefix(placeholder)
        _assert_prefix_is_known_provider(prefix)

    def test_ui_field_behaviour_placeholder_prefix_is_valid_provider(self):
        """
        Drift tripwire for the ``get_ui_field_behaviour`` placeholder.

        Superseded at runtime by the ``provider.yaml`` conn-field above, but
        still source code a developer can read and copy from directly, so it
        needs to stay accurate too.
        """
        placeholder = PydanticAIVertexHook.get_ui_field_behaviour()["placeholders"]["extra"]
        prefix = _extract_google_cloud_prefix(placeholder)
        _assert_prefix_is_known_provider(prefix)

    def test_conn_fields_model_description_names_a_servable_model(self):
        connection_types = get_provider_info()["connection-types"]
        vertex_conn_fields = next(
            c["conn-fields"] for c in connection_types if c["connection-type"] == "pydanticai_vertex"
        )
        description = vertex_conn_fields["model"]["description"]
        _assert_model_name_is_known_servable(description)

    def test_conn_types_ui_field_behaviour_placeholder_names_a_servable_model(self):
        connection_types = get_provider_info()["connection-types"]
        vertex_connection_type = next(
            c for c in connection_types if c["connection-type"] == "pydanticai_vertex"
        )
        placeholder = vertex_connection_type["ui-field-behaviour"]["placeholders"]["extra"]
        _assert_model_name_is_known_servable(placeholder)

    def test_ui_field_behaviour_placeholder_names_a_servable_model(self):
        placeholder = PydanticAIVertexHook.get_ui_field_behaviour()["placeholders"]["extra"]
        _assert_model_name_is_known_servable(placeholder)


ALL_HOOKS = [PydanticAIHook, PydanticAIAzureHook, PydanticAIBedrockHook, PydanticAIVertexHook]
DECLARED_CONNECTION_TYPES = [c["connection-type"] for c in get_provider_info()["connection-types"]]


class TestConnTypeResolution:
    """
    Every hook is registered under the literal ``connection-type`` string from
    ``provider.yaml``, but ``Connection.from_uri`` and ``Connection.from_json`` rewrite
    ``-`` to ``_`` before the lookup happens. A hyphen in ``conn_type`` therefore makes
    the hook unreachable from every secrets backend, which is what happened to the three
    vendor types (apache/airflow#72316): only a connection read straight out of the
    metadata DB kept its hyphen and resolved.
    """

    def test_provider_declares_connection_types(self):
        """Keeps the round-trip guard below from passing vacuously."""
        assert DECLARED_CONNECTION_TYPES

    @pytest.mark.parametrize("conn_type", DECLARED_CONNECTION_TYPES)
    def test_declared_connection_type_survives_a_uri_round_trip(self, conn_type):
        """Guards every connection-type this provider declares, current and future."""
        source = Connection(conn_id="c", conn_type=conn_type)

        parsed = Connection(conn_id="c", uri=source.get_uri())

        assert parsed.conn_type == conn_type, (
            f"connection-type {conn_type!r} does not survive URI serialization, so its hook "
            "cannot be looked up from any secrets backend; declare it with underscores"
        )

    @pytest.mark.parametrize("hook_class", ALL_HOOKS, ids=lambda c: c.__name__)
    def test_hook_resolves_from_uri(self, hook_class):
        conn = Connection(conn_id="c", conn_type=hook_class.conn_type, host="example.com")

        round_tripped = Connection(conn_id="c", uri=conn.get_uri())

        assert round_tripped.conn_type == hook_class.conn_type
        assert type(round_tripped.get_hook()) is hook_class

    @pytest.mark.parametrize("hook_class", ALL_HOOKS, ids=lambda c: c.__name__)
    def test_hook_resolves_from_json(self, hook_class):
        conn = Connection(conn_id="c", conn_type=hook_class.conn_type, host="example.com")

        round_tripped = Connection.from_json(conn.as_json(), conn_id="c")

        assert round_tripped.conn_type == hook_class.conn_type
        assert type(round_tripped.get_hook()) is hook_class

    @pytest.mark.parametrize("hook_class", ALL_HOOKS, ids=lambda c: c.__name__)
    @pytest.mark.parametrize("serializer", ["uri", "json"])
    def test_hook_resolves_from_environment_variable(self, hook_class, serializer, monkeypatch):
        """
        ``AIRFLOW_CONN_*`` is enabled by default and is how most deployments define
        connections, so it is the widest blast radius for a conn_type that does not
        round-trip.
        """
        conn_id = f"vendor_{hook_class.conn_type}_{serializer}"
        conn = Connection(conn_id=conn_id, conn_type=hook_class.conn_type, host="example.com")
        serialized = conn.get_uri() if serializer == "uri" else conn.as_json()
        monkeypatch.setenv(f"AIRFLOW_CONN_{conn_id.upper()}", serialized)

        resolved = Connection.get_connection_from_secrets(conn_id)

        assert resolved.conn_type == hook_class.conn_type
        assert type(resolved.get_hook()) is hook_class


def _off_the_event_loop(lookup):
    """
    Wrap a synchronous Task SDK lookup so it fails the test when it runs on the event loop.

    ``get_connection`` and the secret masking of ``extra_dejson`` send to the supervisor
    synchronously. On the event loop, with another async call in flight, that raises
    ``DeadlockImminentError``; from a worker thread it only waits its turn.
    """

    def guarded(*args, **kwargs):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return lookup(*args, **kwargs)
        raise AssertionError("synchronous Task SDK call on the event loop")

    return guarded


# Stands in for the task instance fields the task runner binds for logging.
_caller_context: ContextVar[str | None] = ContextVar("caller_context", default=None)

# The three async entry points, each run against a hook for the "primary" connection.
_ASYNC_HOPS = [
    pytest.param(lambda hook: type(hook).aget_hook("primary"), id="aget_hook"),
    pytest.param(lambda hook: hook.aget_conn(), id="aget_conn"),
    pytest.param(lambda hook: hook.acreate_agent(instructions="Be helpful."), id="acreate_agent"),
]


@pytest.fixture
def loop_guarded_registry():
    """The ``registry`` fixture, with every synchronous lookup refused on the event loop."""
    reg = _ConnRegistry()
    with (
        patch.object(
            BaseHook,
            "get_connection",
            side_effect=_off_the_event_loop(reg.get_connection),
            autospec=True,
        ) as mock_get_connection,
        patch.object(
            Connection,
            "extra_dejson",
            new=property(_off_the_event_loop(lambda conn: json.loads(conn.extra) if conn.extra else {})),
        ),
        patch.object(Connection, "get_hook", side_effect=reg.get_hook, autospec=True),
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai._get_registered_hooks",
            autospec=True,
            return_value=reg.hooks,
        ),
    ):
        reg.get_connection_mock = mock_get_connection
        yield reg


class _ReadsAnotherConnectionHook(PydanticAIHook):
    """A subclass whose provider kwargs come from another connection, as Snowflake's do."""

    def _get_provider_kwargs(self, api_key, base_url, extra):
        return {"api_key": self.get_connection("credentials").extra_dejson["token"]}


class TestPydanticAIHookAsync:
    @pytest.mark.asyncio
    async def test_aget_conn_resolves_the_model_off_the_event_loop(
        self, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        model = await PydanticAIHook(llm_conn_id="primary").aget_conn()

        assert model is infer_model_stub.models["openai:gpt-5.6-sol"]
        loop_guarded_registry.get_connection_mock.assert_called_once_with("primary")

    @pytest.mark.asyncio
    async def test_aget_conn_resolves_the_fallback_chain_off_the_event_loop(
        self, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add(
            "primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second", "third"]}
        )
        loop_guarded_registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        loop_guarded_registry.add("third", extra={"model": "groq:llama-4"})

        model = await PydanticAIHook(llm_conn_id="primary").aget_conn()

        assert isinstance(model, FallbackModel)
        assert get_chain_members(model) == [
            infer_model_stub.models["openai:gpt-5.6-sol"],
            infer_model_stub.models["anthropic:claude-opus-4-6"],
            infer_model_stub.models["groq:llama-4"],
        ]
        assert loop_guarded_registry.get_connection_mock.call_args_list == [
            call("primary"),
            call("second"),
            call("third"),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("subclass_conn_id", ["primary", "second"], ids=["primary", "fallback"])
    async def test_aget_conn_runs_a_subclass_provider_kwargs_off_the_event_loop(
        self, loop_guarded_registry, infer_model_stub, subclass_conn_id
    ):
        loop_guarded_registry.add("credentials", extra={"token": "from-another-connection"})
        loop_guarded_registry.add(
            "primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]}
        )
        loop_guarded_registry.add(
            "second", hook_class=_ReadsAnotherConnectionHook, extra={"model": "anthropic:claude-opus-4-6"}
        )
        hook_class = _ReadsAnotherConnectionHook if subclass_conn_id == "primary" else PydanticAIHook

        await hook_class(llm_conn_id="primary").aget_conn()

        loop_guarded_registry.get_connection_mock.assert_any_call("credentials")

    @pytest.mark.asyncio
    async def test_aget_conn_is_cached(self, loop_guarded_registry, infer_model_stub):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")

        assert await hook.aget_conn() is await hook.aget_conn()
        assert hook.get_conn() is infer_model_stub.models["openai:gpt-5.6-sol"]
        loop_guarded_registry.get_connection_mock.assert_called_once()

    @pytest.mark.asyncio
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    async def test_acreate_agent_forwards_every_argument(
        self, mock_agent_cls, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        agent = await PydanticAIHook(llm_conn_id="primary").acreate_agent(
            int, instructions="Count.", retries=3
        )

        assert agent is mock_agent_cls.return_value
        mock_agent_cls.assert_called_once_with(
            infer_model_stub.models["openai:gpt-5.6-sol"],
            output_type=int,
            instructions="Count.",
            retries=3,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @pytest.mark.asyncio
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    async def test_acreate_agent_with_spec_file_forwards_every_argument(
        self, mock_agent_cls, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        await PydanticAIHook(llm_conn_id="primary").acreate_agent(
            int, spec_file="/path/to/agent.yaml", instructions="Be brief.", retries=3
        )

        mock_agent_cls.from_file.assert_called_once_with(
            "/path/to/agent.yaml",
            output_type=int,
            model=infer_model_stub.models["openai:gpt-5.6-sol"],
            instructions="Be brief.",
            retries=3,
            capabilities=[AttemptFailureCapability(), MaskingCapability()],
        )

    @pytest.mark.asyncio
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    async def test_acreate_agent_twice_fetches_each_connection_once(
        self, mock_agent_cls, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add(
            "primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]}
        )
        loop_guarded_registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary")

        await hook.acreate_agent(instructions="Be helpful.")
        await hook.acreate_agent(instructions="Be helpful.")

        assert loop_guarded_registry.get_connection_mock.call_args_list == [call("primary"), call("second")]

    @pytest.mark.asyncio
    async def test_acreate_agent_without_instructions_or_spec_file_raises_before_fetching(
        self, loop_guarded_registry
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})

        with pytest.raises(ValueError, match="instructions is required when spec_file is not provided"):
            await PydanticAIHook(llm_conn_id="primary").acreate_agent()

        loop_guarded_registry.get_connection_mock.assert_not_called()

    @pytest.mark.asyncio
    async def test_aget_hook_builds_the_connection_hook_off_the_event_loop(
        self, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("llm", extra={"model": "openai:gpt-5.6-sol"})

        hook = await PydanticAIHook.aget_hook("llm", hook_params={"model_id": "anthropic:claude-opus-4-6"})

        assert hook.model_id == "anthropic:claude-opus-4-6"
        assert await hook.aget_conn() is infer_model_stub.models["anthropic:claude-opus-4-6"]
        loop_guarded_registry.get_connection_mock.assert_called_once_with("llm")

    @pytest.mark.asyncio
    async def test_aget_hook_rejects_a_connection_of_another_type(self, loop_guarded_registry):
        loop_guarded_registry.add("llm", conn_type="openai")
        loop_guarded_registry.register_hook("openai", qualname(_OtherProviderHook))

        with pytest.raises(ValueError, match="Connection 'llm' has type 'openai'"):
            await PydanticAIHook.aget_hook("llm")

        Connection.get_hook.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("hop", _ASYNC_HOPS)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    async def test_async_hops_do_not_need_the_default_executor(
        self, mock_agent_cls, hop, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")
        loop = asyncio.get_running_loop()
        default_executor = ThreadPoolExecutor(max_workers=1)
        loop.set_default_executor(default_executor)
        release = threading.Event()
        # The only default worker is taken, as asend() takes it to read its reply.
        parked = loop.run_in_executor(None, release.wait)

        try:
            await asyncio.wait_for(hop(hook), timeout=5)
        finally:
            release.set()
            await parked
            default_executor.shutdown()

        loop_guarded_registry.get_connection_mock.assert_called_once_with("primary")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("hop", _ASYNC_HOPS)
    @patch("airflow.providers.common.ai.hooks.pydantic_ai.Agent", autospec=True)
    async def test_async_hops_carry_the_callers_context_variables(
        self, mock_agent_cls, hop, loop_guarded_registry, infer_model_stub
    ):
        loop_guarded_registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")
        fetch = loop_guarded_registry.get_connection_mock.side_effect
        seen_in_the_worker: list[str | None] = []

        def fetch_and_record_the_context(conn_id):
            seen_in_the_worker.append(_caller_context.get())
            return fetch(conn_id)

        loop_guarded_registry.get_connection_mock.side_effect = fetch_and_record_the_context
        _caller_context.set("task-run-1")

        await hop(hook)

        assert seen_in_the_worker == ["task-run-1"]

    @pytest.mark.asyncio
    async def test_gathered_hooks_never_send_at_the_same_time(self, loop_guarded_registry, infer_model_stub):
        loop_guarded_registry.add("first", extra={"model": "openai:gpt-5.6-sol"})
        loop_guarded_registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        active = 0
        overlapped = False

        def slow_extra(conn):
            nonlocal active, overlapped
            active += 1
            overlapped = overlapped or active > 1
            time.sleep(0.05)
            active -= 1
            return json.loads(conn.extra) if conn.extra else {}

        with patch.object(Connection, "extra_dejson", new=property(_off_the_event_loop(slow_extra))):
            await asyncio.gather(
                PydanticAIHook(llm_conn_id="first").aget_conn(),
                PydanticAIHook(llm_conn_id="second").aget_conn(),
            )

        assert not overlapped


class TestPydanticAIHookConnectionCache:
    def test_get_conn_from_two_threads_each_sees_a_complete_connection(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol", "fallback_conn_ids": ["second"]})
        registry.add("second", extra={"model": "anthropic:claude-opus-4-6"})
        hook = PydanticAIHook(llm_conn_id="primary")

        def slow_extra(conn):
            time.sleep(0.05)  # long enough for the other thread to reach the cache meanwhile
            return json.loads(conn.extra) if conn.extra else {}

        with (
            patch.object(Connection, "extra_dejson", new=property(slow_extra)),
            ThreadPoolExecutor(max_workers=2) as threads,
        ):
            first_model, second_model = (
                f.result() for f in [threads.submit(hook.get_conn) for _ in range(2)]
            )

        assert isinstance(first_model, FallbackModel)
        assert isinstance(second_model, FallbackModel)
        assert (
            get_chain_members(first_model)
            == get_chain_members(second_model)
            == [
                infer_model_stub.models["openai:gpt-5.6-sol"],
                infer_model_stub.models["anthropic:claude-opus-4-6"],
            ]
        )

    def test_get_conn_fetches_again_after_the_extra_failed(self, registry, infer_model_stub):
        registry.add("primary", extra={"model": "openai:gpt-5.6-sol"})
        hook = PydanticAIHook(llm_conn_id="primary")

        def failing_extra(conn):
            raise RuntimeError("masking failed")

        with (
            patch.object(Connection, "extra_dejson", new=property(failing_extra)),
            pytest.raises(RuntimeError),
        ):
            hook.get_conn()

        assert hook.get_conn() is infer_model_stub.models["openai:gpt-5.6-sol"]
        assert PydanticAIHook.get_connection.call_args_list == [call("primary"), call("primary")]
