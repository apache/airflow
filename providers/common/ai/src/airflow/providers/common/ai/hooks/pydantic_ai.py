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
import concurrent.futures
import contextvars
import functools
import inspect
import math
import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, ParamSpec, Protocol, TypeVar, overload

import pydantic_ai
from pydantic_ai import Agent
from pydantic_ai.exceptions import ModelAPIError
from pydantic_ai.models import infer_model
from pydantic_ai.models.fallback import FallbackModel
from pydantic_ai.providers import infer_provider_class

from airflow.providers.common.ai.durable.member_stamp import MemberStampingModel
from airflow.providers.common.ai.hooks.ollama import OllamaBackend
from airflow.providers.common.ai.observability import genai_instrumentation_settings
from airflow.providers.common.ai.utils.toolset_base import MaskingCapability
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import BaseHook

# An Airflow task is never interactive, and pydantic-ai's first-run banner on stderr would
# land in the task log as ERROR lines.
pydantic_ai.BANNER_ENABLED = False

OutputT = TypeVar("OutputT")
# Providers that take no credential from the connection and authenticate with the worker's ambient
# OAuth login (Codex CLI ``auth.json`` / ChatGPT sign-in). pydantic-ai-slim 2.77.0 gave them a
# ``base_url``, so a connection's Host would redirect that login unless the connection opts in.
_AMBIENT_OAUTH_PROVIDERS = frozenset({"openai-codex", "openai-chatgpt"})
_ALLOW_AMBIENT_OAUTH_HOST = "allow_ambient_oauth_host"

P = ParamSpec("P")
R = TypeVar("R")


class ModelReadinessBackend(Protocol):
    """
    Server-specific half of :meth:`PydanticAIHook.ensure_model_ready`.

    Any object with this method works; it does not need to subclass this class.

    ``load`` returns once the model is available, waiting at most *timeout* seconds, and raises
    ``TimeoutError`` when it exceeds *timeout*. See :ref:`self_hosted_models_readiness_backend`.
    """

    def load(self, *, timeout: float) -> None: ...


class ModelReadinessBackendFactory(Protocol):
    """
    Builds the :class:`ModelReadinessBackend` for :meth:`PydanticAIHook.ensure_model_ready`.

    Called with the ``model_name`` without its provider prefix and the connection host as
    ``base_url`` (``None`` when the connection has no host). ``OllamaBackend`` and
    ``LMStudioBackend`` are ready-made ones.
    See :ref:`self_hosted_models_readiness_backend`.
    """

    def __call__(self, *, model_name: str, base_url: str | None) -> ModelReadinessBackend: ...


# Sentinel distinguishing "caller did not pass ``instrument``" from an explicit
# ``instrument=None`` / ``instrument=False`` (which mean "do not instrument, and
# do not auto-enable it either").
_UNSET: Any = object()

FALLBACK_CONN_IDS_EXTRA_KEY = "fallback_conn_ids"
MODEL_PROVIDER_EXTRA_KEY = "model_provider"
REQUEST_RETRIES_EXTRA_KEY = "request_retries"

# google-genai sends a request once unless its client gets retry options, while the OpenAI and
# Anthropic SDKs retry a failed request twice by default. Google providers get the same default.
_DEFAULT_REQUEST_RETRIES = 2

# The only Extra keys sent to the provider class (``account`` is Snowflake's); any other key is ignored.
_PROVIDER_EXTRA_KEYS = frozenset({"account"})

# Names a provider class may use instead of the ``api_key`` / ``base_url`` the connection's
# password / host map to, tried in order when the class does not accept the default name.
_CONNECTION_FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "base_url": ("api_base", "api_host"),
    "api_key": ("token",),
}

if TYPE_CHECKING:
    from collections.abc import Callable, MutableMapping

    from pydantic_ai.models import KnownModelName, Model

    from airflow.providers.common.compat.sdk import Connection


def _has_recognized_provider_prefix(model_name: str) -> bool:
    """
    Return whether the segment before the first ``:`` in *model_name* is a pydantic-ai provider.

    A ``:`` alone cannot tell a "provider:model" string apart from a bare model id that
    happens to contain a ``:`` of its own -- some vendors' native model ids do (e.g.
    Bedrock's version-suffixed ``us.anthropic.claude-opus-4-6-v1:0``). Only a segment that
    ``infer_provider_class`` actually recognizes counts as a platform prefix.
    """
    prefix, sep, _ = model_name.partition(":")
    return bool(sep) and _is_recognized_provider(prefix)


def _is_recognized_provider(name: str) -> bool:
    """Return whether *name* is a provider ``infer_provider_class`` recognizes."""
    try:
        infer_provider_class(name)
    except ImportError:
        return True  # recognized provider; its optional dependency just isn't installed
    except ValueError:
        return False
    return True


def _takes_keyword(provider_cls: Any, name: str) -> bool:
    """Return whether *provider_cls*'s constructor has a parameter called *name* that can be passed by keyword."""
    try:
        param = inspect.signature(provider_cls.__init__).parameters.get(name)
    except (TypeError, ValueError):
        return False
    return param is not None and param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )


def _provider_takes_retry_options(model_name: str) -> bool:
    """Return whether the provider *model_name* is prefixed with takes ``retry_options`` (pydantic-ai's Google providers)."""
    provider_name, sep, _ = model_name.partition(":")
    if not sep or provider_name.startswith("gateway/"):
        return False
    try:
        provider_cls = infer_provider_class(provider_name)
    except (ImportError, ValueError):
        return False  # infer_model raises the same error with a better message
    return _takes_keyword(provider_cls, "retry_options")


_PROVIDER_SLUG_RE = re.compile(r"^[a-z][a-z0-9]*(-[a-z0-9]+)*$")


def _looks_like_unrecognized_provider_prefix(prefix: str) -> bool:
    """
    Return whether *prefix* has the shape of a plausible-but-wrong provider name.

    Only called after ``_has_recognized_provider_prefix`` has already said the segment
    isn't a real provider. A short, hyphenated, all-lowercase slug (``"google-vertex"``,
    ``"google-gla"``, a typo like ``"openi"``) is the shape of something the user meant as
    a provider prefix. A vendor's own dotted native id (Bedrock's
    ``"us.anthropic.claude-opus-4-6-v1"``) never matches -- the ``.`` rules it out -- so this
    does not fire for the legitimate embedded-colon case.

    This is a heuristic, not an exhaustive classifier: a prefix with uppercase letters,
    underscores, a leading digit, or a stray ``.`` of its own will silently skip the
    warning even if it was meant as a typo'd provider name.
    """
    return bool(_PROVIDER_SLUG_RE.match(prefix))


# The async methods run their blocking lookups here, never on asyncio's default executor:
# ``asend()`` reads its reply on that executor while it holds the comms lock, so blocking
# lookups that fill it leave nothing to run the read and the task hangs. One worker also
# serializes this process's hook lookups on Airflow 3.0 and 3.1, where the channel to the
# supervisor has no lock of its own.
_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="pydantic-ai-hook")


async def _run_off_loop(fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """Run ``fn`` on the hook's own worker thread, with the caller's context variables (task logging binds them)."""
    call = functools.partial(contextvars.copy_context().run, fn, *args, **kwargs)
    return await asyncio.get_running_loop().run_in_executor(_executor, call)


def _get_registered_hooks() -> MutableMapping[str, Any]:
    """Return the connection-type-to-``HookInfo`` registry that ``Connection.get_hook`` dispatches through."""
    # Airflow 3.2+ resolves hooks through the task runtime's manager; earlier versions,
    # Airflow 2 included, go through ``ProvidersManager``. Both expose the same ``hooks`` mapping.
    try:
        from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime
    except ImportError:
        from airflow.providers_manager import ProvidersManager

        return ProvidersManager().hooks
    return ProvidersManagerTaskRuntime().hooks


class PydanticAIHook(BaseHook):
    """
    Hook for LLM access via pydantic-ai.

    Covers providers that use a standard ``api_key`` + optional ``base_url``
    (OpenAI, Anthropic, Groq, Mistral, DeepSeek, Ollama, vLLM, GitHub Copilot, …).
    The password and host are renamed to what the provider class accepts instead
    (``base_url`` to ``api_base`` / ``api_host``, ``api_key`` to
    ``token``), and a host the class has no parameter for is rejected with a ``ValueError``.
    Besides the password and host, only the extra keys in ``_PROVIDER_EXTRA_KEYS``
    (currently ``account``) are passed to the provider class; every other key is ignored.

    For cloud providers with non-standard auth use the dedicated subclasses:
    :class:`PydanticAIAzureHook`, :class:`PydanticAIBedrockHook`,
    :class:`PydanticAIVertexHook`.

    Connection fields:
        - **password**: API key
        - **host**: Base URL (optional, e.g. ``https://api.openai.com/v1``)
        - **extra** JSON: ``{"model": "openai:gpt-6.1-sol",
          "fallback_conn_ids": ["anthropic_prod", "bedrock_dr"]}``; add
          ``"model_provider": "openai-chat"`` to resolve bare model names on this connection.
          ``"account"`` is also passed to the provider class as a keyword argument; any other
          key is ignored.

    :param llm_conn_id: Airflow connection ID for the LLM provider.
    :param model_id: Model identifier. A name whose segment before the first ``:``
        is itself a pydantic-ai provider (e.g. ``"openai:gpt-6.1-sol"``) pins the
        platform and is used verbatim -- a plain ``:`` alone is not enough, since
        some vendors' native model ids contain one of their own (e.g. Bedrock's
        version-suffixed ``"us.anthropic.claude-opus-4-6-v1:0"``, which is still a
        *bare* name here). A bare name is resolved against this connection's own
        platform: vendor subclasses (:class:`PydanticAIAzureHook`,
        :class:`PydanticAIBedrockHook`, :class:`PydanticAIVertexHook`) each default
        to their own platform via :attr:`model_provider`; the generic connection
        type uses the ``model_provider`` in its extra, and without one a bare name there
        raises ``ValueError`` instead of reaching pydantic-ai's own, less actionable
        ``Unknown model`` error.
        Overrides the model stored in the connection's extra field. Whichever of
        the two configures the primary's model is forwarded (only while still
        bare) down the fallback chain -- see :meth:`_resolve_fallback_models`.
    :param fallback_conn_ids: Connection IDs to fail over to, in order, when the
        primary provider is unavailable.  Overrides the ``fallback_conn_ids``
        list stored in the connection's extra field; pass an empty list to
        disable a chain configured there.  Blank or whitespace-only entries
        (including a trailing blank line from the Fallback Connections textarea)
        are dropped; a chain left entirely blank is treated the same as passing
        ``[]``.  Each entry may point at any ``pydanticai*`` connection type, so
        the chain can span providers (for example OpenAI, then Bedrock).  See
        :meth:`get_conn` for the failover semantics and their cost.
    """

    conn_name_attr = "llm_conn_id"
    default_conn_name = "pydanticai_default"
    conn_type = "pydanticai"
    hook_name = "Pydantic AI"
    # Platform to prefix a bare model_id with (e.g. "azure"). Vendor subclasses set it; the
    # generic connection type leaves it None and reads extra["model_provider"] instead (see
    # _get_model_provider).
    model_provider: str | None = None

    def __init__(
        self,
        llm_conn_id: str | None = None,
        model_id: str | None = None,
        fallback_conn_ids: list[str] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        # Resolve at runtime so each subclass uses its own default_conn_name.
        # A bare `llm_conn_id: str = default_conn_name` would bind the *base*
        # class value for all subclasses because Python evaluates default
        # argument values at class-definition time.
        self.llm_conn_id = llm_conn_id if llm_conn_id is not None else self.default_conn_name
        self.model_id = model_id
        # ``None`` means "not configured here, read the connection's extra";
        # an empty list means "explicitly no fallbacks", overriding the extra.
        self.fallback_conn_ids = fallback_conn_ids
        self._model: Model | None = None
        self._conn: Connection | None = None
        self._conn_extra_dejson: dict[str, Any] = {}
        self._logged_explicit_credentials = False
        self._logged_adapted_fields = False

    @classmethod
    def get_hook(cls, conn_id: str, hook_params: dict | None = None):
        """
        Return the hook for ``conn_id``, built with ``hook_params``.

        Airflow 3's ``BaseHook.get_hook`` already takes ``hook_params``; Airflow 2's does
        not, so this mirrors the Airflow 3 body.

        :raises ValueError: if the connection's type is registered to a hook that is not a
            ``PydanticAIHook``.
        """
        return cls.get_hook_for_connection(cls.get_connection(conn_id), hook_params)

    @classmethod
    def get_hook_for_connection(cls, conn: Connection, hook_params: dict | None = None):
        """
        Return the hook for an already-fetched ``conn``, built with ``hook_params``.

        Does what :meth:`get_hook` does after its lookup, so a caller that holds the
        connection does not fetch it a second time.

        :raises ValueError: if the connection's type is registered to a hook that is not a
            ``PydanticAIHook``.
        """
        hooks = _get_registered_hooks()
        # Resolved from the registry rather than from ``cls.conn_type`` or the subclasses
        # imported so far: operators call this on the base class, and a subclass from another
        # provider (e.g. Snowflake's ``pydanticai_snowflake``) is only imported on lookup.
        # A missing or unregistered type is left to ``conn.get_hook``, whose error explains a
        # URI that parsed with no type, or the '-'/'_' spelling a renamed type needs.
        hook_info = hooks.get(conn.conn_type) if conn.conn_type else None
        # ``generic`` and ``email`` are registered with ``hook_class_name=None``; that is not a
        # Pydantic AI hook either.
        if hook_info is not None and (
            hook_info.hook_class_name is None
            or not issubclass(import_string(hook_info.hook_class_name), PydanticAIHook)
        ):
            expected_types = sorted(conn_type for conn_type in hooks if conn_type.startswith("pydanticai"))
            raise ValueError(
                f"Connection {conn.conn_id!r} has type {conn.conn_type!r}, but a Pydantic AI hook needs "
                f"one of {expected_types}. Change the connection type to 'pydanticai', put the API key "
                "in the API Key field (stored as the password) and the model (e.g. 'openai:gpt-6.1-sol') in Model."
            )
        # The check above guarantees a ``PydanticAIHook``. Seeding saves the second fetch of
        # this same connection its first ``get_conn`` would make.
        hook = conn.get_hook(hook_params=hook_params)
        hook._seed_connection(conn)
        return hook

    @classmethod
    async def aget_hook(cls, conn_id: str, hook_params: dict | None = None):
        """
        Return the hook for ``conn_id``, built with ``hook_params``, for use inside an async task.

        The async counterpart of :meth:`get_hook`, with the same connection type check and
        the connection already cached on the hook. ``get_connection`` sends to the supervisor
        synchronously, which blocks the event loop while another async call is in flight (from
        Airflow 3.3.1 it raises ``DeadlockImminentError`` instead), but only waits its turn from
        any other thread, so the lookup runs on the hook's own worker thread.

        :raises ValueError: if the connection's type is registered to a hook that is not a
            ``PydanticAIHook``.
        """
        return await _run_off_loop(cls.get_hook, conn_id, hook_params)

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        """Return custom field behaviour for the Airflow connection form."""
        return {
            "hidden_fields": ["schema", "port", "login"],
            "relabeling": {"password": "API Key"},
            "placeholders": {
                "host": "https://api.openai.com/v1 (optional, for custom endpoints / Ollama)",
                "extra": '{"model": "openai:gpt-6.1-sol"}',
            },
        }

    # ------------------------------------------------------------------
    # Core connection / agent API
    # ------------------------------------------------------------------

    def _get_provider_kwargs(
        self,
        api_key: str | None,
        base_url: str | None,
        extra: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Return the kwargs to pass to the provider constructor.

        Subclasses override this method to map their connection fields to the
        parameters expected by their specific provider class.  The base
        implementation handles the common ``api_key`` / ``base_url`` pattern
        used by OpenAI, Anthropic, Groq, Mistral, Ollama, and most other
        providers.

        It also passes the ``extra`` keys listed in ``_PROVIDER_EXTRA_KEYS`` (currently
        ``account``, when it is a non-empty string) to the provider class and ignores
        every other ``extra`` key.
        :meth:`get_conn` then renames ``api_key`` / ``base_url`` to a name the provider
        class accepts, or raises ``ValueError`` when it has none for ``base_url``
        (``api_key`` is kept, so the provider rejects it).  That adaptation only applies to this base implementation,
        not to overrides.

        :param api_key: Value of ``conn.password``.
        :param base_url: Value of ``conn.host``.
        :param extra: Deserialized ``conn.extra`` JSON.
        :return: Kwargs forwarded to ``provider_cls(**kwargs)``.  Empty dict
            signals that no explicit credentials are available and the hook
            should fall back to environment-variable–based auth.
        """
        kwargs: dict[str, Any] = {}
        if api_key:
            kwargs["api_key"] = api_key
        if base_url:
            kwargs["base_url"] = base_url
        kwargs.update(
            {k: extra[k] for k in _PROVIDER_EXTRA_KEYS if isinstance(extra.get(k), str) and extra[k]}
        )
        return kwargs

    def _adapt_connection_fields(
        self, provider_name: str, provider_cls: Any, kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        """
        Fit the ``api_key`` / ``base_url`` derived from the connection to *provider_cls*.

        Only those two derived values are touched, and only when this hook uses the base
        :meth:`_get_provider_kwargs` -- the vendor subclasses build their own kwargs and
        keep them verbatim.

        :raises ValueError: if the provider class has no parameter the host can be sent as.
            Skipping it would send the credentials to the provider's default endpoint.
        """
        if type(self)._get_provider_kwargs is not PydanticAIHook._get_provider_kwargs:
            return kwargs
        init = provider_cls.__init__
        if init is object.__init__:
            accepted: set[str] | None = set()
        else:
            try:
                params = list(inspect.signature(init).parameters.values())[1:]
            except (TypeError, ValueError):
                return kwargs  # no introspectable signature: pass everything as is
            accepted = (
                None
                if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params)
                else {
                    p.name
                    for p in params
                    if p.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
                }
            )
        if accepted is None:
            return kwargs
        adapted = dict(kwargs)
        for name in ("api_key", "base_url"):
            if name not in adapted or name in accepted:
                continue
            value = adapted.pop(name)
            alias = next((a for a in _CONNECTION_FIELD_ALIASES[name] if a in accepted), None)
            if alias:
                if alias == "api_host" and str(value).lower().startswith(("http://", "https://")):
                    raise ValueError(
                        f"Provider '{provider_name}' takes the Host of connection '{self.llm_conn_id}' as "
                        "a host name, not a URL. Put the host name, with an optional port "
                        "(e.g. 'api.x.ai' or 'api.x.ai:443'), in Host instead of a URL."
                    )
                adapted[alias] = value
            elif name == "api_key":
                # Keep the credential so the provider rejects it: skipping it silently would
                # authenticate as a different identity.
                adapted[name] = value
            else:
                raise ValueError(
                    f"Provider '{provider_name}' has no parameter for the Host of connection "
                    f"'{self.llm_conn_id}', so it cannot be sent. Clear Host, or use the dedicated "
                    "connection type for this provider if there is one."
                )
        return adapted

    def _get_conn_and_extra(self) -> tuple[Connection, dict[str, Any]]:
        """Return this hook's connection and its deserialized extra, fetching at most once."""
        if self._conn is None:
            # Published together, once both are in hand: a reader never sees the connection
            # next to the empty default extra, whether ``extra_dejson`` is still masking in
            # another thread (``get_conn()`` called from two threads on one hook) or raised.
            conn = self.get_connection(self.llm_conn_id)
            extra = conn.extra_dejson
            self._conn, self._conn_extra_dejson = conn, extra
        return self._conn, self._conn_extra_dejson

    def _seed_connection(self, conn: Connection) -> None:
        """
        Prime this hook's connection cache with a ``Connection`` the caller already fetched.

        A caller that dispatches the hook class from ``conn.get_hook()`` holds the
        ``Connection`` it built the hook from: :meth:`get_hook` for the hook it returns,
        :meth:`_resolve_fallback_models` for each fallback. Without this,
        :meth:`_get_conn_and_extra` would fetch that same connection a second time the first
        time it runs.
        """
        self._conn = conn
        self._conn_extra_dejson = conn.extra_dejson

    def get_conn(self) -> Model:
        """
        Return a configured pydantic-ai ``Model``.

        Resolution order for this hook's own connection:

        1. **Explicit credentials** — when :meth:`_get_provider_kwargs` returns
           a non-empty dict the provider class is instantiated with those kwargs
           and wrapped in a ``provider_factory``.
        2. **Default resolution** — delegates to pydantic-ai ``infer_model``
           which reads standard env vars (``OPENAI_API_KEY``, ``AWS_PROFILE``, …).
           A Google model still goes through a ``provider_factory``, with no
           credentials, so that it gets its ``retry_options``.

        pydantic-ai's Google providers retry a failed request ``request_retries``
        times (an extra key, two by default), as the OpenAI and Anthropic SDKs do
        on their own; see :meth:`_get_retry_kwargs`.

        A bare ``model_id`` (one with no recognized platform prefix) is qualified with
        this connection's own platform before either of the above -- see the class
        docstring's ``model_id`` entry for the resolution and fallback-forwarding rules.

        When ``fallback_conn_ids`` is configured (on the hook or in the
        connection's extra) the resolved models are wrapped in a pydantic-ai
        ``FallbackModel``, so a provider outage moves to the next connection
        *within the same task attempt* instead of failing the task.

        Two costs of that wrapping are worth knowing before configuring a long
        chain.  A ``timeout`` in ``ModelSettings`` is applied by pydantic-ai to
        every model in the chain rather than to the chain as a whole, so the
        worst-case wait is the timeout multiplied by the number of connections.
        And there is no circuit breaker: every call retries the primary first,
        so during an outage each task instance pays the primary's timeout again.
        Keep the primary's timeout short to bound both.

        The resolved model is cached for the lifetime of this hook instance.
        """
        if self._model is not None:
            return self._model

        model = self._resolve_own_model()
        fallback_members = self._resolve_fallback_models()
        # Pin pydantic-ai's own default explicitly: the retry-layers docs pin this exact
        # scope (UnexpectedModelBehavior, UsageLimitExceeded, and ContentFilterError are
        # deliberately excluded), and pyproject has no upper bound on pydantic-ai-slim, so
        # an upstream default change would otherwise move that documented behaviour silently.
        self._model = (
            FallbackModel(
                *(
                    MemberStampingModel(member, conn_id=conn_id)
                    for conn_id, member in ((self.llm_conn_id, model), *fallback_members)
                ),
                fallback_on=(ModelAPIError,),
            )
            if fallback_members
            else model
        )
        return self._model

    def get_primary_model(self, model_id: str | None = None) -> Model:
        """
        Return the concrete ``Model`` for this connection, without the fallback chain.

        :meth:`get_conn` wraps the primary model in a ``FallbackModel`` when fallback
        connections are configured. A caller that needs the provider's own model class
        (for the batch methods on ``Model``, which a ``FallbackModel`` does not have) uses
        this instead. Every call builds a new model, so one model is never shared across
        event loops.

        :param model_id: Model to build instead of this hook's own. Resolved the same way
            as the hook's ``model_id``: a bare name takes this connection's platform.
        """
        return self._resolve_own_model(model_id=model_id)

    async def aget_primary_model(self, model_id: str | None = None) -> Model:
        """
        Return the concrete ``Model`` for this connection, for use inside an async task.

        The async counterpart of :meth:`get_primary_model`; the resolution runs on the hook's
        own worker thread for the reason given in :meth:`aget_conn`.
        """
        return await _run_off_loop(self.get_primary_model, model_id)

    async def aget_conn(self) -> Model:
        """
        Return the configured pydantic-ai ``Model``, for use inside an async task.

        The same model as :meth:`get_conn`, fallback chain included. Resolving it reads
        connections with ``get_connection`` and ``extra_dejson``, and a subclass's
        :meth:`_get_provider_kwargs` may read more (Snowflake's builds a ``SnowflakeHook``);
        each of those sends to the supervisor synchronously, which blocks the event loop while
        another async call is in flight (from Airflow 3.3.1 it raises ``DeadlockImminentError``
        instead), but only waits its turn from any other thread, so the resolution runs on the
        hook's own worker thread.
        """
        if self._model is not None:
            return self._model
        return await _run_off_loop(self.get_conn)

    def _get_model_provider(self) -> str | None:
        """
        Return the platform to prefix a bare model name with.

        A vendor subclass's own :attr:`model_provider` wins: its credential fields are mapped
        for that one platform, so a ``model_provider`` in its extra is ignored. The generic
        connection type takes the ``model_provider`` in its extra, if any.

        :raises ValueError: if the extra's ``model_provider`` is not a provider pydantic-ai recognizes.
        """
        if self.model_provider is not None:
            return self.model_provider
        _, extra = self._get_conn_and_extra()
        provider = extra.get(MODEL_PROVIDER_EXTRA_KEY)
        if not provider:
            return None
        if not isinstance(provider, str) or not _is_recognized_provider(provider):
            raise ValueError(
                f"Connection '{self.llm_conn_id}' sets '{MODEL_PROVIDER_EXTRA_KEY}' to {provider!r}, "
                "which is not a provider pydantic-ai recognizes (e.g. 'openai', 'openai-chat', "
                "'anthropic')."
            )
        return provider

    def _qualify_model_name(self, model_name: str, *, forwarded_from_conn_id: str | None = None) -> str:
        """
        Prefix a bare model name with this connection's platform.

        Whether *model_name* is bare or already pins a platform is decided by
        :func:`_has_recognized_provider_prefix`; see the class docstring's ``model_id``
        entry for the resolution rules -- including why the generic connection type
        raises here instead of reaching pydantic-ai's own, less actionable
        ``Unknown model`` error.

        :param forwarded_from_conn_id: The primary connection's ID, set only when
            *model_name* was forwarded down a fallback chain rather than configured
            directly on this connection -- see :meth:`_resolve_own_model`. Used to
            attribute an unresolvable name to where it actually came from instead of
            blaming this (fallback) connection for a name it never set.
        """
        if model_name == "test":
            return model_name
        if _has_recognized_provider_prefix(model_name):
            return model_name
        model_provider = self._get_model_provider()
        if model_provider is not None:
            prefix, sep, _ = model_name.partition(":")
            # Only a vendor type warns: behind a generic connection's Default Model Provider, a
            # "name:tag" id such as Ollama's "llama3:70b" is the normal spelling, not a typo.
            if sep and self.model_provider is not None and _looks_like_unrecognized_provider_prefix(prefix):
                self.log.warning(
                    "Model name '%s' on connection '%s' contains ':' but its prefix '%s' is not a "
                    "provider pydantic-ai recognizes; treating the whole string as a bare %s model id "
                    "and resolving it as '%s:%s'. If '%s' was meant to be a provider prefix, this looks "
                    "like it might be a typo.",
                    model_name,
                    self.llm_conn_id,
                    prefix,
                    model_provider,
                    model_provider,
                    model_name,
                    prefix,
                )
            return f"{model_provider}:{model_name}"

        if forwarded_from_conn_id is not None:
            raise ValueError(
                f"Connection '{self.llm_conn_id}' has no default model provider, so the bare model "
                f"name '{model_name}' -- forwarded from primary connection '{forwarded_from_conn_id}' "
                f"-- cannot be resolved here. Give '{forwarded_from_conn_id}' a 'provider:model' "
                f"string, or set an explicit 'model' or a '{MODEL_PROVIDER_EXTRA_KEY}' in the extra "
                f"of '{self.llm_conn_id}'."
            )

        prefix, sep, _ = model_name.partition(":")
        if sep:
            raise ValueError(
                f"Connection '{self.llm_conn_id}' has no default model provider, and '{prefix}' is "
                f"not a provider pydantic-ai recognizes, so '{model_name}' cannot be resolved. If "
                "this is a vendor's own model id containing a ':' (e.g. a Bedrock-style "
                "version-suffixed id), use a vendor connection type (Azure/Bedrock/Vertex) or set a "
                f"default '{MODEL_PROVIDER_EXTRA_KEY}' in the connection's extra; if '{prefix}' is "
                "meant to be a provider prefix, check it for a typo."
            )
        raise ValueError(
            f"Connection '{self.llm_conn_id}' has no default model provider, so the bare model name "
            f"'{model_name}' cannot be resolved. Use a vendor connection type (Azure/Bedrock/Vertex), "
            f"set an explicit 'provider:model' string, or set a default '{MODEL_PROVIDER_EXTRA_KEY}' "
            "in the connection's extra."
        )

    def _get_configured_model_name(self) -> str | KnownModelName | None:
        """Return the model name this connection configures, hook argument winning over the extra."""
        if self.model_id:
            return self.model_id
        _, extra = self._get_conn_and_extra()
        return extra.get("model")

    def _resolve_own_model(
        self,
        *,
        model_id: str | None = None,
        forwarded_model_id: str | None = None,
        forwarded_from_conn_id: str | None = None,
        forwarded_model_provider: str | None = None,
    ) -> Model:
        """
        Resolve the ``Model`` for this hook's own connection, ignoring any fallback chain.

        :param model_id: Model to resolve instead of the one this hook configures.
        :param forwarded_model_id: The primary connection's configured model name,
            forwarded down a fallback chain by :meth:`_resolve_fallback_models` --
            see that method's docstring for when a name is eligible to forward. A
            name with an embedded ``:`` of its own (a vendor's own native id, e.g.
            Bedrock's version-suffixed ``us.anthropic.claude-opus-4-6-v1:0``) is only
            forwarded when *forwarded_model_provider* matches this connection's own
            platform (see :meth:`_get_model_provider`) -- that spelling is only
            meaningful on the platform that produced it.
        :param forwarded_from_conn_id: The primary connection's ID, for error messages
            attributing an unresolvable forwarded name to where it actually came from.
        :param forwarded_model_provider: The primary connection's platform;
            see *forwarded_model_id* above for how it gates forwarding.
        """
        conn, extra = self._get_conn_and_extra()
        # Read up front, so a bad ``model_provider`` in the extra fails even when the model name pins its own.
        model_provider = self._get_model_provider()

        model_name: str | KnownModelName | None = model_id or self._get_configured_model_name()
        forwarded = False
        if (
            not model_name
            and forwarded_model_id
            and not _has_recognized_provider_prefix(forwarded_model_id)
            and (":" not in forwarded_model_id or forwarded_model_provider == model_provider)
        ):
            model_name = forwarded_model_id
            forwarded = True
        if not model_name:
            raise self._build_missing_model_error()
        model_name = self._qualify_model_name(
            model_name,
            forwarded_from_conn_id=forwarded_from_conn_id if forwarded else None,
        )

        api_key: str | None = conn.password or None
        base_url: str | None = conn.host or None

        provider_kwargs = self._get_provider_kwargs(api_key, base_url, extra)
        if provider_kwargs or _provider_takes_retry_options(model_name):
            _kwargs = provider_kwargs  # capture for closure
            if provider_kwargs:
                # Batch polling builds a model per call; the first line says it, the rest would only repeat it.
                log_credentials = self.log.debug if self._logged_explicit_credentials else self.log.info
                log_credentials(
                    "Using explicit credentials for provider with model '%s': %s",
                    model_name,
                    list(provider_kwargs),
                )
                self._logged_explicit_credentials = True

            def _provider_factory(pname: str) -> Any:
                if (
                    pname in _AMBIENT_OAUTH_PROVIDERS
                    and "base_url" in _kwargs
                    and extra.get(_ALLOW_AMBIENT_OAUTH_HOST) is not True
                ):
                    raise ValueError(
                        f"Connection '{self.llm_conn_id}' sets Host for a '{pname}' model. That provider "
                        "authenticates with the worker's own OAuth login, not with the connection, so "
                        "the host would receive that login. Clear Host, or set "
                        f'"{_ALLOW_AMBIENT_OAUTH_HOST}": true in Extra if the worker\'s login is meant '
                        "to be sent to it."
                    )
                provider_cls = infer_provider_class(pname)
                kwargs = self._adapt_connection_fields(pname, provider_cls, _kwargs)
                if kwargs.keys() != _kwargs.keys():
                    # Same throttle as the credentials line above: batch polling rebuilds per call.
                    log_adapted = self.log.debug if self._logged_adapted_fields else self.log.info
                    log_adapted("Passing connection fields to provider '%s' as: %s", pname, ", ".join(kwargs))
                    self._logged_adapted_fields = True
                kwargs = {**self._get_retry_kwargs(pname, provider_cls, extra), **kwargs}
                try:
                    return provider_cls(**kwargs)
                except TypeError as e:
                    raise ValueError(
                        f"Could not build provider '{pname}' from the fields on connection "
                        f"'{self.llm_conn_id}' (fields passed: {', '.join(kwargs)}): {e}. "
                        "Not falling back to environment-variable auth, which would authenticate as a different identity."
                    ) from e

            return infer_model(model_name, provider_factory=_provider_factory)

        return infer_model(model_name)

    def _get_retry_kwargs(
        self, provider_name: str, provider_cls: Any, extra: dict[str, Any]
    ) -> dict[str, Any]:
        """
        Return the ``retry_options`` for a provider class that takes them, or an empty dict.

        Only pydantic-ai's Google providers take ``retry_options``; they get
        ``request_retries`` from the extra, or two retries without it. Every other provider
        keeps its SDK's own retries, so ``request_retries`` on its connection is ignored with a
        warning. A ``retry_options`` that :meth:`_get_provider_kwargs` returns wins over these.

        :raises ValueError: if ``request_retries`` is not a non-negative integer.
        """
        retries = extra.get(REQUEST_RETRIES_EXTRA_KEY)
        if retries is not None and (isinstance(retries, bool) or not isinstance(retries, int) or retries < 0):
            raise ValueError(
                f"'{REQUEST_RETRIES_EXTRA_KEY}' in the extra of connection '{self.llm_conn_id}' must be "
                f"a non-negative integer, got {retries!r}."
            )
        if not _takes_keyword(provider_cls, "retry_options"):
            if retries is not None:
                self.log.warning(
                    "Ignoring '%s' on connection '%s': provider '%s' retries with its own SDK's settings.",
                    REQUEST_RETRIES_EXTRA_KEY,
                    self.llm_conn_id,
                    provider_name,
                )
            return {}
        from google.genai.types import HttpRetryOptions

        attempts = (_DEFAULT_REQUEST_RETRIES if retries is None else retries) + 1
        return {"retry_options": HttpRetryOptions(attempts=attempts)}

    def _build_missing_model_error(self) -> ValueError:
        return ValueError(
            f"No model specified for connection '{self.llm_conn_id}'. Set model_id on the "
            "hook or the Model field on the connection."
        )

    def _build_readiness_backend(
        self, model_name: str, backend_factory: ModelReadinessBackendFactory | None
    ) -> ModelReadinessBackend:
        """
        Build the readiness backend for the provider-prefixed *model_name*.

        *backend_factory* is called with the unprefixed ``model_name`` and the connection's
        ``base_url``; without it only Ollama has a built-in backend.
        """
        provider_prefix, sep, rest = model_name.partition(":")
        if backend_factory is None and provider_prefix != "ollama":
            raise NotImplementedError(
                f"ensure_model_ready has no built-in readiness backend for '{model_name}' on "
                f"connection '{self.llm_conn_id}'; only Ollama is built in. Pass backend_factory= a "
                "callable taking model_name= and base_url= that returns an object with load(); "
                "OllamaBackend and LMStudioBackend are available for models that Ollama and LM Studio serve."
            )
        conn, _ = self._get_conn_and_extra()
        base_url = conn.host or None
        unprefixed_name = rest if sep else model_name
        if backend_factory is not None:
            return backend_factory(model_name=unprefixed_name, base_url=base_url)
        return OllamaBackend(base_url, unprefixed_name)

    def ensure_model_ready(
        self,
        *,
        timeout: float = 300.0,
        backend_factory: ModelReadinessBackendFactory | None = None,
    ) -> None:
        """
        Block until this connection's local model is loaded, asking the server to load it if needed.

        Opt-in, blocks the worker slot, and loads only this hook's own connection. Details and
        limits: :ref:`self_hosted_models_ensure_model_ready`.

        :param timeout: Seconds to wait for the load request, passed to the backend as is. A backend
            may spend it over several requests.
        :param backend_factory: Callable that takes the keyword arguments ``model_name`` (the
            resolved name without its provider prefix) and ``base_url`` (the connection host, or
            ``None``) and returns an object with ``load()`` (see ModelReadinessBackend). When
            given, the model prefix and connection host checks are skipped; a missing model still
            raises ``ValueError``. See :ref:`self_hosted_models_readiness_backend`.
        :raises ValueError: If *timeout* is not a positive finite number or no model is configured;
            also from the default ``OllamaBackend`` when neither the connection host nor the
            ``OLLAMA_BASE_URL`` environment variable is set, and from ``LMStudioBackend`` when the
            connection has no host, the model list has an unexpected shape, or no listed model has a
            ``key`` equal to the model name.
        :raises NotImplementedError: If *backend_factory* is not given and the model's provider
            prefix has no built-in backend (only ``ollama`` has one).
        :raises TimeoutError: If a request times out.
        :raises httpx2.TransportError: If a request cannot reach the server.
        :raises httpx2.HTTPStatusError: If the server answers with an error status. The default
            ``OllamaBackend`` words the message with the model name and the server's error text.
        """
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(f"timeout must be positive and finite, got {timeout}.")
        if not (configured_name := self._get_configured_model_name()):
            raise self._build_missing_model_error()
        model_name = self._qualify_model_name(configured_name)
        backend = self._build_readiness_backend(model_name, backend_factory)

        started = time.monotonic()
        self.log.info("Loading model '%s' for connection '%s'", model_name, self.llm_conn_id)
        backend.load(timeout=timeout)
        self.log.info("Model '%s' is ready after %.1f seconds", model_name, time.monotonic() - started)

    def _get_fallback_conn_ids(self) -> list[str]:
        """
        Return the configured fallback connection IDs, hook argument winning over the extra.

        Blank entries (including whitespace-only ones) are dropped and surviving entries are
        stripped: the Fallback Connections field renders as a textarea that splits on newline,
        and its blur handler only guards against an all-blank value, so a trailing blank line
        is what most saved chains actually look like.
        """
        if self.fallback_conn_ids is not None:
            raw: Any = self.fallback_conn_ids
        else:
            _, extra = self._get_conn_and_extra()
            raw = extra.get(FALLBACK_CONN_IDS_EXTRA_KEY)
            if raw is None:
                raw = []

        if not isinstance(raw, (list, tuple)) or not all(isinstance(item, str) for item in raw):
            raise ValueError(
                f"{FALLBACK_CONN_IDS_EXTRA_KEY} for connection '{self.llm_conn_id}' must be a list "
                f"of connection IDs, got {raw!r}."
            )
        return [stripped for item in raw if (stripped := item.strip())]

    def _resolve_fallback_models(self) -> list[tuple[str, Model]]:
        """
        Resolve each fallback connection's ID and ``Model``, in the configured order.

        Each connection is resolved through the hook registered for its own
        ``conn_type``, so a chain can mix providers whose credentials live in
        different connection fields.  The primary's configured model name -- its
        ``model_id`` argument, or the ``model`` in its own ``extra`` -- is forwarded
        to each fallback as a logical model name: a fallback connection with its own
        ``model`` in ``extra`` uses that instead, but a fallback with none falls
        back to the forwarded name, qualified with *its own* platform prefix.
        Only a *bare* forwarded name is usable this way -- a forwarded name that
        already pins a platform (e.g. ``"openai:gpt-6.1-sol"``) names a model of the
        primary's provider, not this fallback's, so it is not applied; that
        fallback still raises "no model specified" unless its own ``extra`` sets
        a ``model``. Whether a name already pins a platform is decided by
        :func:`_has_recognized_provider_prefix`, not by whether it merely contains a ``:``.
        """
        fallback_conn_ids = self._get_fallback_conn_ids()
        if not fallback_conn_ids:
            return []

        forwarded_model_id = self._get_configured_model_name()
        forwarded_model_provider = self._get_model_provider()

        self.log.info("Resolving LLM fallback chain: %s", " -> ".join([self.llm_conn_id, *fallback_conn_ids]))

        members: list[tuple[str, Model]] = []
        seen: set[str] = set()
        for conn_id in fallback_conn_ids:
            if conn_id == self.llm_conn_id:
                raise ValueError(
                    f"Fallback chain for connection '{self.llm_conn_id}' lists the primary "
                    "connection as one of its own fallbacks; every fallback must differ from "
                    "the primary."
                )
            if conn_id in seen:
                raise ValueError(
                    f"Fallback chain for connection '{self.llm_conn_id}' lists '{conn_id}' more "
                    "than once; every entry must be distinct."
                )
            seen.add(conn_id)

            # ``PydanticAIHook.get_hook(conn_id)`` would fetch this connection twice: once
            # inside itself and once more the first time the new hook's own
            # ``_get_conn_and_extra`` runs (see ``_seed_connection``). Fetch it once here and
            # dispatch the hook class from it directly instead -- this is exactly what
            # ``BaseHook.get_hook`` does internally, so the result still isn't constrained to
            # this class and the type has to be checked here.
            conn = PydanticAIHook.get_connection(conn_id)
            hook = conn.get_hook()
            if not isinstance(hook, PydanticAIHook):
                raise ValueError(
                    f"Fallback connection '{conn_id}' resolves to {type(hook).__name__}, which is "
                    "not a PydanticAIHook. Only pydanticai connection types can be used as "
                    f"fallbacks for '{self.llm_conn_id}'."
                )
            hook._seed_connection(conn)
            if hook._get_fallback_conn_ids():
                raise ValueError(
                    f"Fallback connection '{conn_id}' declares its own "
                    f"{FALLBACK_CONN_IDS_EXTRA_KEY}. Chains are not resolved recursively -- list "
                    f"every provider directly on '{self.llm_conn_id}' instead."
                )
            members.append(
                (
                    conn_id,
                    hook._resolve_own_model(
                        forwarded_model_id=forwarded_model_id,
                        forwarded_from_conn_id=self.llm_conn_id,
                        forwarded_model_provider=forwarded_model_provider,
                    ),
                )
            )

        return members

    def _get_conn_if_model_configured(self) -> Model | None:
        """Return the hook model only when the hook or connection explicitly configures one."""
        if self._get_configured_model_name():
            return self.get_conn()

        if self._get_fallback_conn_ids():
            raise ValueError(
                f"A fallback chain is configured for '{self.llm_conn_id}' but no model is set. "
                "A fallback chain needs an explicit primary model -- set the Model field on the "
                "connection or model_id on the hook. (A model taken from an agent spec file "
                "cannot be wrapped in a fallback chain.)"
            )
        return None

    @overload
    def create_agent(
        self, output_type: type[OutputT], *, instructions: str, **agent_kwargs
    ) -> Agent[object, OutputT]: ...

    @overload
    def create_agent(self, *, instructions: str, **agent_kwargs) -> Agent[object, str]: ...

    @overload
    def create_agent(
        self,
        output_type: type[OutputT],
        *,
        spec_file: str | Path,
        instructions: str | None = ...,
        **agent_kwargs,
    ) -> Agent[object, OutputT]: ...

    @overload
    def create_agent(
        self,
        *,
        spec_file: str | Path,
        instructions: str | None = ...,
        **agent_kwargs,
    ) -> Agent[object, str]: ...

    def create_agent(
        self,
        output_type: type[Any] = str,
        *,
        instructions: str | None = None,
        spec_file: str | Path | None = None,
        **agent_kwargs,
    ) -> Agent[object, Any]:
        """
        Create a pydantic-ai Agent configured with this hook's model.

        When ``[common.ai] otel_export_enabled`` is set and the worker has an
        OpenTelemetry exporter configured, the agent is instrumented to emit
        GenAI spans through Airflow's tracing pipeline. See
        :mod:`airflow.providers.common.ai.observability`.

        What each tool returns or raises while it runs passes through Airflow's secret
        masker before the model sees it, whichever toolset or capability supplied the
        tool: the agent gets a
        :class:`~airflow.providers.common.ai.utils.toolset_base.MaskingCapability` after
        any ``capabilities`` passed in.

        :param output_type: The expected output type from the agent (default: ``str``).
        :param instructions: System-level instructions for the agent.
            Required when *spec_file* is not given. When *spec_file* is given,
            this value is merged with the instructions in the file; omit it to
            use only the file value.
        :param spec_file: Path to a YAML or JSON ``AgentSpec`` file.  When supplied,
            delegates to ``Agent.from_file``. If ``model_id`` or the connection's
            ``model`` extra is set, that model is passed to pydantic-ai; otherwise the
            spec file's ``model`` is used.  A connection that declares
            ``fallback_conn_ids`` but no ``model`` raises ``ValueError`` instead: a model
            resolved from the spec file cannot be wrapped in a fallback chain, so the
            chain would otherwise be dropped silently.
        :param agent_kwargs: Additional keyword arguments passed to the Agent constructor.
        """
        # ``instrument`` is no longer an ``Agent()`` / ``Agent.from_file()``
        # constructor argument in pydantic-ai 2.x; it is configured through the
        # ``agent.instrument`` property (which is unchanged across the 2.x line).
        # Pop any caller-supplied value out of the constructor kwargs and apply
        # it after construction so a caller that passes its own ``instrument``
        # still wins over the provider's auto-instrumentation.
        caller_instrument = agent_kwargs.pop("instrument", _UNSET)

        # Last, so it is the innermost capability; see MaskingCapability.
        agent_kwargs["capabilities"] = [*(agent_kwargs.get("capabilities") or ()), MaskingCapability()]

        if spec_file is not None:
            from_file_kwargs = dict(agent_kwargs)
            model = self._get_conn_if_model_configured()
            if model is not None:
                from_file_kwargs["model"] = model
            if instructions is not None:
                from_file_kwargs["instructions"] = instructions

            agent = Agent.from_file(
                spec_file,
                output_type=output_type,
                **from_file_kwargs,
            )
        else:
            if instructions is None:
                raise ValueError("instructions is required when spec_file is not provided.")
            agent = Agent(self.get_conn(), output_type=output_type, instructions=instructions, **agent_kwargs)

        if caller_instrument is not _UNSET:
            agent.instrument = caller_instrument
        else:
            settings = genai_instrumentation_settings()
            if settings is not None:
                agent.instrument = settings
        return agent

    @overload
    async def acreate_agent(
        self, output_type: type[OutputT], *, instructions: str, **agent_kwargs
    ) -> Agent[object, OutputT]: ...

    @overload
    async def acreate_agent(self, *, instructions: str, **agent_kwargs) -> Agent[object, str]: ...

    @overload
    async def acreate_agent(
        self,
        output_type: type[OutputT],
        *,
        spec_file: str | Path,
        instructions: str | None = ...,
        **agent_kwargs,
    ) -> Agent[object, OutputT]: ...

    @overload
    async def acreate_agent(
        self,
        *,
        spec_file: str | Path,
        instructions: str | None = ...,
        **agent_kwargs,
    ) -> Agent[object, str]: ...

    async def acreate_agent(
        self,
        output_type: type[Any] = str,
        *,
        instructions: str | None = None,
        spec_file: str | Path | None = None,
        **agent_kwargs,
    ) -> Agent[object, Any]:
        """
        Create a pydantic-ai Agent configured with this hook's model, for use inside an async task.

        The async counterpart of :meth:`create_agent`, with the same parameters, built on the
        hook's own worker thread for the reason given in :meth:`aget_conn`. Run the agent with
        ``await agent.run(...)``.
        """
        if spec_file is not None:
            build = functools.partial(
                self.create_agent, output_type, spec_file=spec_file, instructions=instructions, **agent_kwargs
            )
        elif instructions is None:
            raise ValueError("instructions is required when spec_file is not provided.")
        else:
            build = functools.partial(
                self.create_agent, output_type, instructions=instructions, **agent_kwargs
            )
        return await _run_off_loop(build)

    def test_connection(self) -> tuple[bool, str]:
        """
        Test connection by resolving the model.

        A provider class that cannot be built from the connection's fields is reported as a failure
        naming the provider, the fields passed and the provider's ``TypeError`` text.

        Does NOT make an LLM API call — that would be expensive and fail for
        reasons unrelated to connectivity (quotas, billing, rate limits).

        Every connection in ``fallback_conn_ids`` is resolved too, so a
        misconfigured fallback is reported here rather than discovered during
        the outage it was meant to cover.
        """
        try:
            self.get_conn()
        except Exception as e:
            return False, str(e)
        return True, "Model resolved successfully."


class PydanticAIAzureHook(PydanticAIHook):
    """
    Hook for Azure OpenAI via pydantic-ai.

    Connection fields:
        - **password**: Azure API key
        - **host**: Azure endpoint (e.g. ``https://<resource>.openai.azure.com/openai/v1``)
        - **extra** JSON::

            {"model": "azure:gpt-5"}

          ``api_version`` must be omitted when the endpoint path ends in ``/v1``
          or the host is ``*.models.ai.azure.com``. For other endpoints, set it
          here or with ``OPENAI_API_VERSION``.

    :param llm_conn_id: Airflow connection ID.
    :param model_id: Model identifier, e.g. ``"azure:gpt-5"``.
    """

    conn_type = "pydanticai_azure"
    default_conn_name = "pydanticai_azure_default"
    hook_name = "Pydantic AI (Azure OpenAI)"
    model_provider = "azure"

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        """Return custom field behaviour for the Airflow connection form."""
        return {
            "hidden_fields": ["schema", "port", "login"],
            "relabeling": {"password": "API Key", "host": "Azure Endpoint"},
            "placeholders": {
                "host": "https://<resource>.openai.azure.com/openai/v1",
                "extra": '{"model": "azure:gpt-5"}',
            },
        }

    def _get_provider_kwargs(
        self,
        api_key: str | None,
        base_url: str | None,
        extra: dict[str, Any],
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if api_key:
            kwargs["api_key"] = api_key
        if base_url:
            kwargs["azure_endpoint"] = base_url
        if extra.get("api_version"):
            kwargs["api_version"] = extra["api_version"]
        return kwargs


class PydanticAIBedrockHook(PydanticAIHook):
    """
    Hook for AWS Bedrock via pydantic-ai.

    Credentials are resolved in order:

    1. Bearer token in ``extra`` (``api_key``, maps to env ``AWS_BEARER_TOKEN_BEDROCK``).
       Takes precedence over IAM keys if both are set.
    2. IAM keys from ``extra`` (``aws_access_key_id`` + ``aws_secret_access_key``,
       optionally ``aws_session_token``).
    3. Environment-variable / instance-role chain (``AWS_PROFILE``, IAM role, …)
       when no explicit keys are provided.

    Connection fields:
        - **extra** JSON::

            {
              "model": "bedrock:us.anthropic.claude-opus-4-5",
              "region_name": "us-east-1",
              "aws_access_key_id": "AKIA...",
              "aws_secret_access_key": "...",
              "aws_session_token": "...",
              "profile_name": "my-aws-profile",
              "api_key": "bearer-token",
              "base_url": "https://custom-bedrock-endpoint",
              "aws_read_timeout": 60.0,
              "aws_connect_timeout": 10.0
            }

          Leave ``aws_access_key_id`` / ``aws_secret_access_key`` and ``api_key``
          empty to use the default AWS credential chain.

    :param llm_conn_id: Airflow connection ID.
    :param model_id: Model identifier, e.g. ``"bedrock:us.anthropic.claude-opus-4-5"``.
    """

    conn_type = "pydanticai_bedrock"
    default_conn_name = "pydanticai_bedrock_default"
    hook_name = "Pydantic AI (AWS Bedrock)"
    model_provider = "bedrock"

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        """Return custom field behaviour for the Airflow connection form."""
        return {
            "hidden_fields": ["schema", "port", "login", "host", "password"],
            "relabeling": {},
            "placeholders": {
                "extra": (
                    '{"model": "bedrock:us.anthropic.claude-opus-4-5", '
                    '"region_name": "us-east-1"}'
                    "  — leave aws_access_key_id empty for IAM role / env-var auth"
                ),
            },
        }

    def _get_provider_kwargs(
        self,
        api_key: str | None,
        base_url: str | None,
        extra: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Return kwargs for ``BedrockProvider``.

        .. note::
            The ``api_key`` and ``base_url`` parameters (sourced from
            ``conn.password`` and ``conn.host``) are intentionally ignored here.
            Bedrock connections hide those fields in the UI; all config is
            stored in ``extra`` instead.  The ``api_key`` and ``base_url``
            keys below refer to *extra* fields, not the method parameters.
        """
        _str_keys = (
            "aws_access_key_id",
            "aws_secret_access_key",
            "aws_session_token",
            "region_name",
            "profile_name",
            # Bearer-token auth (alternative to IAM key/secret).
            # Maps to AWS_BEARER_TOKEN_BEDROCK env var.
            "api_key",
            # Custom Bedrock runtime endpoint.
            "base_url",
        )
        kwargs: dict[str, Any] = {k: extra[k] for k in _str_keys if extra.get(k)}
        # BedrockProvider expects float for timeout values; JSON integers must be coerced.
        for _timeout_key in ("aws_read_timeout", "aws_connect_timeout"):
            if extra.get(_timeout_key):
                kwargs[_timeout_key] = float(extra[_timeout_key])
        return kwargs


class PydanticAIVertexHook(PydanticAIHook):
    """
    Hook for Google Vertex AI (or Generative Language API) via pydantic-ai.

    Credentials are resolved in order:

    1. ``service_account_info`` (JSON object) in ``extra``
       — loaded into a ``google.auth.credentials.Credentials``
       object and passed as ``credentials`` to ``GoogleCloudProvider``.
    2. ``api_key`` in ``extra`` — for Generative Language API (non-Vertex) or
       Vertex API-key auth.
    3. Application Default Credentials (``GOOGLE_APPLICATION_CREDENTIALS``,
       ``gcloud auth application-default login``, Workload Identity, …) when
       no explicit credentials are provided.

    Connection fields:
        - **extra** JSON::

            {
                "model": "google-cloud:gemini-2.5-flash",
                "project": "my-gcp-project",
                "location": "us-central1",
                "service_account_info": {...},
            }

        Use ``"service_account_info"`` to embed the service-account JSON directly
        (as an object, not a string path).

        ``"vertexai"`` is accepted for backward compatibility but has no effect:
        pydantic-ai now selects Vertex AI vs. the Generative Language API from the
        model prefix (``google-cloud:`` vs. ``google:``) rather than a
        constructor flag, so there is nothing left for this field to control.

    A bare ``model_id`` (or Extra ``model``) always defaults to Vertex AI
    (``google-cloud:``) -- this default is **not** inferred from which
    credential fields are set. ``api_key`` in ``extra`` can mean either the
    Generative Language API or Vertex API-key auth (see credential order
    above), so its presence alone cannot tell the two platforms apart; guessing
    would risk silently authenticating against the wrong endpoint. To use the
    Generative Language API, set an explicit ``google:``-prefixed model id (on
    the hook or the connection's ``model`` extra). ``GoogleProvider`` accepts only
    ``api_key`` and ``base_url`` (without a key it reads ``GOOGLE_API_KEY``), so on
    this connection type that spelling must not set Vertex-only fields
    (``project``, ``location``, ``service_account_info``): they are rejected
    (fail closed).

    :param llm_conn_id: Airflow connection ID.
    :param model_id: Model identifier, e.g. ``"google-cloud:gemini-2.5-flash"``. A
        bare name (e.g. ``"gemini-2.5-flash"``) defaults to Vertex AI; prefix with
        ``google:`` for the Generative Language API.
    """

    conn_type = "pydanticai_vertex"
    default_conn_name = "pydanticai_vertex_default"
    hook_name = "Pydantic AI (Google Vertex AI)"
    model_provider = "google-cloud"

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        """Return custom field behaviour for the Airflow connection form."""
        return {
            "hidden_fields": ["schema", "port", "login", "host", "password"],
            "relabeling": {},
            "placeholders": {
                "extra": (
                    '{"model": "google-cloud:gemini-2.5-flash", '
                    '"project": "my-project", "location": "us-central1"}'
                    "  — add service_account_info (object) for SA auth;"
                    " omit both to use Application Default Credentials"
                ),
            },
        }

    def _get_provider_kwargs(
        self,
        api_key: str | None,
        base_url: str | None,
        extra: dict[str, Any],
    ) -> dict[str, Any]:
        sa_info = extra.get("service_account_info")
        kwargs: dict[str, Any] = {}

        # Scalar kwargs: GoogleCloudProvider takes all four; GoogleProvider only api_key/base_url.
        for _key in ("api_key", "project", "location", "base_url"):
            if extra.get(_key):
                kwargs[_key] = extra[_key]

        # "vertexai" predates pydantic-ai splitting GoogleProvider (Generative Language API)
        # from GoogleCloudProvider (Vertex AI, which hardcodes vertexai=True internally and
        # accepts no such constructor kwarg) in pydantic/pydantic-ai#5336. Forwarding it would
        # raise TypeError, which the base hook's `except TypeError` in get_conn() would turn
        # into a ValueError rejecting the whole connection. Accept the field for backward
        # compatibility but never forward it: which API is used is now controlled by the
        # model prefix.
        if extra.get("vertexai") is not None:
            self.log.warning(
                "The 'vertexai' connection field is ignored; Vertex AI vs. Generative Language "
                "API mode is now selected via the model prefix ('google-cloud:' vs. 'google:')."
            )

        # Service-account credentials — loaded lazily to avoid importing
        # google-auth on non-Vertex code paths (optional heavy dependency).
        if sa_info:
            from google.oauth2 import service_account  # lazy: optional dep

            kwargs["credentials"] = service_account.Credentials.from_service_account_info(
                sa_info,
                scopes=["https://www.googleapis.com/auth/cloud-platform"],
            )

        return kwargs
