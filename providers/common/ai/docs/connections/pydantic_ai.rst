 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/connection:pydanticai:

Pydantic AI connection
======================

The `Pydantic AI <https://ai.pydantic.dev/>`__ connection type configures access
to LLM providers via the pydantic-ai framework. A single connection type works with
providers that authenticate with an API key and an optional base URL: OpenAI,
Anthropic, Groq, Mistral, Ollama, vLLM, LiteLLM, and others. The password and host
are renamed to what the provider class accepts (a host or a password it cannot take
is rejected). The only key in ``Extra`` that is passed to the provider class is
``account`` (Snowflake's); every other key is ignored.

Providers that need their own auth flow have dedicated connection types instead:
:doc:`pydantic_ai_azure`, :doc:`pydantic_ai_bedrock`, :doc:`pydantic_ai_vertex`,
and the ``pydanticai_snowflake`` and ``pydanticai_databricks`` types in the Snowflake
and Databricks providers. Snowflake also works on this generic type with a static
token (see the Extra section below); use ``pydanticai_snowflake`` when the token
must be refreshed.

Default Connection IDs
----------------------

The ``PydanticAIHook`` uses ``pydanticai_default`` by default.

Configuring the Connection
--------------------------

Model
    The model identifier in ``provider:model`` format. This field appears as a
    dedicated input in the connection form (via ``conn-fields``) and stores its
    value in ``extra["model"]``.

    Without Default Model Provider (below), the ``provider:`` prefix is required
    here: this generic connection type has no platform of its own (unlike the
    vendor connection types below), so a bare name (e.g. ``gpt-6.1-sol`` without
    ``openai:``) raises ``ValueError`` naming this connection.

    Examples: ``openai:gpt-6.1-sol``, ``anthropic:claude-sonnet-5``,
    ``bedrock:us.anthropic.claude-opus-4-6-v1:0``, ``google:gemini-2.5-flash``

    See `Anthropic's models overview <https://platform.claude.com/docs/en/about-claude/models/overview#latest-models-comparison>`__
    for the current list of Claude model IDs across the Claude API, Amazon Bedrock, and Google Cloud.
    See `OpenAI's models reference <https://developers.openai.com/api/docs/models/all>`__
    for the current list of OpenAI model IDs.

    The model can also be overridden at the hook/operator level via the
    ``model_id`` parameter.

API Key (Password field)
    The API key for your LLM provider. Required for API-key-based providers
    (OpenAI, Anthropic, Groq, Mistral). Leave empty for providers using
    environment-based auth (Bedrock via ``AWS_PROFILE``, Vertex via
    ``GOOGLE_APPLICATION_CREDENTIALS``).

    Sent to the provider class as ``api_key``. For a provider class whose constructor
    takes ``token`` instead, it is sent under that name. A provider class that accepts
    neither rejects the connection rather than falling back to environment-variable auth.
    Keys named ``api_key`` or ``token`` in ``Extra`` are ignored: the password is always
    the source.

Host (optional)
    Base URL for the provider's API. Only needed for custom endpoints. For ``ollama:``
    models it can instead come from the ``OLLAMA_BASE_URL`` environment variable;
    ``openai:`` models, including the Ollama example below that uses
    ``openai:llama3``, read ``OPENAI_BASE_URL`` instead:

    - Ollama: ``http://localhost:11434/v1``
    - vLLM: ``http://localhost:8000/v1``
    - Azure OpenAI with an ``openai:`` model:
      ``https://<resource>.openai.azure.com/openai/v1``. For an ``azure:`` model,
      use the dedicated :doc:`pydantic_ai_azure` connection instead.
    - Any OpenAI-compatible API: the base URL of that service

    Sent to the provider class as ``base_url``. If the class does not take that,
    the first of ``api_base`` (e.g. LiteLLM) or ``api_host`` (e.g. xAI) it does
    take is used instead. A class with none of them cannot be sent the host, so
    ``get_conn()`` raises ``ValueError`` rather than building the provider on its
    default endpoint: clear Host, or use the dedicated connection type for that
    provider. For a class that takes ``api_host`` (xAI), Host is a host name with an
    optional port (e.g. ``api.x.ai:443``), not a URL, and a URL starting with
    ``http://`` or ``https://`` is rejected. Keys named ``base_url``, ``api_base`` or
    ``api_host`` in ``Extra`` are ignored: the host always comes from this field.

    ``openai-codex:`` and ``openai-chatgpt:`` models are rejected when Host is set.
    These providers take no credential from the connection: they authenticate with
    the worker's own Codex CLI or ChatGPT sign-in, which would then be sent to the
    host. To send it there on purpose, for example through a proxy you run, set
    ``"allow_ambient_oauth_host": true`` in Extra.

Extra (JSON, optional)
    A JSON object with additional configuration. Programmatic users can set the
    model directly in extra:

    .. code-block:: json

        {"model": "openai:gpt-6.1-sol"}

    When using the UI, the "Model" field above writes to this same location
    automatically.

    Besides the keys the hook reads itself (``model``, ``model_provider``,
    ``fallback_conn_ids``, ``allow_ambient_oauth_host``), the only key passed to the
    provider class is ``account`` (Snowflake's), as a constructor keyword argument.
    Every other key is ignored, including ``api_key``, ``base_url`` and any provider
    constructor parameter. ``account`` is passed only when it is a non-empty string;
    ``null``, an empty string or any other type is ignored. A provider class that
    does not accept ``account`` makes ``get_conn()`` raise ``ValueError``.
    For example, a LiteLLM proxy with a key and its endpoint: the password is sent as
    ``api_key`` and the host is renamed to ``api_base``.

    .. code-block:: json

        {
            "conn_type": "pydanticai",
            "host": "https://litellm.example.com",
            "password": "sk-...",
            "extra": "{\"model\": \"litellm:my-route\"}"
        }

    A Snowflake account for a ``snowflake:`` model: the password is sent as ``token``
    and ``account`` is the only Extra key passed on. The generic connection sends the
    token in Password unchanged for as long as the hook lives, so it suits a static
    token such as a programmatic access token. For a token that must be refreshed
    (OAuth, key-pair JWT), use the ``pydanticai_snowflake`` connection type from the
    Snowflake provider.

    .. code-block:: json

        {
            "conn_type": "pydanticai",
            "password": "<token>",
            "extra": "{\"model\": \"snowflake:<model>\", \"account\": \"myorg-myaccount\"}"
        }

Default Model Provider
    The pydantic-ai provider to prefix a bare model name with, e.g.
    ``openai-chat``. Stored in ``extra["model_provider"]``. With it set, ``model_id``
    and the Model field can name a model the way the endpoint does (e.g.
    ``claude-sonnet-5-5`` instead of ``openai-chat:claude-sonnet-5-5``). A name
    that already starts with a provider pydantic-ai recognizes is used as is.
    An unknown provider raises ``ValueError`` when the model is resolved.
    ``@task.llm_batch`` applies it the same way, and sends ``openai-chat`` models
    to its OpenAI adapter.

    The form suggests common providers as you type. The suggestions are not a full
    list: any provider the installed pydantic-ai recognizes is accepted, including
    ones a newer pydantic-ai adds.

Fallback Connections
    Other connection IDs to fail over to, in order, while this provider is
    unavailable. Stored in ``extra["fallback_conn_ids"]``. Entries may name any
    ``pydanticai`` connection type, so one chain can span vendors. See
    :doc:`/provider_fallback`.

.. _pydantic-ai-request-retries:

Request retries
---------------

A model request that fails is sent again before the error reaches the task. The OpenAI and
Anthropic SDKs retry twice by default. The ``google-genai`` SDK does not retry unless asked
to, so the hook asks it for two retries on ``google:`` and ``google-cloud:`` models, with
exponential backoff.

To change the number for one task on any of these three, set ``max_retries`` in pydantic-ai's
model settings; ``0`` sends each request once:

.. code-block:: python

    LLMOperator(
        task_id="summarize",
        prompt="Summarize yesterday's incidents.",
        llm_conn_id="my_gemini_conn",
        model_settings={"max_retries": 0},
    )

``AgentOperator`` takes the same setting as
``agent_params={"model_settings": {"max_retries": 0}}``. pydantic-ai does not apply it to every
provider: Bedrock and ``google-interactions:`` models keep their own retries.

What counts as retryable is up to each SDK. For Google it is a 408, 429, 500, 502, 503 or
504 response, a timeout, or a connection that could not be opened; newer ``google-genai``
releases add 529. Unlike the OpenAI and
Anthropic SDKs, ``google-genai`` does not retry a 501, or a connection the server closes
without answering.

Two kinds of Gemini model do not get the default and send each request once, because the hook
does not build their provider: one reached through Pydantic AI Gateway
(``gateway/google-cloud:``), and one named in an agent spec file. Set ``max_retries`` to retry
there.

Examples
--------

.. _conn-example-openai:

OpenAI
^^^^^^

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "password": "sk-...",
        "extra": "{\"model\": \"openai:gpt-6.1-sol\"}"
    }

.. _conn-example-anthropic:

Anthropic
^^^^^^^^^

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "password": "sk-ant-...",
        "extra": "{\"model\": \"anthropic:claude-sonnet-5\"}"
    }

.. _conn-example-ollama:

Ollama (local)
^^^^^^^^^^^^^^

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "host": "http://localhost:11434/v1",
        "extra": "{\"model\": \"openai:llama3\"}"
    }

.. _conn-example-openai-compatible-gateway:

OpenAI-compatible gateway
^^^^^^^^^^^^^^^^^^^^^^^^^

A gateway or proxy that speaks the OpenAI API (LiteLLM, vLLM, an in-house
gateway) often serves models from several vendors and implements only Chat
Completions. Set Default Model Provider to ``openai-chat`` so DAG code can use the
gateway's own model names:

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "host": "https://llm-gateway.example.com/v1",
        "password": "gateway-key",
        "extra": "{\"model_provider\": \"openai-chat\"}"
    }

.. code-block:: python

    @task.llm(llm_conn_id="my_gateway", model_id="claude-sonnet-5-5")
    def summarize(text: str) -> str:
        return f"Summarize: {text}"

``openai:`` resolves to OpenAI's Responses API and ``openai-chat:`` to Chat
Completions, so pick the one the gateway implements.

A ``name:tag`` model id such as ``llama3:70b`` gets the default too. The
exception is a name that is itself a pydantic-ai provider: ``mistral:7b`` goes
to pydantic-ai's own ``mistral`` provider, so write it as
``openai-chat:mistral:7b`` to send it through the gateway.

.. _conn-example-bedrock:

AWS Bedrock
^^^^^^^^^^^

Leave password empty and configure ``AWS_PROFILE`` or IAM role in the environment:

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "extra": "{\"model\": \"bedrock:us.anthropic.claude-opus-4-6-v1:0\"}"
    }

This still works: the ``bedrock:`` model prefix and the environment-variable
credential chain are unchanged. For AWS-specific fields with dedicated UI
inputs (region, IAM keys, profile, bearer token, timeouts) instead of raw
``extra`` JSON, use the :doc:`pydantic_ai_bedrock` connection type.

.. _conn-example-google:

Google Vertex AI / Gemini API
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Leave password empty and configure ``GOOGLE_API_KEY`` (or ``GEMINI_API_KEY``)
in the environment:

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "extra": "{\"model\": \"google:gemini-2.5-flash\"}"
    }

This connects to the Gemini API (Google AI Studio), not Vertex AI: pydantic-ai's
plain ``google:`` provider only reads an API key
(``GOOGLE_API_KEY``/``GEMINI_API_KEY``); it does not fall back to
``GOOGLE_APPLICATION_CREDENTIALS`` or any other Application Default
Credentials source. For project/location-scoped Vertex AI access (service
account or Application Default Credentials), use the
:doc:`pydantic_ai_vertex` connection type with a ``google-cloud:`` model
prefix instead.

.. _pydanticai-model-resolution:

Model Resolution Order
----------------------

The hook reads the model from these sources in priority order:

1. ``model_id`` parameter on the hook/operator
2. ``model`` in the connection's extra JSON (set by the "Model" conn-field in the UI)
3. When this connection is used as a fallback and neither of the above is set, the
   *bare* ``model_id`` forwarded from the primary connection (see :doc:`/provider_fallback`) --
   a forwarded name that already pins a platform is not applied here, since it names a
   model of the primary's own platform.
4. With ``PydanticAIHook.create_agent(spec_file=...)``, the ``model`` declared in the
   spec file, when neither ``model_id`` nor the connection's ``model`` extra is set. A
   connection that declares
   ``fallback_conn_ids`` but no model raises instead, because a spec-file model cannot
   be wrapped in a fallback chain (see :doc:`/hooks/pydantic_ai`).

Whichever of sources 1-3 supplies the name, a name that already pins a recognized platform
(its segment before the first ``:`` is itself a pydantic-ai provider) is used verbatim; a
bare name is qualified with this connection's platform. This generic connection type takes
its platform from Default Model Provider (``extra["model_provider"]``); without one, a bare name reaching
this step raises. The spec-file model of source 4 goes to pydantic-ai unchanged, so write it
with its provider prefix.
