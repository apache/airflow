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

.. _howto/model-providers:

Supported model providers
=========================

Every pydantic-ai model call in this provider, from an operator, a decorator or the hook,
reaches its model through one Airflow connection, and the ``provider:`` prefix on the model
name picks the vendor. Switching vendors is a connection
change, not a Dag change. Find your vendor below, install the extra, create the connection
type shown, and set the model name with that prefix.

For the exhaustive, generated-and-hand-written list of every service this provider
reaches (connections and toolsets alike), see :doc:`supported_services`.

.. list-table::
   :header-rows: 1
   :widths: 18 16 18 20 28

   * - Vendor
     - Model prefix
     - Install
     - Connection type
     - Credentials
   * - :ref:`OpenAI <conn-example-openai>`
     - ``openai:``
     - ``[openai]``
     - ``pydanticai``
     - API key in **Password**
   * - :ref:`Anthropic <conn-example-anthropic>`
     - ``anthropic:``
     - ``[anthropic]``
     - ``pydanticai``
     - API key in **Password**
   * - :ref:`Google Gemini API <conn-example-google>`
     - ``google:``
     - ``[google]``
     - ``pydanticai``
     - API key in **Password**, or ``GOOGLE_API_KEY`` in the environment
   * - Google Vertex AI
     - ``google-cloud:``
     - ``[google]``
     - ``pydanticai_vertex`` (:doc:`connections/pydantic_ai_vertex`)
     - Service account or Application Default Credentials
   * - AWS Bedrock
     - ``bedrock:``
     - ``[bedrock]``
     - ``pydanticai_bedrock`` (:doc:`connections/pydantic_ai_bedrock`), or ``pydanticai``
       with AWS credentials in the environment
     - IAM keys, profile or role
   * - Azure OpenAI
     - ``azure:``
     - ``[openai]``
     - ``pydanticai_azure`` (:doc:`connections/pydantic_ai_azure`)
     - API key in **Password**, resource endpoint in **Host**
   * - Groq
     - ``groq:``
     - ``pydantic-ai-slim[groq]``
     - ``pydanticai``
     - API key in **Password**
   * - Mistral AI
     - ``mistral:``
     - ``pydantic-ai-slim[mistral]``
     - ``pydanticai``
     - API key in **Password**
   * - DeepSeek
     - ``deepseek:``
     - ``[openai]``
     - ``pydanticai``
     - API key in **Password**
   * - :ref:`Ollama <conn-example-ollama>`, vLLM and other OpenAI-compatible servers
     - ``openai:``
     - ``[openai]``
     - ``pydanticai`` with the server URL in **Host** (:doc:`self_hosted_models`)
     - Usually none
   * - Snowflake Cortex
     - ``snowflake:``
     - ``pydantic-ai-slim[snowflake]`` for ``pydanticai``, or
       ``apache-airflow-providers-snowflake[common.ai]`` for ``pydanticai_snowflake``
     - ``pydanticai``, or ``pydanticai_snowflake``
       (:doc:`apache-airflow-providers-snowflake:connections/pydantic_ai_snowflake`)
     - ``pydanticai``: a fixed token such as a PAT in **Password** and the account in Extra
       (``account``), or ``SNOWFLAKE_ACCOUNT`` and ``SNOWFLAKE_TOKEN`` in the worker
       environment with **Password** empty. The token is sent unchanged for the life of the hook,
       so use ``pydanticai_snowflake`` for a token that must be refreshed (OAuth, key-pair
       JWT). That type sources OAuth, PAT or key-pair credentials from an existing Snowflake
       connection.
   * - xAI
     - ``xai:``
     - ``pydantic-ai-slim[xai]``
     - ``pydanticai`` (:doc:`connections/pydantic_ai`)
     - API key in **Password**. **Host** is optional and is a gRPC target such as
       ``api.x.ai``, not a URL (``http://`` and ``https://`` are rejected).
   * - LiteLLM proxy
     - ``litellm:``
     - ``[openai]``
     - ``pydanticai`` (:doc:`connections/pydantic_ai`)
     - API key in **Password**, proxy URL in **Host** (required: without it the request, API
       key included, goes to the OpenAI default endpoint)
   * - Databricks Model Serving
     - ``openai-chat:``
     - ``[openai]`` for ``pydanticai``, or
       ``apache-airflow-providers-databricks[common.ai]`` and
       ``apache-airflow-providers-common-ai[openai]`` for ``pydanticai_databricks``
     - ``pydanticai``, or ``pydanticai_databricks``
       (:doc:`apache-airflow-providers-databricks:connections/pydantic_ai_databricks`)
     - For a personal access token with ``pydanticai``: model ``openai-chat:<endpoint>``,
       ``https://<workspace>/serving-endpoints`` in **Host**, token in **Password**. The
       ``pydanticai_databricks`` connection type instead sources PAT, OAuth, Azure or federated
       credentials from an existing Databricks connection, refreshing the token on each request;
       leave **Password** empty.
   * - TypeSafe Jev (decision model, does not write text)
     - ``typesafe:``
     - ``[typesafe]``
     - ``pydanticai`` (:doc:`decision_models`)
     - API key in **Password**
   * - Decision models behind the System One API: Ollama, Strands Decider, Kev and others
       (do not write text)
     - ``system-one:``
     - None (``pydantic-ai-slim`` 2.53.0+)
     - ``pydanticai`` with the server URL in **Host** (:doc:`decision_models`)
     - API key in **Password**, if the server takes one

``[name]`` in the Install column is an extra of this provider, installed as
``pip install "apache-airflow-providers-common-ai[name]"``. The Groq, Mistral and xAI entries
name the matching ``pydantic-ai-slim`` extra instead, because this provider does not ship one
for them. The Snowflake entry lists one install per connection type: ``pydanticai`` uses the
``pydantic-ai-slim`` extra, while the ``pydanticai_snowflake`` type ships with the Snowflake
provider and is installed through its ``[common.ai]`` extra. The ``pydanticai_databricks`` type
ships with the Databricks provider and is installed through its ``[common.ai]`` extra the same way,
together with this provider's ``[openai]`` extra.

On a ``pydanticai`` connection, **Host** is sent as ``base_url`` by default, or as ``api_base``
(LiteLLM) or ``api_host`` (xAI) when the provider class takes that instead. **Password** is sent
as ``api_key``, or as ``token`` (Snowflake). :doc:`connections/pydantic_ai` has the details.

Any other vendor that `pydantic-ai supports <https://ai.pydantic.dev/models/overview/>`__
(Cohere, OpenRouter, Hugging Face and more) works the same
way: install the ``pydantic-ai-slim`` extra named on that vendor's pydantic-ai page, create a
``pydanticai`` connection, and use the prefix from that page.

Hosted OpenAI-compatible services
---------------------------------

A hosted service that exposes the OpenAI-compatible API is set up like a self-hosted server:
a ``pydanticai`` connection with the service's base URL in **Host**, its API key in
**Password**, and the ``openai:`` prefix on the model name. For example, TrustedRouter is an
OpenAI-compatible router:

.. code-block:: json

    {
        "conn_type": "pydanticai",
        "host": "https://api.trustedrouter.com/v1",
        "password": "<api-key>",
        "extra": "{\"model\": \"openai:trustedrouter/auto\"}"
    }

Where the model name goes
-------------------------

Set the model on the connection's **Model** field in ``provider:model`` form, for example
``anthropic:claude-sonnet-5``. An operator's ``model_id`` overrides it for that task, so one
connection can serve several models from the same vendor. The generic ``pydanticai``
connection has no vendor of its own, so a bare model name without a prefix is rejected unless
the connection sets **Default Model Provider**; the Azure, Bedrock and Vertex connection types each supply their own prefix and accept a bare
name. :doc:`connections/pydantic_ai` has every field and the full resolution order.

Reliability across vendors
--------------------------

A connection can name other connections to fail over to when its vendor is unavailable, so
one task can span OpenAI and Anthropic without a code change. See :doc:`provider_fallback`.

Using a model outside an operator
---------------------------------

:doc:`hooks/pydantic_ai` returns the pydantic-ai ``Agent`` or ``Model`` behind a connection
for use in a plain ``@task``. :doc:`hooks/langchain` does the same for LangChain chat and
embedding models, which have their own ``langchain`` connection type.

Pages in this section
---------------------

.. toctree::
    :titlesonly:

    Azure OpenAI <connections/pydantic_ai_azure>
    AWS Bedrock <connections/pydantic_ai_bedrock>
    Google Vertex AI <connections/pydantic_ai_vertex>
    Self-hosted models <self_hosted_models>
    Decision models <decision_models>
    Provider fallback <provider_fallback>
    Connection reference <connections/pydantic_ai>
    Using the hook directly <hooks/pydantic_ai>
    LangChain models <hooks/langchain>
