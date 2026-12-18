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

.. _howto/toolset:llamaindex_retrieval:

Document search: ``LlamaIndexRetrievalToolset``
===============================================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Give an agent the index that
:class:`~airflow.providers.common.ai.operators.llamaindex_embedding.LlamaIndexEmbeddingOperator`
built, and let it search for the passages it needs.
:doc:`../operators/llamaindex_retrieval` runs one query, which you write before the
run starts. With this toolset the agent writes the queries: it can split a question
into several searches, and search again with other words when the first passages do
not hold the answer.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_retrieval_toolset.py
    :language: python
    :start-after: [START howto_toolset_llamaindex_retrieval]
    :end-before: [END howto_toolset_llamaindex_retrieval]

The agent's own model comes from ``pydanticai_default``. The toolset embeds each query
with the ``llamaindex`` connection in ``llm_conn_id``, which must give the embedding
model the index was built with. Install the ``llamaindex`` extra.

The tool
--------

``search_documents``
    Takes one argument, ``query``, and returns the ``top_k`` closest passages, best
    match first:

    .. code-block:: json

        {
          "chunks": [
            {
              "text": "Revenue grew 4% on the quarter, driven by ...",
              "score": 0.83,
              "metadata": {"file_path": "reports/2026-q3.pdf", "page_number": 4}
            }
          ]
        }

``metadata`` is what the documents carried when they were embedded, so it is where the
agent finds what to cite. ``description`` opens the tool's description, which is how the
model knows what the index holds and when to search it.

The index is opened on the first search and reused for the rest of the run, so a run
that never searches does not open it. One result holds ``top_k`` passages of the chunk
size the index was built with. Both are yours to set, and a tool result stays in the
message history for the rest of the run, so keep their product small.

A search that cannot run fails the task, and Airflow's task retries take over: the
embedding API is down, the store cannot be reached, or there is no index at
``index_persist_dir``. None of them is something the model can correct.

Searching more than one index
-----------------------------

Give each toolset a ``tool_prefix`` and a ``description``, and the agent chooses where
to look. This one searches a vector store and a persisted index:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_retrieval_toolset.py
    :language: python
    :start-after: [START howto_toolset_llamaindex_retrieval_two_indexes]
    :end-before: [END howto_toolset_llamaindex_retrieval_two_indexes]

``vector_store`` is the same function you pass to ``LlamaIndexEmbeddingOperator``. The
toolset calls it on the first search, so the connection is read then, not each time the
Dag file is parsed.

Parameters
----------

``index_persist_dir``
    Local path or storage URI of the persisted index. Pass this or ``vector_store``.
    Templated when the toolset is passed to ``AgentOperator`` or ``@task.agent``.
``persist_conn_id``
    The connection for the storage when ``index_persist_dir`` is a URI. Templated.
``vector_store``
    A function that takes no arguments and returns the LlamaIndex vector store to
    search. Pass this or ``index_persist_dir``.
``embed_model``
    A model name, or a pre-built ``BaseEmbedding`` for vendors other than OpenAI. It
    must be the model the index was built with.
``llm_conn_id``
    The ``llamaindex`` connection used when ``embed_model`` is a name. Default
    ``llamaindex_default``. Templated.
``embed_conn_id``
    A separate connection for the embedding provider. Falls back to ``llm_conn_id``.
    Templated.
``embedding_kwargs``
    Keyword arguments for the embedding model built from a name, such as
    ``{"dimensions": 256}``. They must match the ones the index was built with. Only
    pass trusted values.
``top_k``
    How many passages one search returns. Default ``5``.
``description``
    What the index holds, for the model.
``tool_prefix``
    A prefix for the tool name, needed when the agent searches more than one index.
``max_retries``
    How many times the model may correct a call with invalid arguments. Default
    ``None``, the agent's ``retries``. See :ref:`toolset-retry-budget`.

When to choose it
-----------------

**Choose it when** the answer is in a few passages of a large set of documents, and you
cannot write the query in advance: a question that needs several lookups, a comparison
across documents, or a follow-up that depends on what the first search found. When one
query written in the Dag is enough, :doc:`../operators/llamaindex_retrieval` followed by
``LLMOperator`` does the same with a single model call. To let the agent open whole
files instead of passages, use :doc:`object_storage`.

**What it cannot do**

- It does not build or update the index. Run ``LlamaIndexEmbeddingOperator`` first, in
  the same Dag or on a schedule of its own.
- It searches by meaning only. The agent cannot filter by metadata or ask for more
  passages than ``top_k``.
- It cannot tell that the embedding model differs from the one the index was built
  with. The search then runs and returns unrelated passages.
- It does not limit what the agent reads within the index. Index only what the agent
  may see, and scope the credentials of the store.

Using it with other agent frameworks
------------------------------------

``LlamaIndexRetrievalToolset`` implements
:class:`~airflow.providers.common.ai.tools.ToolProvider`, so the same tool works in a
Strands or Google ADK agent, or the Anthropic SDK's tool runner, through
``AirflowTools``; see :doc:`../frameworks/index`.
Outside ``AgentOperator``, the templated parameters are used as given: they are not
rendered as templates.
