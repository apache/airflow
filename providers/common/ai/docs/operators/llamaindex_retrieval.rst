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

.. _howto/operator:llamaindex_retrieval:

Retrieve context: ``LlamaIndexRetrievalOperator``
=================================================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Search a LlamaIndex vector store, or load a persisted LlamaIndex index, and run
similarity search. Designed to sit between
:class:`~airflow.providers.common.ai.operators.llamaindex_embedding.LlamaIndexEmbeddingOperator`
(which builds the index) and
:class:`~airflow.providers.common.ai.operators.llm.LLMOperator` (which
synthesises an answer from the retrieved chunks).

Passes the embedding model **directly** to the index it opens -- no LlamaIndex
``Settings`` mutation. The embedding model must match the one the chunks were
embedded with.

Basic usage
-----------

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_hook.py
    :language: python
    :start-after: [START howto_hook_llamaindex_retrieve]
    :end-before: [END howto_hook_llamaindex_retrieve]

``query`` is templated, so Dag-run params, XCom, and Variables all flow
through cleanly.

Cloud-persisted indexes
-----------------------

``index_persist_dir`` accepts the same local-path-or-URI shape as
``LlamaIndexEmbeddingOperator.persist_dir``. Pass ``persist_conn_id`` to point at
the Airflow connection that holds cloud credentials. The operator raises
``FileNotFoundError`` with a clear "did you run LlamaIndexEmbeddingOperator first?"
message when the path is missing.

Searching a vector store
------------------------

To search a LlamaIndex vector store, such as Postgres with pgvector, instead of a persisted
index, pass ``vector_store``: the same function that ``LlamaIndexEmbeddingOperator`` added the
chunks with (see :doc:`llamaindex_embedding`). The operator calls it when the task runs, so the
connection is read then, not each time the Dag file is parsed.

.. code-block:: python

    retrieve = LlamaIndexRetrievalOperator(
        task_id="retrieve",
        query="{{ params.question }}",
        embed_model="text-embedding-3-small",
        vector_store=filings_store,
        top_k=5,
    )

Pass either ``index_persist_dir`` or ``vector_store``. Each chunk's ``metadata`` comes back as it
went in, including its ``document_id``.

Filtering by metadata
---------------------

Pass ``filters`` to search only the chunks whose metadata matches, such as one company's
filings for two years:

.. code-block:: python

    retrieve = LlamaIndexRetrievalOperator(
        task_id="retrieve",
        query="{{ params.question }}",
        embed_model="text-embedding-3-small",
        vector_store=filings_store,
        filters={"ticker": "AAPL", "fiscal_year": [2024, 2025]},
    )

Each key names a metadata field. A single value must equal the field, and a list matches any of
its values. A chunk must match every key. Values are strings and numbers, so a field that holds
``True``, ``False`` or ``None`` can't be filtered by that value. Filters work with
``vector_store`` and with ``index_persist_dir``, and can name any field the chunks carry,
including ``document_id``.

- Give each value the type the metadata holds: a year stored as a number is filtered with a
  number. Jinja renders a templated value as a string, so pass numbers from a task's output, or
  set ``render_template_as_native_obj=True`` on the Dag.
- With ``vector_store``, a key must be letters, digits and underscores, and a string value
  can't contain a single quote, a backslash, or a colon that starts a word (as in ``doc :1``;
  ``s3://`` is fine). Filters reach the store's own query language, and some stores write them
  into their query text as they are, so the task fails without retrying on anything else. This
  matters when a value comes from a user or a model, such as a ticker read from a question.
  With ``index_persist_dir``, LlamaIndex compares filters in Python, so any field name and
  string works, such as ``McDonald's``.
- The store must apply LlamaIndex metadata filters, as ``PGVectorStore`` does. One that ignores
  them returns unfiltered chunks, such as another company's filings, so a chunk that doesn't
  match the filters fails the task without retrying.
- When no chunk matches, the output has no chunks and the task log has a warning.

Hybrid search
-------------

Vector search finds chunks that mean the same as the query, but can rank low a chunk that uses
the query's exact words, such as a product name, a line item or an identifier. With
``hybrid_search=True``, the operator also searches the chunks' text for the query's words, and
merges the two lists by rank with reciprocal rank fusion: a chunk near the top of both lists
comes first, and a chunk only one search found can still make the cut.

The store must be a ``PGVectorStore`` created with ``hybrid_search=True`` and a
``text_search_config`` such as ``"english"``. The embedding operator has to fill the table with
the same store, because ``PGVectorStore`` adds the full-text column only when it creates the
table:

.. code-block:: python

    def filings_store():
        from llama_index.vector_stores.postgres import PGVectorStore

        conn = BaseHook.get_connection("pgvector_default")
        return PGVectorStore.from_params(
            host=conn.host,
            port=str(conn.port or 5432),
            database=conn.schema,
            user=conn.login,
            password=conn.password,
            table_name="filings",
            embed_dim=1536,
            hybrid_search=True,
            text_search_config="english",
        )


    retrieve = LlamaIndexRetrievalOperator(
        task_id="retrieve",
        query="What were iPhone net sales?",
        embed_model="text-embedding-3-small",
        vector_store=filings_store,
        filters={"ticker": "AAPL"},
        top_k=5,
        hybrid_search=True,
        sparse_top_k=10,
    )

- Any other store, a ``PGVectorStore`` created without ``hybrid_search``, or a table without the
  full-text column fails the task without retrying. Many LlamaIndex stores ignore a search mode
  they don't have and run the vector search again, so only a store known to search by keyword is
  accepted. A persisted index can't search by keyword, so ``index_persist_dir`` with
  ``hybrid_search=True`` is an error when the Dag file is parsed.
- Vector search returns ``top_k`` chunks and keyword search ``sparse_top_k`` (``top_k`` when
  unset), and the merged list is cut to ``top_k``. ``filters`` apply to both searches.
- Each chunk's ``score`` is its fusion score, ``1 / (60 + rank)`` added up over the searches that
  found it, not a similarity, so compare it only with other fusion scores.
- The task log says how many chunks each search found, and how many only keyword search found.

To search a table that was created without the column, add it once in Postgres. The chunks don't
need to be embedded again. ``PGVectorStore`` puts ``data_`` before the table's name, and the
language must be the store's ``text_search_config``:

.. code-block:: sql

    ALTER TABLE data_filings ADD COLUMN text_search_tsv tsvector
        GENERATED ALWAYS AS (to_tsvector('english', text)) STORED;
    CREATE INDEX ON data_filings USING gin (text_search_tsv);

``PGVectorStore``'s own hybrid mode adds the keyword results after the vector results without
merging the two rankings, so the operator runs the two searches itself and merges them.

Bring-your-own embedding model
------------------------------

Same shape as ``LlamaIndexEmbeddingOperator``: ``embed_model`` accepts either a
string model name (OpenAI via the hook) or a pre-built ``BaseEmbedding``
instance for non-OpenAI vendors. See the BYO example in
:doc:`llamaindex_embedding`.

Parameters
----------

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Parameter
     - Description
   * - ``query``
     - The query string. Templated.
   * - ``index_persist_dir``
     - Local path or storage URI pointing at the persisted index.
       Templated. Pass this or ``vector_store``.
   * - ``persist_conn_id``
     - Cloud credentials connection ID for ``index_persist_dir`` URIs.
       Templated.
   * - ``vector_store``
     - A function that takes no arguments and returns the LlamaIndex vector store
       to search. Called when the task runs. See `Searching a vector store`_.
       Pass this or ``index_persist_dir``.
   * - ``embed_model``
     - String model name OR pre-built ``BaseEmbedding`` instance. Must
       match the model used when the index was built. Templated.
   * - ``llm_conn_id``
     - Airflow connection ID used when ``embed_model`` is a string. Falls
       back to ``LlamaIndexHook.default_conn_name`` (``llamaindex_default``)
       when ``None``. Templated.
   * - ``embed_conn_id``
     - Optional separate connection ID for the embedding provider. Falls
       back to ``llm_conn_id`` when ``None``. Templated.
   * - ``embedding_kwargs``
     - Additional keyword arguments passed to the embedding model constructor
       when ``embed_model`` is a string or omitted. Options such as
       ``dimensions`` must match those used to build the index. Templated, so
       binding an upstream task's output resolves to the native dictionary
       before execute and preserves typed values such as integer ``dimensions``.
       Values are forwarded without filtering. Connection credentials take
       precedence at the top level, but nested options supported by the underlying
       library can override hook-provided request values, including credentials,
       the model, and the input. Only pass trusted values.
   * - ``top_k``
     - Number of top similarity results to return (default 5).
   * - ``filters``
     - Search only the chunks whose metadata matches: ``{field: value}`` for an equal value,
       ``{field: [values]}`` for any of them. A chunk must match every key. Templated. See
       `Filtering by metadata`_.
   * - ``hybrid_search``
     - Also search the chunks' text by keyword, and merge the two lists by rank. Needs a
       ``vector_store`` that can search by keyword. Default ``False``. See `Hybrid search`_.
   * - ``sparse_top_k``
     - How many chunks the keyword search returns before the merge. Defaults to ``top_k``.
       Only with ``hybrid_search``.

.. seealso::
   `llama_index.embeddings.openai.OpenAIEmbedding <https://developers.llamaindex.ai/python/framework-api-reference/embeddings/openai/>`__
   for valid ``embedding_kwargs`` keys.

Output
------

Returns a dict with::

    {
        "query": str,
        "chunks": [
            {
                "text": str,
                "score": float,  # a fusion score with hybrid_search
                "metadata": dict,
                "node_id": str,
            },
            ...
        ],
    }
