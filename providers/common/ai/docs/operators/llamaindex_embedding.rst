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

.. _howto/operator:llamaindex_embedding:

Embed documents: ``LlamaIndexEmbeddingOperator``
================================================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Chunk a ``list[dict]`` of documents and produce embedding vectors using
LlamaIndex. Designed to feed the output of
:class:`~airflow.providers.common.ai.operators.document_loader.DocumentLoaderOperator`
into vector storage (pgvector, Pinecone, Weaviate, ...).

The operator calls the embedding model **directly** (and passes it to
``VectorStoreIndex(..., embed_model=...)`` when persisting) -- it does not
mutate LlamaIndex's global ``Settings`` singleton, so concurrent tasks in the
same worker process don't race on shared model state.

Basic usage
-----------

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_hook.py
    :language: python
    :start-after: [START howto_hook_llamaindex_embed]
    :end-before: [END howto_hook_llamaindex_embed]

``documents`` is templated, so ``loader.output`` (XCom direct) is resolved
to a native ``list[dict]`` before ``execute`` runs.

Bring-your-own embedding model
------------------------------

LlamaIndex doesn't ship a universal embedding-model initializer, so the
operator's ``embed_model`` parameter accepts either:

* a string model name (e.g. ``"text-embedding-3-small"``) -- the operator
  constructs an ``OpenAIEmbedding`` via
  :class:`~airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook`
  using ``llm_conn_id`` / ``embed_conn_id``, or
* a pre-built ``BaseEmbedding`` instance -- bypass the hook entirely. Use
  this for Cohere, Bedrock, Vertex, HuggingFace, etc.:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_hook.py
    :language: python
    :start-after: [START howto_hook_llamaindex_byo_embed_model]
    :end-before: [END howto_hook_llamaindex_byo_embed_model]

Persisting to cloud storage
---------------------------

``persist_dir`` accepts local paths and storage URIs (``s3://``, ``gs://``,
``azure://``, ``file://``) resolved via
:class:`~airflow.sdk.ObjectStoragePath`. Pass ``persist_conn_id`` to
point at the Airflow connection that holds the cloud credentials:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_hook.py
    :language: python
    :start-after: [START howto_hook_llamaindex_cloud_persist]
    :end-before: [END howto_hook_llamaindex_cloud_persist]

Metadata in the embedded text
-----------------------------

LlamaIndex embeds each chunk with its document's metadata, one ``key: value`` line per key
before the chunk's text, so a key such as ``file_name`` or ``page_number`` can help a query
find the chunk. By default the operator leaves out ``content_sha256``, ``file_size`` and
``has_text``, which ``DocumentLoaderOperator`` adds for bookkeeping: a 64-character hash in every
chunk would add noise to its vector and take room from its text. It also leaves out
``document_id`` (see `Replacing a document's chunks`_). ``excluded_metadata_keys``
replaces that list: pass ``[]`` to embed every key, for example when ``file_size`` is a real
field of your documents, or add a key such as a long ``file_path`` by naming the defaults with
it: ``["content_sha256", "file_size", "has_text", "document_id", "file_path"]``.

Left-out keys stay in each chunk's ``metadata`` in the output, so they can still filter
results or tell a changed file from an unchanged one. They are also left out of the metadata
text an LLM reads from a persisted index, since the splitter sizes each chunk by the longer of
the two texts, so a query engine's LLM cannot cite them. Leaving out ``file_path`` shortens every
chunk's embedded text, and also keeps the path out of the LLM's citations.

Adding the chunks to a vector store
-----------------------------------

With ``vector_store``, the operator adds the chunks and their vectors to a LlamaIndex vector
store, such as Postgres with pgvector, instead of saving an index as files. ``vector_store`` is
a function that takes no arguments and returns the store. The operator calls it when the task
runs, so the connection is read then, not each time the Dag file is parsed. Install the store's
package, such as ``llama-index-vector-stores-postgres``:

.. code-block:: python

    import hashlib

    from airflow.sdk import BaseHook, task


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
        )


    @task
    def with_document_ids(documents: list[dict]) -> list[dict]:
        # One ID per file, which its pages share, so a re-run replaces the file's chunks.
        for document in documents:
            path = document["metadata"]["file_path"]
            document["metadata"]["document_id"] = hashlib.sha256(path.encode()).hexdigest()
        return documents


    embed = LlamaIndexEmbeddingOperator(
        task_id="embed",
        documents=with_document_ids(loader.output),
        embed_model="text-embedding-3-small",
        vector_store=filings_store,
    )

``DocumentLoaderOperator`` doesn't set a ``document_id``, so ``with_document_ids`` gives each
document a hash of its file's path as one. A hash works for any path, while a path can contain
characters an ID can't (see `Replacing a document's chunks`_). Without a ``document_id``, every
run adds another copy of each chunk.

``LlamaIndexRetrievalOperator`` searches the same store when it is given the same function. The
operator's output then leaves out the vectors (see `Output`_). The store must keep each chunk's
text, as the database stores do. LlamaIndex's in-memory
``SimpleVectorStore`` does not, so it is refused. ``vector_store`` and ``persist_dir`` cannot be
used together.

Replacing a document's chunks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A ``document_id`` in a document's metadata names the source the document came from, such as a
file's path; the pages of one file share it. Every chunk of the document is stored under it as
LlamaIndex's ``ref_doc_id``, and by default it is left out of the embedded text. The operator
adds the new chunks first, then deletes the chunks the store held before under each
``document_id`` in the run, so:

* a re-run, or a changed document, replaces the document's chunks instead of adding a second
  copy;
* a retry after a failure stores each chunk once. With ``durable=True``, the retry also reuses
  the vectors the failed attempt kept, which are deleted only once every chunk is in the store;
* a ``document_id`` the run does not include keeps its chunks. One the run does include loses
  every chunk it held, so a run must include all the documents that share an ID, such as all
  the pages of a file.

A document without a ``document_id`` gets a new random ID, so its chunks are added again on
every run, and a retry can store some of them twice.

Keep the documents that share an ID in one task instance, and one writer to the store at a time.
If the pages of a file land in two mapped task instances, such as with ``.expand(documents=...)``
over pages, the instance that runs last replaces the other's chunks, and two that overlap can
leave both sets. Two overlapping runs of a Dag do the same. Map by
file, so each instance gets whole files, and keep writers from overlapping: set
``max_active_runs=1`` on the Dag, or give every task that writes to the store a pool with one
slot, which also covers other Dags that write to it. Chunks are only replaced by ID, so two Dags
that use the same ``document_id`` for different documents replace each other's chunks.

The add and the delete are separate steps, and a failure never leaves a document without
chunks. If the add fails, each document keeps its old chunks, with any new ones added before the
failure beside them; if the delete fails, the store holds both. A retry, or the next run, finds
both under the document's ID, adds the chunks again and deletes the rest. The task log names the
documents.

Replacing needs a store that can list and delete chunks by ID (``get_nodes`` and
``delete_nodes``), as ``PGVectorStore`` can. A ``document_id`` can't contain a single quote, a
backslash, or a colon that starts a word (as in ``doc :1``; ``s3://`` and ``urn:sec:1`` are
fine), since some stores write it into their query text as it is when they list its chunks.
A store that can't replace chunks, or such an ID, fails the task without retrying, before
anything is embedded. Opening the store does not always connect to it: ``PGVectorStore`` connects when it is first used, after the chunks are
embedded, so a wrong password or a missing ``vector`` extension shows up then; with
``durable=True``, a retry reuses the vectors.

Resuming after a failure
------------------------

With ``durable=True``, the operator embeds in batches of ``durable_batch_size`` and
keeps each finished batch, so a retry embeds only what an earlier attempt did not
finish. The example under `Basic usage`_ turns it on with ``durable=True``,
``durable_batch_size=100`` and ``retries=3``. A retry says in the task log how many
batches it reused:

.. code-block:: text

    Durable: reused 2 of 3 batches from an earlier attempt

A kept batch is reused only for the exact same chunk texts and the same
embedding model: its class, ``model_name``, ``dimensions``, ``api_base``,
``api_version`` and ``additional_kwargs``. Other settings of a pre-built model are not
compared, but kept vectors of a different size from the ones the retry embeds are
embedded again. The kept batches are deleted once the task succeeds.

On Airflow 3.3+ they are kept in the task state store; before that, in a file under
``[common.ai] durable_cache_path`` (:ref:`durable-journal-storage`). When there is
nowhere to keep them, such as before Airflow 3.3 with no ``durable_cache_path``, the
task log says so and the task embeds every batch, as it does with ``durable=False``.
So ``default_args={"durable": True}``, which also reaches resumable operators such as
``KubernetesPodOperator``, never fails an embedding task. Nor do kept batches that
cannot be read, since embedding again is always safe: the task logs a warning and
embeds the rest without keeping them. That covers a corrupt journal file, which is
left as it is, and S3 without ``s3:ListBucket`` before Airflow 3.3, where every read
fails, so every attempt embeds all its batches and keeps none. On Airflow 3.3+ an error
response from the task state store is handled the same way, and the task then deletes
only the batches at its own positions when it succeeds.

Kept batches are large. A batch of 100 ``text-embedding-3-small`` vectors (1,536
values each) takes about 1.6 MB, about 25 times the task state store's default
``[state_store] max_value_storage_bytes`` of 64 KB. A larger value is still written to
the metadata database, with a warning in the task log, unless
``[workers] state_store_backend`` offloads it to external storage, so set that before
turning on ``durable`` for a large corpus. The kept batches have no expiry. On Airflow
3.3+, a task that fails on its last retry keeps them until its Dag run is deleted, or
until someone deletes them through the REST API (:ref:`durable-journal-storage`).
Before 3.3 they stay in the task's journal file under ``durable_cache_path``, which
neither of those reaches, so remove old files there yourself.

Before Airflow 3.3, every kept batch rewrites the whole journal file, so the bytes
written grow with the square of the number of batches: 100 batches of about 1.6 MB
write about 8 GB in all. A larger ``durable_batch_size`` means fewer rewrites, at the
cost of more work redone on a retry.

Parameters
----------

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Parameter
     - Description
   * - ``documents``
     - ``list[dict]`` with ``text`` / ``metadata`` keys. Templated, so
       binding ``loader.output`` resolves to the native list before
       execute.
   * - ``embed_model``
     - String model name OR pre-built ``BaseEmbedding`` instance. Templated.
   * - ``llm_conn_id``
     - Airflow connection ID used when ``embed_model`` is a string. Falls
       back to ``LlamaIndexHook.default_conn_name`` (``llamaindex_default``)
       when ``None``. Templated.
   * - ``embed_conn_id``
     - Optional separate connection ID for the embedding provider. Falls
       back to ``llm_conn_id`` when ``None``. Templated.
   * - ``embedding_kwargs``
     - Additional keyword arguments passed to the embedding model constructor
       when ``embed_model`` is a string or omitted, for example
       ``{"dimensions": 128}``. Templated, so binding an upstream task's output
       resolves to the native dictionary before execute and preserves typed
       values such as integer ``dimensions``. When persisting an index, record
       and reuse shape-affecting values such as ``dimensions`` in the retrieval
       operator's ``embedding_kwargs``. Values are forwarded without filtering.
       Connection credentials take precedence at the top level, but nested
       options supported by the underlying library can override hook-provided
       request values, including credentials, the model, and the input. Only pass
       trusted values.
   * - ``chunk_size``
     - Sentence-splitter chunk size (default 512).
   * - ``chunk_overlap``
     - Overlap between chunks (default 50).
   * - ``excluded_metadata_keys``
     - Metadata keys left out of the embedded text, and of the metadata text an LLM
       reads from a persisted index, so it cannot cite them. Defaults to
       ``content_sha256``, ``file_size``, ``has_text`` and ``document_id``; a list
       replaces the default, and ``[]`` embeds every key. See
       `Metadata in the embedded text`_.
   * - ``persist_dir``
     - Local path or storage URI to persist the LlamaIndex index. Templated. Not
       with ``vector_store``.
   * - ``persist_conn_id``
     - Cloud credentials connection ID for ``persist_dir`` URIs. Templated.
   * - ``vector_store``
     - A function that takes no arguments and returns the LlamaIndex vector store
       to add the chunks to. Called when the task runs. The chunks of a document
       with a ``document_id`` replace the ones the store holds under that ID. See
       `Adding the chunks to a vector store`_.
   * - ``durable``
     - ``True``: a retry reuses the batches an earlier attempt finished. ``False``
       (default): off. See `Resuming after a failure`_.
   * - ``durable_batch_size``
     - Chunks embedded and kept per batch when ``durable`` is on (default 100).
   * - ``return_vectors``
     - Whether each chunk in the output carries its ``vector``. By default it does
       unless ``vector_store`` is given. See `Output`_.

.. seealso::
   `llama_index.embeddings.openai.OpenAIEmbedding <https://developers.llamaindex.ai/python/framework-api-reference/embeddings/openai/>`__
   for valid ``embedding_kwargs`` keys.

Output
------

Returns a dict with::

    {
        "document_count": int,
        "chunk_count": int,
        "persist_dir": str | None,
        "chunks": [
            {"text": str, "metadata": dict, "vector": list[float]},
            ...
        ],
    }

``vector`` is computed over the chunk's metadata-enriched content
(LlamaIndex's ``MetadataMode.EMBED``, the same content ``VectorStoreIndex``
embeds), without the keys left out of it, while ``text`` is the raw chunk text
without metadata. ``metadata`` has every key, including those left out.

With ``vector_store``, the chunks have no ``vector`` unless ``return_vectors=True``:
the store already holds the vectors, and each one is over 30 KB of JSON at 1,536
dimensions, so a few thousand chunks would put tens of megabytes into XCom.
``return_vectors=False`` leaves them out without a store too.
