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
"""Operator for document chunking and embedding via LlamaIndex."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sys
from array import array
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, cast

from airflow.providers.common.ai.durable.base import DURABLE_KEY_PREFIX
from airflow.providers.common.ai.durable.journal import build_task_storage
from airflow.providers.common.ai.exceptions import DurableJournalError
from airflow.providers.common.ai.utils.vector_store import (
    check_vector_store_factory,
    open_vector_store,
    query_text_problem,
)
from airflow.providers.common.compat.sdk import (
    AirflowFailException,
    AirflowOptionalProviderFeatureException,
    BaseOperator,
    conf,
)
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from llama_index.core import Document
    from llama_index.core.base.embeddings.base import BaseEmbedding
    from llama_index.core.schema import BaseNode, TextNode
    from llama_index.core.vector_stores.types import BasePydanticVectorStore

    from airflow.providers.common.ai.durable.base import DurableStorageProtocol
    from airflow.sdk import Context

# One journal entry per batch, keyed by the batch's position; the entry's fingerprint decides
# whether a later attempt can reuse it.
_BATCH_KEY_PREFIX = f"{DURABLE_KEY_PREFIX}embed_batch_"
# The most batches any attempt planned, so cleanup reaches every batch an attempt kept.
_BATCH_COUNT_KEY = f"{DURABLE_KEY_PREFIX}embed_batch_count"
_UNREADABLE = "Durable: could not read the kept batches, so this attempt embeds the rest without keeping them"
_UNRECORDED = "Durable: could not record how many batches this attempt keeps, so it keeps none of them"
# The metadata key that names the source a document came from. It becomes the ``ref_doc_id`` of
# each of the document's chunks, the ID a vector store finds a document's chunks by, so a new
# run replaces them. LlamaIndex writes the same ID under this name into a vector store's metadata.
_DOCUMENT_ID_KEY = "document_id"
# Left out of the embedded text by default: metadata DocumentLoaderOperator adds for bookkeeping
# rather than content, the file's hash and size (``content_hash=True``) and whether a PDF page has
# a text layer, and the document's ID. Embedded with every chunk, a 64-character hash adds noise to
# the vector and takes room from the chunk's text.
_DEFAULT_EXCLUDED_METADATA_KEYS = ("content_sha256", "file_size", "has_text", _DOCUMENT_ID_KEY)
# Chunks per call to the vector store's ``add``, as LlamaIndex's own index inserts them.
_ADD_BATCH_SIZE = 2048


class LlamaIndexEmbeddingOperator(BaseOperator):
    """
    Chunk documents and produce embedding vectors using LlamaIndex.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Bridges document loading (e.g.
    :class:`~airflow.providers.common.ai.operators.document_loader.DocumentLoaderOperator`
    output) and vector storage (pgvector, Pinecone, Weaviate, ...). Input is
    ``list[dict]`` with ``text`` and ``metadata`` keys; output includes the
    embedding vectors ready for downstream storage ingest. With ``vector_store``,
    the operator also adds the chunks to a LlamaIndex vector store itself.

    The operator calls the embedding model **directly** (and passes it to
    ``VectorStoreIndex(..., embed_model=...)`` when persisting) -- it does
    not mutate LlamaIndex's global ``Settings`` singleton, so concurrent
    tasks in the same worker don't race on shared state.

    :param documents: List of dicts with ``text`` and ``metadata`` keys,
        typically from ``DocumentLoaderOperator`` or a ``@task``. Templated,
        so binding via ``my_loader.output`` (XCom direct) resolves to the
        native ``list[dict]`` before ``execute`` runs. A ``document_id`` in a
        document's metadata becomes the ``ref_doc_id`` of each of its chunks, and
        with ``vector_store`` they replace the chunks the store holds under that ID;
        without one, the ``ref_doc_id`` is a new random ID on every run.
    :param embed_model: Either:

        * a string model name (e.g. ``"text-embedding-3-small"``) -- the
          operator constructs an :class:`~.LlamaIndexHook`-backed
          ``OpenAIEmbedding`` from ``llm_conn_id`` / ``embed_conn_id``, or
        * a pre-built ``BaseEmbedding`` instance -- bypass the hook
          entirely for non-OpenAI vendors (e.g.
          ``CohereEmbedding(...)``, ``BedrockEmbedding(...)``).

        Templated, so it works with both literal strings and ``@task``
        output that builds a custom embedder.

    :param llm_conn_id: Airflow connection ID for the embedding API. Falls
        back to :attr:`LlamaIndexHook.default_conn_name` when ``None``.
    :param embed_conn_id: Optional separate Airflow connection ID for the
        embedding provider. Falls back to ``llm_conn_id`` when ``None``.
    :param embedding_kwargs: Additional keyword arguments passed to the embedding
        model constructor without filtering when ``embed_model`` is a string or
        omitted. Nested options supported by the underlying library can override
        hook-provided request values, including credentials, the model, and the
        input. Only pass trusted values.
    :param chunk_size: Chunk size for the sentence splitter.
    :param chunk_overlap: Overlap between chunks.
    :param excluded_metadata_keys: Metadata keys to leave out of the text embedded with
        each chunk. They are also left out of the metadata text an LLM reads from a
        persisted index, so a query engine cannot cite them. Defaults to ``content_sha256``,
        ``file_size`` and ``has_text``, which ``DocumentLoaderOperator`` adds for
        bookkeeping, and ``document_id``. A list replaces the default, so name those keys
        too to keep them out; ``[]`` embeds every key. Every other key is embedded with the
        chunk as a ``key: value`` line. Left-out keys stay in each chunk's ``metadata`` in
        the output.
    :param persist_dir: Optional path to persist the index. Accepts local
        paths and storage URIs (``s3://``, ``gs://``, ...) resolved via
        :class:`~airflow.sdk.ObjectStoragePath`. Not with ``vector_store``.
    :param persist_conn_id: Airflow connection ID for cloud-storage
        credentials when ``persist_dir`` is a URI.
    :param vector_store: A function that takes no arguments and returns the LlamaIndex
        vector store to add the chunks to, such as a ``PGVectorStore``. The operator
        calls it when the task runs, so a connection read inside it is read then, not
        when the Dag file is parsed. The chunks of a document with a ``document_id``
        replace the ones the store holds under that ID: the new chunks are added first,
        then the old ones are deleted, which needs a store that can list and delete
        chunks by ID, as ``PGVectorStore`` can. Other documents' chunks are added. The
        store must keep each chunk's text. Install the ``llama-index-vector-stores-*``
        package for the store. Not with ``persist_dir``.
    :param durable: Whether a retry reuses the batches an earlier attempt already
        embedded instead of embedding them again. Off by default. On Airflow 3.3+ the
        batches are kept in the task state store; before that, in a file under
        ``[common.ai] durable_cache_path``. When there is nowhere to keep them, the task
        logs why and embeds without keeping them. The kept batches are deleted once the
        task succeeds.
    :param durable_batch_size: Number of chunks embedded, and kept, per batch when
        ``durable`` is on. A retry re-embeds only the batches an earlier attempt did not
        finish. Must be above 0.
    :param return_vectors: Whether each chunk in the output carries its ``vector``. By
        default it does unless ``vector_store`` is given, since the store already holds the
        vectors and they make the output large: over 30 KB of JSON per chunk at 1,536
        dimensions.
    """

    template_fields: Sequence[str] = (
        "documents",
        "embed_model",
        "llm_conn_id",
        "embed_conn_id",
        "embedding_kwargs",
        "persist_dir",
        "persist_conn_id",
    )

    def __init__(
        self,
        *,
        documents: list[dict[str, Any]],
        embed_model: str | BaseEmbedding | None = None,
        llm_conn_id: str | None = None,
        embed_conn_id: str | None = None,
        embedding_kwargs: dict[str, Any] | None = None,
        chunk_size: int = 512,
        chunk_overlap: int = 50,
        excluded_metadata_keys: Sequence[str] = _DEFAULT_EXCLUDED_METADATA_KEYS,
        persist_dir: str | None = None,
        persist_conn_id: str | None = None,
        vector_store: Callable[[], BasePydanticVectorStore] | None = None,
        durable: bool = False,
        durable_batch_size: int = 100,
        return_vectors: bool | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if durable_batch_size <= 0:
            raise ValueError(f"durable_batch_size must be above 0, got {durable_batch_size}.")
        check_vector_store_factory(vector_store)
        if persist_dir is not None and vector_store is not None:
            raise ValueError("Pass persist_dir or vector_store, not both.")
        if isinstance(excluded_metadata_keys, str):
            # A string is a sequence too, of its letters, which would leave out the wrong keys.
            raise TypeError(
                f"excluded_metadata_keys must be a list of keys, got the string {excluded_metadata_keys!r}."
            )
        self.documents = documents
        self.embed_model = embed_model
        self.llm_conn_id = llm_conn_id
        self.embed_conn_id = embed_conn_id
        self.embedding_kwargs = embedding_kwargs or {}
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap
        self.excluded_metadata_keys = list(excluded_metadata_keys)
        self.persist_dir = persist_dir
        self.persist_conn_id = persist_conn_id
        self.vector_store = vector_store
        self.durable = durable
        self.durable_batch_size = durable_batch_size
        self.return_vectors = return_vectors

    def execute(self, context: Context) -> dict[str, Any]:
        try:
            from llama_index.core import Document, VectorStoreIndex
            from llama_index.core.node_parser import SentenceSplitter
            from llama_index.core.schema import MetadataMode
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)

        embed_model = self._resolve_embed_model()
        # Checked before any embedding call: that the function returns a vector store, and one that
        # keeps each chunk's text. Opening a store does not always connect to it: PGVectorStore
        # connects when it is first used, after the chunks are embedded, so a wrong password or a
        # missing extension shows up then. With ``durable=True``, a retry reuses those vectors.
        vector_store = open_vector_store(self.vector_store) if self.vector_store is not None else None

        excluded = list(dict.fromkeys(self.excluded_metadata_keys))
        # Left out of the LLM's metadata text too: the splitter sizes each chunk by the longer of
        # the two, so a key left out of only one would still take room from the chunk's text.
        # Every chunk inherits both lists, and keeps them in a persisted index.
        llama_docs = [
            Document(
                text=doc["text"],
                metadata=doc.get("metadata", {}),
                excluded_embed_metadata_keys=list(excluded),
                excluded_llm_metadata_keys=list(excluded),
            )
            for doc in self.documents
        ]
        # Each ID once, though several documents, such as the pages of one file, can share it.
        document_ids = list(
            dict.fromkeys(filter(None, (_get_document_id(doc.metadata) for doc in llama_docs)))
        )
        if vector_store is not None and document_ids:
            # Before embedding, so a store that cannot replace chunks costs nothing.
            _check_can_replace(vector_store, document_ids)

        splitter = SentenceSplitter(chunk_size=self.chunk_size, chunk_overlap=self.chunk_overlap)
        nodes = splitter.get_nodes_from_documents(llama_docs)
        _use_document_ids(llama_docs, nodes)
        self.log.info("Split %d documents into %d chunks", len(llama_docs), len(nodes))

        # ``VectorStoreIndex(...)`` never sets ``.embedding`` on the nodes it
        # is given -- ``_get_node_with_embedding()`` attaches embeddings to
        # ``model_copy()`` copies, so reading ``node.embedding`` afterwards
        # always returns ``None`` (apache/airflow#68416). Embed the original
        # nodes explicitly.
        # ``MetadataMode.EMBED`` matches what ``embed_nodes()`` inside the
        # index embeds (includes metadata, respects
        # ``excluded_embed_metadata_keys``).
        texts = [node.get_content(metadata_mode=MetadataMode.EMBED) for node in nodes]
        storage = self._durable_storage(context)
        if storage is None:
            vectors = embed_model.get_text_embedding_batch(texts, show_progress=False)
            batch_keys: list[str] = []
        else:
            vectors, batch_keys = self._embed_durably(texts, embed_model, storage)
        for node, vector in zip(nodes, vectors, strict=True):
            node.embedding = vector

        if self.persist_dir:
            # The index is only needed for persistence. ``embed_nodes()``
            # inside ``VectorStoreIndex`` skips nodes whose ``.embedding`` is
            # already set, so this reuses the vectors above instead of
            # re-calling the embedding API.
            index = VectorStoreIndex(nodes, embed_model=embed_model, show_progress=False)
            self._persist(index, self.persist_dir)

        if vector_store is not None:
            self._replace_in_store(vector_store, document_ids, nodes)

        if storage is not None and batch_keys:
            # Only now has every step a retry could replay succeeded.
            storage.delete_steps(batch_keys)

        # ``SentenceSplitter`` always returns ``TextNode`` instances, but the
        # base ``get_nodes_from_documents`` signature is typed as
        # ``list[BaseNode]`` (which has no ``.text``). Cast so mypy doesn't
        # flag the ``.text`` access; ``node.embedding`` is populated by the
        # pre-embed step above for every node.
        text_nodes = cast("list[TextNode]", nodes)
        # A store already holds the vectors, and in XCom each one is over 30 KB of JSON at
        # 1,536 dimensions, so by default they are only returned when there is no store.
        return_vectors = self.vector_store is None if self.return_vectors is None else self.return_vectors
        chunks: list[dict[str, Any]] = []
        for node in text_nodes:
            chunk: dict[str, Any] = {"text": node.text, "metadata": node.metadata}
            if return_vectors:
                chunk["vector"] = node.embedding
            chunks.append(chunk)

        return {
            "document_count": len(llama_docs),
            "chunk_count": len(nodes),
            "persist_dir": self.persist_dir,
            "chunks": chunks,
        }

    def _replace_in_store(
        self, store: BasePydanticVectorStore, document_ids: list[str], nodes: Sequence[BaseNode]
    ) -> None:
        """
        Add ``nodes`` to the store, then delete the chunks it held before under ``document_ids``.

        A re-run, or a changed document, then replaces a document's chunks instead of adding a
        second copy. The old chunks are deleted only once every new chunk is in the store, so a
        failure at any step leaves each document with its old chunks, and at worst with some new
        ones beside them, never with none. A retry finds both under the document's ID, adds the
        chunks again and deletes the rest, so after it each chunk is stored once.
        """
        old_ids = _stored_chunk_ids(store, document_ids)
        # The nodes carry their vectors already, so the store only writes them.
        try:
            for start in range(0, len(nodes), _ADD_BATCH_SIZE):
                store.add(nodes[start : start + _ADD_BATCH_SIZE])
        except Exception:
            if document_ids:
                self.log.warning(
                    "Adding the chunks to %s failed. It keeps the old chunks of these %d documents, "
                    "with any new chunks added before the failure, until a run succeeds: %s",
                    type(store).__name__,
                    len(document_ids),
                    ", ".join(document_ids),
                )
            raise
        try:
            for start in range(0, len(old_ids), _ADD_BATCH_SIZE):
                store.delete_nodes(node_ids=old_ids[start : start + _ADD_BATCH_SIZE])
        except Exception:
            self.log.warning(
                "Deleting the old chunks from %s failed. It holds both the old and the new chunks "
                "of these %d documents until a run succeeds: %s",
                type(store).__name__,
                len(document_ids),
                ", ".join(document_ids),
            )
            raise
        self.log.info(
            "Added %d chunks to %s, and deleted the %d it held for %d documents",
            len(nodes),
            type(store).__name__,
            len(old_ids),
            len(document_ids),
        )

    def _resolve_embed_model(self) -> BaseEmbedding:
        """
        Return a ready-to-use ``BaseEmbedding``.

        Three cases:

        * ``None`` or ``str`` -- build an ``OpenAIEmbedding`` via
          ``LlamaIndexHook`` (the framework's documented ``default``
          behaviour).
        * Has ``get_text_embedding_batch`` / ``_get_query_embedding`` --
          treat as a pre-built ``BaseEmbedding`` (duck-typed to avoid
          forcing a ``llama_index`` import here).
        * Anything else -- ``TypeError`` with a clear pointer.
        """
        if self.embed_model is None or isinstance(self.embed_model, str):
            from airflow.providers.common.ai.hooks.llamaindex import LlamaIndexHook

            return LlamaIndexHook(
                llm_conn_id=self.llm_conn_id,
                embed_conn_id=self.embed_conn_id,
                embed_model=self.embed_model,
                embedding_kwargs=self.embedding_kwargs,
            ).get_embedding_model()

        # ``BaseEmbedding`` always exposes these two methods (see
        # ``llama_index.core.base.embeddings.base``); ``execute`` calls
        # ``get_text_embedding_batch``. Duck-typing avoids importing
        # ``llama_index`` here and also catches the case where an
        # unresolved ``XComArg`` slips through.
        if hasattr(self.embed_model, "get_text_embedding_batch") and hasattr(
            self.embed_model, "_get_query_embedding"
        ):
            if self.embedding_kwargs:
                self.log.warning(
                    "embedding_kwargs is ignored when embed_model is a pre-built embedding model"
                )
            return self.embed_model

        raise TypeError(
            "embed_model must be a string model name, a LlamaIndex "
            f"``BaseEmbedding`` instance, or None. Got {type(self.embed_model).__name__!r}."
        )

    def _durable_storage(self, context: Context) -> DurableStorageProtocol | None:
        """Return where finished batches are kept, or ``None`` when ``durable`` is off."""
        if not self.durable:
            return None
        # Embedding again is always safe, so a task with nowhere to keep its batches runs
        # without durability instead of failing; ``default_args={"durable": True}`` reaches
        # this operator too.
        if AIRFLOW_V_3_3_PLUS:
            if "task_state_store" not in context:
                self.log.warning(
                    "Durable: off for this attempt, since there is no task state store to keep "
                    "the batches in; a retry embeds every batch again"
                )
                return None
        elif not conf.get("common.ai", "durable_cache_path", fallback=""):
            self.log.warning(
                "Durable: off for this attempt, since [common.ai] durable_cache_path is not set "
                "to say where to keep the batches; a retry embeds every batch again"
            )
            return None
        return build_task_storage(context)

    def _embed_durably(
        self, texts: list[str], embed_model: BaseEmbedding, storage: DurableStorageProtocol
    ) -> tuple[list[list[float]], list[str]]:
        """
        Embed ``texts`` in batches, reusing each batch an earlier attempt kept for the same input.

        Return the vectors and the keys to delete once the task succeeds.
        """
        model = _model_identity(embed_model)
        batches = [
            texts[start : start + self.durable_batch_size]
            for start in range(0, len(texts), self.durable_batch_size)
        ]
        keys = [f"{_BATCH_KEY_PREFIX}{position}" for position in range(len(batches))]
        fingerprints = [_fingerprint(model, batch) for batch in batches]

        # Embedding again is always safe, unlike repeating an agent's tool calls, so an attempt
        # that cannot read the kept batches goes on without them instead of failing.
        try:
            recorded = _recorded_count(storage.load_step(_BATCH_COUNT_KEY))
        except DurableJournalError:
            # A corrupt journal file before Airflow 3.3, which every later read and write,
            # cleanup included, would hit too.
            self.log.warning(_UNREADABLE, exc_info=True)
            return embed_model.get_text_embedding_batch(texts, show_progress=False), []
        except Exception:
            # Such as an error response from the task state store on Airflow 3.3+. Once this
            # attempt succeeds it deletes the batches at its own positions; the count stays,
            # since it is the only record of any higher positions an earlier attempt kept.
            self.log.warning(_UNREADABLE, exc_info=True)
            return embed_model.get_text_embedding_batch(texts, show_progress=False), keys
        # Record how many batches this attempt may keep before it keeps any. An earlier
        # attempt may have kept more (more chunks, a smaller durable_batch_size, or a clear
        # that kept task state), and a refused save leaves gaps, so cleanup deletes every
        # position up to the highest count recorded instead of probing for the last key. It
        # reaches only the positions a recorded count covers, so an attempt whose count is
        # refused keeps no batch, and cleans up only what the earlier count covers.
        planned = max(recorded, len(batches))
        keeping = planned == recorded or storage.save_step(_BATCH_COUNT_KEY, {"count": planned})
        if not keeping:
            self.log.warning(_UNRECORDED)
            planned = recorded
        cleanup = [f"{_BATCH_KEY_PREFIX}{position}" for position in range(planned)] + [_BATCH_COUNT_KEY]

        readable = True

        def embed_and_keep(position: int) -> list[list[float]]:
            embedded = embed_model.get_text_embedding_batch(batches[position], show_progress=False)
            if readable and keeping:
                storage.save_step(
                    keys[position], {"fingerprint": fingerprints[position], **_encode_batch(embedded)}
                )
            return embedded

        results: list[list[list[float]]] = []
        reused: list[int] = []
        for position, batch in enumerate(batches):
            kept = None
            if readable:
                try:
                    entry = storage.load_step(keys[position])
                except Exception:
                    self.log.warning(_UNREADABLE, exc_info=True)
                    readable = False
                else:
                    kept = _decode_batch(entry, fingerprints[position], len(batch))
            if kept is None:
                results.append(embed_and_keep(position))
            else:
                results.append(kept)
                reused.append(position)

        # The fingerprint covers the settings known to change the vectors, but a pre-built
        # model can have others. Vectors of two sizes mean one of those changed, so the
        # kept batches are embedded again, which keeps every vector from the same model.
        if len({len(vectors[0]) for vectors in results if vectors}) > 1:
            self.log.warning(
                "Durable: the kept batches hold vectors of a different size from this attempt's, "
                "so they are embedded again"
            )
            for position in reused:
                results[position] = embed_and_keep(position)
            reused = []

        self.log.info("Durable: reused %d of %d batches from an earlier attempt", len(reused), len(keys))
        return [vector for vectors in results for vector in vectors], cleanup

    def _persist(self, index: Any, persist_dir: str) -> None:
        """Persist the index to ``persist_dir``; cloud URIs go through ObjectStoragePath."""
        if "://" in persist_dir:
            from airflow.providers.common.compat.sdk import ObjectStoragePath

            target = ObjectStoragePath(persist_dir, conn_id=self.persist_conn_id)
            target.mkdir(parents=True, exist_ok=True)
            # ``str(target)`` returns ``s3://<conn_id>@<bucket>/...`` when
            # ``conn_id`` is set (see ``task-sdk/.../io/path.py``), which
            # fsspec misinterprets. Pass the raw user URI as the path string
            # and the authenticated filesystem separately.
            index.storage_context.persist(persist_dir=persist_dir, fs=target.fs)
        else:
            os.makedirs(persist_dir, exist_ok=True)
            index.storage_context.persist(persist_dir=persist_dir)
        self.log.info("Index persisted to %s", persist_dir)


# The embedding model settings that change the vectors it returns, read by name:
# ``to_payload()`` does not exist at the llama-index-core floor and leaves out
# ``dimensions`` where it does, and ``model_dump()`` includes the API key and the
# embeddings cache.
_MODEL_SETTINGS = ("model_name", "dimensions", "api_base", "api_version", "additional_kwargs")


def _get_document_id(metadata: dict[str, Any]) -> str | None:
    """Return the ``document_id`` in a document's metadata, or ``None`` without one."""
    document_id = metadata.get(_DOCUMENT_ID_KEY)
    return None if document_id in (None, "") else str(document_id)


def _use_document_ids(llama_docs: list[Document], nodes: Sequence[BaseNode]) -> None:
    """
    Point each chunk at its document's ``document_id``, so a vector store can find its chunks by it.

    Several documents can share an ID, such as the pages of one file. LlamaIndex's splitter
    looks a chunk's document up by ID, and with a shared ID it would take the last page's
    metadata for every page, so each document is split under its own random ID and its
    chunks are pointed at the shared one afterwards.
    """
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo

    document_ids = {
        doc.id_: document_id
        for doc in llama_docs
        if (document_id := _get_document_id(doc.metadata)) is not None
    }
    for node in nodes:
        source = node.relationships.get(NodeRelationship.SOURCE)
        if isinstance(source, RelatedNodeInfo) and source.node_id in document_ids:
            node.relationships[NodeRelationship.SOURCE] = source.model_copy(
                update={"node_id": document_ids[source.node_id]}
            )


def _model_identity(embed_model: BaseEmbedding) -> str:
    """Describe the embedding model by its class and the settings that change its vectors."""
    model_class = type(embed_model)
    return json.dumps(
        {
            "class": f"{model_class.__module__}.{model_class.__qualname__}",
            **{name: getattr(embed_model, name, None) for name in _MODEL_SETTINGS},
        },
        sort_keys=True,
        # A value JSON cannot hold, such as an object in additional_kwargs, rarely has a
        # stable repr; a changed fingerprint only means the batch is embedded again.
        default=repr,
    )


def _fingerprint(model: str, texts: list[str]) -> str:
    """Identify a batch by the embedding model and the exact texts, so changed input is embedded again."""
    # A JSON list keeps where each text ends, so ["a\x00b", "c"] and ["a", "b\x00c"] differ.
    return hashlib.sha256(json.dumps([model, texts]).encode()).hexdigest()


def _recorded_count(entry: dict[str, Any] | None) -> int:
    """Return the batch count an earlier attempt recorded, or 0 when there is none."""
    count = entry.get("count") if entry else None
    return count if isinstance(count, int) and count > 0 else 0


def _encode_batch(vectors: list[list[float]]) -> dict[str, Any]:
    """
    Pack a batch's vectors for the journal.

    Base64 of little-endian float64 keeps every value exact at about half the size of JSON
    numbers, which matters for the task state store's value limit.
    """
    packed = array("d", (value for vector in vectors for value in vector))
    if sys.byteorder == "big":
        packed.byteswap()
    return {
        "dim": len(vectors[0]) if vectors else 0,
        "data": base64.b64encode(packed.tobytes()).decode("ascii"),
    }


def _decode_batch(entry: dict[str, Any] | None, fingerprint: str, count: int) -> list[list[float]] | None:
    """Return the kept vectors of a batch, or ``None`` when there are none for this exact input."""
    if not entry or entry.get("fingerprint") != fingerprint:
        return None
    dim = entry.get("dim")
    packed = array("d")
    try:
        packed.frombytes(base64.b64decode(entry["data"], validate=True))
    except (KeyError, TypeError, ValueError):
        # A malformed entry is embedded again, like one for other input.
        return None
    if sys.byteorder == "big":
        packed.byteswap()
    if not isinstance(dim, int) or dim <= 0 or len(packed) != count * dim:
        return None
    return [packed[i : i + dim].tolist() for i in range(0, len(packed), dim)]


def _check_can_replace(store: BasePydanticVectorStore, document_ids: list[str]) -> None:
    """
    Refuse a store that cannot list and delete chunks by ID, and an ID it could misread.

    Replacing a document's chunks needs both: the store lists the chunks held under the
    document's ID, and deletes them by their IDs once the new chunks are in.
    """
    from llama_index.core.vector_stores.types import BasePydanticVectorStore

    for method in ("get_nodes", "delete_nodes"):
        if getattr(type(store), method) is getattr(BasePydanticVectorStore, method):
            raise AirflowFailException(
                f"{type(store).__name__} cannot list and delete chunks by ID ({method}), so the "
                "chunks of a document with a document_id cannot replace the ones it holds."
            )
    for document_id in document_ids:
        # The ID reaches the store's query language when its chunks are listed, and some stores
        # write it into their query text as it is.
        if problem := query_text_problem(document_id):
            raise AirflowFailException(
                f"document_id {document_id!r} has {problem}, which some vector stores can't take "
                "safely. Use another ID, such as a hash of the file's path."
            )


def _stored_chunk_ids(store: BasePydanticVectorStore, document_ids: list[str]) -> list[str]:
    """Return the IDs of the chunks the store holds under each of ``document_ids``."""
    from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

    chunk_ids: list[str] = []
    for document_id in document_ids:
        # IN, not EQ: PGVectorStore compares an EQ value as a number whenever it reads as one,
        # so "7" would also find "007", and a table holding any other ID would fail the query.
        # It compares an IN list as text.
        filters = MetadataFilters(
            filters=[MetadataFilter(key="ref_doc_id", value=[document_id], operator=FilterOperator.IN)]
        )
        try:
            chunk_ids += [node.node_id for node in store.get_nodes(filters=filters)]
        except NotImplementedError as e:
            raise AirflowFailException(
                f"{type(store).__name__} cannot list chunks by document ID, so the chunks of a "
                "document with a document_id cannot replace the ones it holds."
            ) from e
    return list(dict.fromkeys(chunk_ids))
