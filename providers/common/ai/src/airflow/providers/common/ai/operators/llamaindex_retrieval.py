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
"""Operator for semantic retrieval from a LlamaIndex vector store or persisted index."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from airflow.providers.common.ai.utils.vector_store import check_vector_store_factory, open_vector_store
from airflow.providers.common.compat.sdk import (
    AirflowOptionalProviderFeatureException,
    BaseOperator,
)

if TYPE_CHECKING:
    from llama_index.core.base.embeddings.base import BaseEmbedding
    from llama_index.core.indices.base import BaseIndex
    from llama_index.core.vector_stores.types import BasePydanticVectorStore

    from airflow.sdk import Context


class LlamaIndexRetrievalOperator(BaseOperator):
    """
    Retrieve relevant document chunks from a LlamaIndex vector store or persisted index.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Searches a LlamaIndex vector store, such as Postgres with pgvector (``vector_store``),
    or loads a previously persisted index (from
    ``LlamaIndexEmbeddingOperator(persist_dir=...)``, ``index_persist_dir``), and runs a
    similarity search against the provided query. Output is a list of chunks with text,
    score, metadata, and node id, ready for downstream synthesis via
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.

    Passes the embedding model **directly** to the index -- no LlamaIndex
    ``Settings`` mutation, so concurrent tasks in the same worker don't
    race on shared state.

    :param query: The query string. Supports Jinja templating.
    :param index_persist_dir: Local path or storage URI (``s3://``,
        ``gs://``, ...) pointing at the persisted LlamaIndex index.
        Resolved via :class:`~airflow.sdk.ObjectStoragePath` when a URI
        scheme is present. Pass this or ``vector_store``.
    :param persist_conn_id: Airflow connection ID for cloud-storage
        credentials when ``index_persist_dir`` is a URI.
    :param vector_store: A function that takes no arguments and returns the LlamaIndex
        vector store to search, such as a ``PGVectorStore``: the store
        ``LlamaIndexEmbeddingOperator`` added the chunks to. The operator calls it when
        the task runs, so a connection read inside it is read then, not when the Dag file
        is parsed. Pass this or ``index_persist_dir``.
    :param embed_model: Either:

        * a string model name (e.g. ``"text-embedding-3-small"``) -- the
          operator constructs an :class:`~.LlamaIndexHook`-backed
          ``OpenAIEmbedding`` from ``llm_conn_id`` / ``embed_conn_id``, or
        * a pre-built ``BaseEmbedding`` instance -- bypass the hook for
          non-OpenAI vendors. Must match the embedding model used when
          the index was originally built.

        Templated, so it works with both literal strings and ``@task``
        output that builds a custom embedder.

    :param llm_conn_id: Airflow connection ID for the embedding API. Falls
        back to :attr:`LlamaIndexHook.default_conn_name` when ``None``.
        Used only when ``embed_model`` is a string (or omitted entirely).
    :param embed_conn_id: Optional separate Airflow connection ID for the
        embedding provider. Falls back to ``llm_conn_id`` when ``None``.
    :param embedding_kwargs: Additional keyword arguments passed to the embedding
        model constructor without filtering when ``embed_model`` is a string or
        omitted. Options that affect vector dimensions must match those used to
        build the index. Nested options supported by the underlying library can
        override hook-provided request values, including credentials, the model,
        and the input. Only pass trusted values.
    :param top_k: Number of top results to retrieve.
    """

    template_fields: Sequence[str] = (
        "query",
        "index_persist_dir",
        "persist_conn_id",
        "embed_model",
        "llm_conn_id",
        "embed_conn_id",
        "embedding_kwargs",
    )

    def __init__(
        self,
        *,
        query: str,
        index_persist_dir: str | None = None,
        persist_conn_id: str | None = None,
        vector_store: Callable[[], BasePydanticVectorStore] | None = None,
        embed_model: str | BaseEmbedding | None = None,
        llm_conn_id: str | None = None,
        embed_conn_id: str | None = None,
        embedding_kwargs: dict[str, Any] | None = None,
        top_k: int = 5,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        check_vector_store_factory(vector_store)
        if (index_persist_dir is None) == (vector_store is None):
            raise ValueError("Pass either index_persist_dir or vector_store.")
        self.query = query
        self.index_persist_dir = index_persist_dir
        self.persist_conn_id = persist_conn_id
        self.vector_store = vector_store
        self.embed_model = embed_model
        self.llm_conn_id = llm_conn_id
        self.embed_conn_id = embed_conn_id
        self.embedding_kwargs = embedding_kwargs or {}
        self.top_k = top_k

    def execute(self, context: Context) -> dict[str, Any]:
        try:
            from llama_index.core import StorageContext, VectorStoreIndex, load_index_from_storage
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)

        embed_model = self._resolve_embed_model()
        index: BaseIndex
        if self.vector_store is not None:
            index = VectorStoreIndex.from_vector_store(
                open_vector_store(self.vector_store), embed_model=embed_model
            )
        else:
            # ``__init__`` makes sure there is one when there is no vector store.
            persist_dir = cast("str", self.index_persist_dir)
            storage_context = self._open_storage_context(StorageContext, persist_dir)
            index = load_index_from_storage(storage_context, embed_model=embed_model)

        retriever = index.as_retriever(similarity_top_k=self.top_k)
        results = retriever.retrieve(self.query)
        self.log.info("Retrieved %d chunks for query: %s", len(results), self.query[:100])

        chunks = [
            {
                "text": node_with_score.node.get_content(),
                "score": node_with_score.score,
                "metadata": node_with_score.node.metadata,
                "node_id": node_with_score.node.node_id,
            }
            for node_with_score in results
        ]

        return {
            "query": self.query,
            "chunks": chunks,
        }

    def _resolve_embed_model(self) -> BaseEmbedding:
        """
        Return a ready-to-use ``BaseEmbedding``.

        Three cases:

        * ``None`` or ``str`` -- build an ``OpenAIEmbedding`` via
          ``LlamaIndexHook`` (the framework's documented ``default``
          behaviour).
        * Has ``get_text_embedding`` / ``_get_query_embedding`` -- treat as
          a pre-built ``BaseEmbedding`` (duck-typed to avoid forcing a
          ``llama_index`` import here).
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
        # ``llama_index.core.base.embeddings.base``). Duck-typing avoids
        # importing ``llama_index`` here and also catches the case where an
        # unresolved ``XComArg`` slips through.
        if hasattr(self.embed_model, "get_text_embedding") and hasattr(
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

    def _open_storage_context(self, storage_context_cls: Any, persist_dir: str) -> Any:
        """Open a ``StorageContext`` from a local path or storage URI."""
        if "://" in persist_dir:
            from airflow.providers.common.compat.sdk import ObjectStoragePath

            source = ObjectStoragePath(persist_dir, conn_id=self.persist_conn_id)
            if not source.is_dir():
                raise FileNotFoundError(
                    f"Persisted LlamaIndex index not found at '{persist_dir}'. "
                    "Did you run LlamaIndexEmbeddingOperator with the same persist_dir first?"
                )
            # ``str(source)`` returns ``s3://<conn_id>@<bucket>/...`` when
            # ``conn_id`` is set (see ``task-sdk/.../io/path.py``), which
            # fsspec misinterprets. Pass the raw user URI as the path string
            # and the authenticated filesystem separately.
            return storage_context_cls.from_defaults(
                persist_dir=persist_dir,
                fs=source.fs,
            )

        if not Path(persist_dir).is_dir():
            raise FileNotFoundError(
                f"Persisted LlamaIndex index not found at '{persist_dir}'. "
                "Did you run LlamaIndexEmbeddingOperator with the same persist_dir first?"
            )
        return storage_context_cls.from_defaults(persist_dir=persist_dir)
