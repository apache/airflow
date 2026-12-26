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

import math
import re
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from airflow.providers.common.ai.utils.vector_store import (
    check_vector_store_factory,
    open_vector_store,
    query_text_problem,
)
from airflow.providers.common.compat.sdk import (
    AirflowFailException,
    AirflowOptionalProviderFeatureException,
    BaseOperator,
)

if TYPE_CHECKING:
    from llama_index.core.base.embeddings.base import BaseEmbedding
    from llama_index.core.indices.base import BaseIndex
    from llama_index.core.schema import BaseNode, NodeWithScore, QueryBundle
    from llama_index.core.vector_stores.types import BasePydanticVectorStore, MetadataFilters

    from airflow.sdk import Context

# Filter keys and values reach a vector store's own query language, and some stores write them
# into their query text as they are. So with a store, a key must be a plain field name, with
# nothing in a string that such a store could misread. LlamaIndex's file store, behind
# ``index_persist_dir``, compares them in Python and takes any field name and string.
_FILTER_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# Reciprocal rank fusion gives a chunk 1 / (_FUSION_K + rank) from each search that found it.
# 60 is the value from the paper that introduced it (Cormack, Clarke and Buettcher, 2009), and
# the one most tools use: it keeps one search's first few chunks from outweighing everything else.
_FUSION_K = 60

# The stores hybrid_search works with, as "package.ClassName". Many LlamaIndex stores ignore a query
# mode they don't have and run the vector search again, so the keyword results would be a copy of the
# vector results. Add a store once its TEXT_SEARCH mode has been checked to search by keyword.
_KEYWORD_SEARCH_STORES = frozenset({"llama_index.vector_stores.postgres.PGVectorStore"})

# Postgres's error code for a column that doesn't exist.
_UNDEFINED_COLUMN = "42703"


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
    :param filters: Search only the chunks whose metadata matches, such as
        ``{"ticker": "AAPL", "fiscal_year": [2024, 2025]}``. Each key names a metadata field;
        a single value must equal the field, and a list matches any of its values. A chunk
        must match every key. Values are strings or numbers, of the type the metadata holds:
        a year stored as a number is filtered with a number. With ``vector_store``, a key must
        be letters, digits and underscores, and a string can't contain a single quote, a
        backslash, or a colon that starts a word (as in ``doc :1``); ``index_persist_dir`` takes
        any. The store must apply LlamaIndex metadata filters: a chunk that doesn't match them
        fails the task. Supports Jinja templating.
    :param hybrid_search: Also search the chunks' text for the query's words, and merge the
        two lists by rank with reciprocal rank fusion. A chunk that uses the query's exact
        words, such as a product name or a line item, is then found even when vector search
        ranks it low. Needs a ``vector_store`` that returns a ``PGVectorStore`` created with
        ``hybrid_search=True``, on a table that was created that way too. Each chunk's score is then its
        fusion score, not a similarity: ``1 / (60 + rank)`` added up over the searches that
        found it. ``filters`` apply to both searches.
    :param sparse_top_k: How many chunks the keyword search returns before the merge. Defaults
        to ``top_k``. The merged list is cut to ``top_k``. Only with ``hybrid_search``.
    """

    template_fields: Sequence[str] = (
        "query",
        "index_persist_dir",
        "persist_conn_id",
        "embed_model",
        "llm_conn_id",
        "embed_conn_id",
        "embedding_kwargs",
        "filters",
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
        filters: dict[str, Any] | None = None,
        hybrid_search: bool = False,
        sparse_top_k: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        check_vector_store_factory(vector_store)
        if (index_persist_dir is None) == (vector_store is None):
            raise ValueError("Pass either index_persist_dir or vector_store.")
        if hybrid_search and vector_store is None:
            raise ValueError(
                "hybrid_search needs a vector_store that can search by keyword; a persisted index can't."
            )
        if sparse_top_k is not None and not hybrid_search:
            raise ValueError("sparse_top_k is used only with hybrid_search=True.")
        if sparse_top_k is not None and sparse_top_k < 1:
            raise ValueError(f"sparse_top_k must be at least 1, got {sparse_top_k}.")
        self.query = query
        self.index_persist_dir = index_persist_dir
        self.persist_conn_id = persist_conn_id
        self.vector_store = vector_store
        self.embed_model = embed_model
        self.llm_conn_id = llm_conn_id
        self.embed_conn_id = embed_conn_id
        self.embedding_kwargs = embedding_kwargs or {}
        self.top_k = top_k
        self.filters = filters
        self.hybrid_search = hybrid_search
        self.sparse_top_k = sparse_top_k

    def execute(self, context: Context) -> dict[str, Any]:
        try:
            from llama_index.core import StorageContext, VectorStoreIndex, load_index_from_storage
            from llama_index.core.schema import QueryBundle
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)

        # Checked before anything is opened, since a retry can't fix a bad filter.
        metadata_filters = self._build_metadata_filters()
        embed_model = self._resolve_embed_model()
        index: BaseIndex
        if self.vector_store is not None:
            store = open_vector_store(self.vector_store)
            if self.hybrid_search:
                _check_keyword_search(store)
            index = VectorStoreIndex.from_vector_store(store, embed_model=embed_model)
        else:
            # ``__init__`` makes sure there is one when there is no vector store.
            persist_dir = cast("str", self.index_persist_dir)
            storage_context = self._open_storage_context(StorageContext, persist_dir)
            index = load_index_from_storage(storage_context, embed_model=embed_model)

        retriever_kwargs: dict[str, Any] = {"similarity_top_k": self.top_k}
        if metadata_filters is not None:
            retriever_kwargs["filters"] = metadata_filters
        retriever = index.as_retriever(**retriever_kwargs)
        # One query for both searches: vector search embeds it, and keyword search reuses it, so
        # LlamaIndex releases that embed the query for a keyword search too don't embed it twice.
        query_bundle = QueryBundle(self.query)
        results = retriever.retrieve(query_bundle)
        if self.hybrid_search:
            results = self._add_keyword_search(index, query_bundle, results, retriever_kwargs)
        self.log.info("Retrieved %d chunks for query: %s", len(results), self.query[:100])
        if metadata_filters is not None:
            # A store that doesn't apply LlamaIndex metadata filters returns unfiltered chunks
            # without an error, such as another company's filings.
            for node_with_score in results:
                if mismatch := _filter_mismatch(node_with_score.node.metadata, self.filters or {}):
                    raise AirflowFailException(
                        f"{type(index.storage_context.vector_store).__name__} returned a chunk with "
                        f"{mismatch}, which the filters {self.filters} exclude. Use a vector store "
                        "that applies LlamaIndex metadata filters."
                    )
        if metadata_filters is not None and not results:
            self.log.warning(
                "No chunk matches the filters %s. Check the field names, and that each value has "
                "the type the metadata holds.",
                self.filters,
            )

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

    def _add_keyword_search(
        self,
        index: BaseIndex,
        query_bundle: QueryBundle,
        vector_results: list[NodeWithScore],
        retriever_kwargs: dict[str, Any],
    ) -> list[NodeWithScore]:
        """Search the chunks' text for the query's words, and merge both lists by rank."""
        from llama_index.core.vector_stores.types import VectorStoreQueryMode

        sparse_top_k = self.top_k if self.sparse_top_k is None else self.sparse_top_k
        keyword_retriever = index.as_retriever(
            **{**retriever_kwargs, "similarity_top_k": sparse_top_k},
            sparse_top_k=sparse_top_k,
            vector_store_query_mode=VectorStoreQueryMode.TEXT_SEARCH,
        )
        try:
            keyword_results = keyword_retriever.retrieve(query_bundle)
        except Exception as e:
            if not _is_missing_text_column(e):
                raise
            # PGVectorStore adds the column only when it creates the table, so a retry won't help.
            raise AirflowFailException(
                "hybrid_search needs the full-text column text_search_tsv, and the vector store's table "
                "was created without it. Add the column, or fill a new table with a store created with "
                "hybrid_search=True; the LlamaIndexRetrievalOperator docs show both."
            ) from e

        vector_ids = {result.node.node_id for result in vector_results}
        keyword_ids = {result.node.node_id for result in keyword_results}
        self.log.info(
            "Vector search found %d chunks and keyword search %d; %d found by both, "
            "%d only by keyword search.",
            len(vector_ids),
            len(keyword_ids),
            len(vector_ids & keyword_ids),
            len(keyword_ids - vector_ids),
        )
        return _fuse_by_rank([vector_results, keyword_results], top_k=self.top_k)

    def _build_metadata_filters(self) -> MetadataFilters | None:
        """Turn ``filters`` into LlamaIndex ``MetadataFilters``: equal for a value, any of for a list."""
        if not self.filters:
            return None
        if not isinstance(self.filters, dict):
            raise AirflowFailException(
                "filters must be a dict of metadata field names to values, "
                f"got {type(self.filters).__name__}."
            )
        from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

        # Only a vector store may write filters into its query text.
        into_query_text = self.vector_store is not None
        conditions: list[MetadataFilter | MetadataFilters] = []
        for key, value in self.filters.items():
            if not isinstance(key, str) or (into_query_text and not _FILTER_KEY.fullmatch(key)):
                raise AirflowFailException(
                    f"Filter key {key!r} must be a field name made of letters, digits and underscores."
                )
            values = list(value) if isinstance(value, (list, tuple)) else [value]
            if not values:
                raise AirflowFailException(f"Filter {key!r} has an empty list, which no chunk matches.")
            for item in values:
                _check_filter_value(key, item, into_query_text=into_query_text)
            if len({type(item) for item in values}) > 1:
                raise AirflowFailException(f"Filter {key!r} mixes types in its list: use one type.")
            # A single string goes in as a list of one too: PGVectorStore compares an EQ value
            # as a number whenever it reads as one, so a ticker such as "7203" would fail on a
            # table that also holds "AAPL". It compares an IN list as text.
            if isinstance(value, (list, tuple, str)):
                conditions.append(MetadataFilter(key=key, value=values, operator=FilterOperator.IN))
            else:
                conditions.append(MetadataFilter(key=key, value=value, operator=FilterOperator.EQ))
        return MetadataFilters(filters=conditions)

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


def _check_keyword_search(store: BasePydanticVectorStore) -> None:
    """Refuse a store that isn't known to search by keyword, or was created without it."""
    names = {f"{cls.__module__.removesuffix('.base')}.{cls.__name__}" for cls in type(store).__mro__}
    if not names & _KEYWORD_SEARCH_STORES:
        supported = ", ".join(sorted(name.rpartition(".")[2] for name in _KEYWORD_SEARCH_STORES))
        raise AirflowFailException(
            f"hybrid_search works with {supported}, and vector_store returned a {type(store).__name__}, "
            "which isn't known to search by keyword."
        )
    if not getattr(store, "hybrid_search", False):
        raise AirflowFailException(
            f"hybrid_search needs a store that can search by keyword, and this {type(store).__name__} "
            "was created with hybrid_search=False."
        )


def _is_missing_text_column(error: Exception) -> bool:
    """Whether Postgres refused the keyword search because the table has no full-text column."""
    # SQLAlchemy keeps the driver's own error in ``orig``. psycopg2 calls its code ``pgcode``, and
    # the other drivers ``sqlstate``.
    driver_error = getattr(error, "orig", None)
    code = getattr(driver_error, "pgcode", None) or getattr(driver_error, "sqlstate", None)
    return code == _UNDEFINED_COLUMN and "text_search_tsv" in str(driver_error)


def _check_filter_value(key: str, value: Any, *, into_query_text: bool) -> None:
    """Refuse a filter value that isn't a plain string or number, or one a store could misread."""
    # ``bool`` is an ``int``, but stores compare it in different ways, so it is refused too.
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise AirflowFailException(f"Filter {key!r} takes strings and numbers, got {type(value).__name__}.")
    # Some stores write a number into their query text as it is, where nan or inf isn't a number.
    if isinstance(value, float) and not math.isfinite(value):
        raise AirflowFailException(f"Filter {key!r} takes a finite number, got {value!r}.")
    if into_query_text and isinstance(value, str) and (problem := query_text_problem(value)):
        raise AirflowFailException(
            f"Filter {key!r} has a value with {problem}, which some vector stores can't take "
            f"safely: {value!r}."
        )


def _filter_mismatch(metadata: dict[str, Any], filters: dict[str, Any]) -> str | None:
    """
    Name the field of a chunk's metadata that the filters exclude, or return ``None`` if none.

    A number is compared as a number and anything else as text, as ``PGVectorStore`` does, so a
    chunk a store matched is never refused here.
    """
    for key, value in filters.items():
        if key not in metadata:
            return f"no {key}"
        wanted = value if isinstance(value, (list, tuple)) else [value]
        if not any(_same_value(metadata[key], item) for item in wanted):
            return f"{key}={metadata[key]!r}"
    return None


def _same_value(held: Any, wanted: str | int | float) -> bool:
    if not isinstance(wanted, str):
        try:
            return float(held) == wanted
        except (TypeError, ValueError):
            pass
    return str(held) == str(wanted)


def _fuse_by_rank(result_lists: list[list[NodeWithScore]], top_k: int) -> list[NodeWithScore]:
    """
    Merge ranked lists of chunks with reciprocal rank fusion, and keep the best ``top_k``.

    Each chunk scores ``1 / (60 + rank)`` in each list it appears in, and those are added up, so
    a chunk near the top of both lists comes first. Ranks are used, not scores, since a vector
    similarity and a keyword rank aren't on the same scale. Chunks that tie keep the order of
    the lists they first appear in.
    """
    from llama_index.core.schema import NodeWithScore

    scores: dict[str, float] = {}
    nodes: dict[str, BaseNode] = {}
    for results in result_lists:
        for rank, result in enumerate(results, start=1):
            node_id = result.node.node_id
            scores[node_id] = scores.get(node_id, 0.0) + 1.0 / (_FUSION_K + rank)
            nodes.setdefault(node_id, result.node)
    best = sorted(scores, key=lambda node_id: scores[node_id], reverse=True)[:top_k]
    return [NodeWithScore(node=nodes[node_id], score=scores[node_id]) for node_id in best]
