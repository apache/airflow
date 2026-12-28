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
"""Toolset letting an agent search a LlamaIndex vector store or persisted index."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from pydantic_ai.tools import ToolDefinition
from pydantic_ai.toolsets.abstract import ToolsetTool

from airflow.providers.common.ai.utils.tool_definition import (
    build_args_validator,
    return_schema_kwargs,
    serialize_for_llm,
)
from airflow.providers.common.ai.utils.tool_prefix import ToolPrefixMixin
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset, validate_max_retries
from airflow.providers.common.ai.utils.vector_store import (
    check_vector_store_factory,
    open_storage_context,
    open_vector_store,
    resolve_embed_model,
)
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from llama_index.core.base.base_retriever import BaseRetriever
    from llama_index.core.base.embeddings.base import BaseEmbedding
    from llama_index.core.indices.base import BaseIndex
    from llama_index.core.vector_stores.types import BasePydanticVectorStore
    from pydantic_ai._run_context import RunContext

SEARCH_DOCUMENTS = "search_documents"

_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": "What to look for, as a question or a few words that name the topic.",
        },
    },
    "required": ["query"],
}

_DESCRIPTION = (
    "Search the indexed documents for the passages closest in meaning to the query. Returns the "
    "passages, best match first, each with its text, its similarity score and its metadata. "
    "Search again with other words when the passages do not hold the answer."
)


class LlamaIndexRetrievalToolset(ToolPrefixMixin, AirflowToolset):
    """
    Let an agent search a LlamaIndex vector store or persisted index.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Exposes one tool, ``search_documents``, over what
    :class:`~airflow.providers.common.ai.operators.llamaindex_embedding.LlamaIndexEmbeddingOperator`
    built: a vector store (``vector_store``) or a persisted index (``index_persist_dir``).
    Where :class:`~airflow.providers.common.ai.operators.llamaindex_retrieval.LlamaIndexRetrievalOperator`
    runs one query the Dag author wrote, the agent writes its own, and searches again
    when the first passages do not answer the question. The index is opened on the
    first search and reused for the rest of the run.

    :param index_persist_dir: Local path or storage URI (``s3://``, ``gs://``, ...) of
        the persisted index. Pass this or ``vector_store``. Templated when the toolset
        is passed to ``AgentOperator`` / ``@task.agent``.
    :param persist_conn_id: Airflow connection for the storage when
        ``index_persist_dir`` is a URI. Templated like ``index_persist_dir``.
    :param vector_store: A function that takes no arguments and returns the LlamaIndex
        vector store to search, such as a ``PGVectorStore``. It is called on the first
        search, so a connection read inside it is read then, not when the Dag file is
        parsed. Pass this or ``index_persist_dir``.
    :param embed_model: A model name, such as ``"text-embedding-3-small"``, built
        through :class:`~airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook`,
        or a pre-built ``BaseEmbedding``. It must be the model the index was built
        with.
    :param llm_conn_id: Airflow connection for the embedding API when ``embed_model``
        is a name or omitted. Defaults to ``llamaindex_default``. Templated like
        ``index_persist_dir``.
    :param embed_conn_id: A separate connection for the embedding provider. Falls back
        to ``llm_conn_id``. Templated like ``index_persist_dir``.
    :param embedding_kwargs: Keyword arguments for the embedding model built from a
        name, such as ``{"dimensions": 256}``. They must match the ones the index was
        built with. Only pass trusted values.
    :param top_k: How many passages one search returns. Default ``5``. With the chunk
        size the index was built with, this bounds the size of a result.
    :param description: What the index holds, such as ``"Acme's annual reports, 2020 to
        2025"``. It opens the tool's description, so the model knows when to search.
    :param tool_prefix: Prefix for the tool name, e.g. ``"reports"`` gives
        ``reports_search_documents``. Set this when one agent searches more than one
        index, since duplicate tool names are rejected.
    :param max_retries: How many times the model may correct a call with invalid
        arguments before the run fails. ``None`` (the default) uses the agent's tool
        retry budget, its ``retries``, as pydantic-ai's own toolsets do.
    """

    # Rendered, on a copy, by AgentOperator. Deliberately not ``template_fields``, which
    # Airflow's templater would render in place wherever the toolset is nested.
    agent_template_fields: Sequence[str] = (
        "_index_persist_dir",
        "_persist_conn_id",
        "_llm_conn_id",
        "_embed_conn_id",
    )

    def __init__(
        self,
        *,
        index_persist_dir: str | None = None,
        persist_conn_id: str | None = None,
        vector_store: Callable[[], BasePydanticVectorStore] | None = None,
        embed_model: str | BaseEmbedding | None = None,
        llm_conn_id: str | None = None,
        embed_conn_id: str | None = None,
        embedding_kwargs: dict[str, Any] | None = None,
        top_k: int = 5,
        description: str | None = None,
        tool_prefix: str = "",
        max_retries: int | None = None,
    ) -> None:
        self._max_retries = validate_max_retries(max_retries)
        check_vector_store_factory(vector_store)
        if (index_persist_dir is None) == (vector_store is None):
            raise ValueError("Pass either index_persist_dir or vector_store.")
        if top_k < 1:
            raise ValueError(f"top_k must be at least 1, got {top_k}.")
        self._set_tool_prefix(tool_prefix)
        self._index_persist_dir = index_persist_dir
        self._persist_conn_id = persist_conn_id
        self._vector_store = vector_store
        self._embed_model = embed_model
        self._llm_conn_id = llm_conn_id
        self._embed_conn_id = embed_conn_id
        self._embedding_kwargs = embedding_kwargs or {}
        self._top_k = top_k
        self._description = description
        self._retriever: BaseRetriever | None = None

    @property
    def id(self) -> str:
        # Not derived from the index location: a storage URI can carry credentials.
        return f"llamaindex-retrieval{self._get_tool_prefix_id_suffix()}"

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        name = self._build_tool_name(SEARCH_DOCUMENTS)
        return {
            name: ToolsetTool(
                toolset=self,
                tool_def=ToolDefinition(
                    name=name,
                    description=" ".join(filter(None, (self._description, _DESCRIPTION))),
                    parameters_json_schema=_SCHEMA,
                    **return_schema_kwargs({"type": "string"}),
                ),
                max_retries=self._get_tool_max_retries(ctx),
                args_validator=build_args_validator(_SCHEMA),
            )
        }

    async def execute_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        *,
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> str:
        return await self.run_blocking(self._search, tool_args["query"])

    def _search(self, query: str) -> str:
        if self._retriever is None:
            self._retriever = self._open_retriever()
        chunks = [
            {
                "text": node_with_score.node.get_content(),
                "score": node_with_score.score,
                "metadata": node_with_score.node.metadata,
            }
            for node_with_score in self._retriever.retrieve(query)
        ]
        return serialize_for_llm({"chunks": chunks})

    def _open_retriever(self) -> BaseRetriever:
        try:
            from llama_index.core import StorageContext, VectorStoreIndex, load_index_from_storage
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(e)

        # Resolved on use, not in __init__, so AgentOperator's rendering of the fields applies.
        embed_model = resolve_embed_model(
            self._embed_model,
            llm_conn_id=self._llm_conn_id,
            embed_conn_id=self._embed_conn_id,
            embedding_kwargs=self._embedding_kwargs,
        )
        index: BaseIndex
        if self._vector_store is not None:
            index = VectorStoreIndex.from_vector_store(
                open_vector_store(self._vector_store), embed_model=embed_model
            )
        else:
            # ``__init__`` makes sure there is one when there is no vector store.
            storage_context = open_storage_context(
                StorageContext, cast("str", self._index_persist_dir), conn_id=self._persist_conn_id
            )
            index = load_index_from_storage(storage_context, embed_model=embed_model)
        return index.as_retriever(similarity_top_k=self._top_k)
