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
"""An in-memory LlamaIndex vector store that keeps each chunk's text, as PGVectorStore does."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from llama_index.core.vector_stores.types import (
    BasePydanticVectorStore,
    FilterOperator,
    MetadataFilter,
    VectorStoreQuery,
    VectorStoreQueryMode,
    VectorStoreQueryResult,
)
from llama_index.core.vector_stores.utils import (
    build_metadata_filter_fn,
    metadata_dict_to_node,
    node_to_metadata_dict,
)
from pydantic import PrivateAttr

if TYPE_CHECKING:
    from llama_index.core.schema import BaseNode
    from llama_index.core.vector_stores.types import MetadataFilters


class MemoryVectorStore(BasePydanticVectorStore):
    """
    Keep rows the way a database store does: text, vector, and LlamaIndex's metadata dict.

    Rows go through ``node_to_metadata_dict`` and back through ``metadata_dict_to_node``, the
    helpers ``PGVectorStore`` and the other database stores use, so a test sees what a real
    store would give back.
    """

    stores_text: bool = True
    # Whether the store answers keyword searches, as PGVectorStore created with hybrid_search does.
    keyword_search: bool = True
    _rows: list[dict[str, Any]] = PrivateAttr(default_factory=list)
    _add_calls: list[int] = PrivateAttr(default_factory=list)
    _listed: list[str] = PrivateAttr(default_factory=list)
    _list_operators: list[FilterOperator] = PrivateAttr(default_factory=list)
    _deleted_chunks: list[list[str]] = PrivateAttr(default_factory=list)
    _delete_calls: list[str] = PrivateAttr(default_factory=list)
    _queries: list[VectorStoreQuery] = PrivateAttr(default_factory=list)

    @property
    def client(self) -> None:
        return None

    @property
    def rows(self) -> list[dict[str, Any]]:
        return self._rows

    @property
    def add_calls(self) -> list[int]:
        """How many chunks each call to ``add`` was given."""
        return self._add_calls

    @property
    def listed(self) -> list[str]:
        """The document ID each call to ``get_nodes`` listed the chunks of."""
        return self._listed

    @property
    def list_operators(self) -> list[FilterOperator]:
        """The operator of each ``ref_doc_id`` filter ``get_nodes`` was given."""
        return self._list_operators

    @property
    def deleted_chunks(self) -> list[list[str]]:
        """The chunk IDs each call to ``delete_nodes`` was given."""
        return self._deleted_chunks

    @property
    def delete_calls(self) -> list[str]:
        """The document ID each call to ``delete`` was given."""
        return self._delete_calls

    @property
    def queries(self) -> list[VectorStoreQuery]:
        """Every query the store was given, in order."""
        return self._queries

    def add(self, nodes: Sequence[BaseNode], **kwargs: Any) -> list[str]:
        self._add_calls.append(len(nodes))
        for node in nodes:
            self._rows.append(
                {
                    "node_id": node.node_id,
                    "text": node.get_content(),
                    "embedding": node.get_embedding(),
                    "metadata": node_to_metadata_dict(node, remove_text=True, flat_metadata=False),
                }
            )
        return [node.node_id for node in nodes]

    def _matching(self, node_ids: list[str] | None, filters: MetadataFilters | None) -> list[dict[str, Any]]:
        """The rows with one of ``node_ids`` that match ``filters``."""
        rows = {row["node_id"]: row for row in self._rows}
        # The same filter function LlamaIndex's own file store uses.
        matches = build_metadata_filter_fn(lambda node_id: rows[node_id]["metadata"], filters)
        return [
            row
            for row in self._rows
            if (node_ids is None or row["node_id"] in node_ids) and matches(row["node_id"])
        ]

    def get_nodes(
        self, node_ids: list[str] | None = None, filters: MetadataFilters | None = None, **kwargs: Any
    ) -> list[BaseNode]:
        for f in filters.filters if filters else []:
            if isinstance(f, MetadataFilter) and f.key == "ref_doc_id":
                self._listed += [str(v) for v in (f.value if isinstance(f.value, list) else [f.value])]
                self._list_operators.append(f.operator)
        return [
            metadata_dict_to_node(row["metadata"], text=row["text"])
            for row in self._matching(node_ids, filters)
        ]

    def delete_nodes(
        self, node_ids: list[str] | None = None, filters: MetadataFilters | None = None, **kwargs: Any
    ) -> None:
        self._deleted_chunks.append(list(node_ids or []))
        doomed = {row["node_id"] for row in self._matching(node_ids, filters)}
        self._rows = [row for row in self._rows if row["node_id"] not in doomed]

    def delete(self, ref_doc_id: str, **kwargs: Any) -> None:
        self._delete_calls.append(ref_doc_id)
        self._rows = [row for row in self._rows if row["metadata"]["ref_doc_id"] != ref_doc_id]

    def query(self, query: VectorStoreQuery, **kwargs: Any) -> VectorStoreQueryResult:
        self._queries.append(query)
        rows = {row["node_id"]: row for row in self._rows}
        # The same filter function LlamaIndex's own file store uses.
        matches = build_metadata_filter_fn(lambda node_id: rows[node_id]["metadata"], query.filters)
        candidates = [row for row in self._rows if matches(row["node_id"])]
        query_words = set(re.findall(r"\w+", (query.query_str or "").lower()))

        def vector_similarity(row: dict[str, Any]) -> float:
            a, b = query.query_embedding or [], row["embedding"]
            norms = math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b))
            return sum(x * y for x, y in zip(a, b)) / norms if norms else 0.0

        def keyword_rank(row: dict[str, Any]) -> float:
            # How many times the chunk uses one of the query's words, like a full-text rank.
            return float(sum(word in query_words for word in re.findall(r"\w+", row["text"].lower())))

        if query.mode in (VectorStoreQueryMode.TEXT_SEARCH, VectorStoreQueryMode.SPARSE):
            if not self.keyword_search:
                # What LlamaIndex's own file store raises for a mode it doesn't have.
                raise ValueError(f"Invalid query mode: {query.mode}")
            score, top_k = keyword_rank, query.sparse_top_k or query.similarity_top_k
            candidates = [row for row in candidates if keyword_rank(row) > 0]
        else:
            score, top_k = vector_similarity, query.similarity_top_k
        best = sorted(candidates, key=score, reverse=True)[:top_k]
        return VectorStoreQueryResult(
            nodes=[metadata_dict_to_node(row["metadata"], text=row["text"]) for row in best],
            similarities=[score(row) for row in best],
            ids=[row["node_id"] for row in best],
        )
