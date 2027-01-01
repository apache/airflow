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
from __future__ import annotations

import dataclasses
from unittest.mock import MagicMock, create_autospec, patch, sentinel

import pytest
from llama_index.core import MockEmbedding, StorageContext, VectorStoreIndex, load_index_from_storage
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.indices.vector_store import VectorIndexRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import (
    FilterOperator,
    VectorStoreQueryMode,
    VectorStoreQueryResult,
)

from airflow.providers.common.ai.operators.llamaindex_embedding import LlamaIndexEmbeddingOperator
from airflow.providers.common.ai.operators.llamaindex_retrieval import (
    LlamaIndexRetrievalOperator,
    _check_keyword_search,
    _filter_mismatch,
    _fuse_by_rank,
)
from airflow.providers.common.compat.sdk import AirflowFailException, ObjectStoragePath

from unit.common.ai.utils.memory_vector_store import MemoryVectorStore


@pytest.fixture
def _li(monkeypatch):
    """Patch the two LlamaIndex symbols the retrieval operator uses inside execute()."""
    index = MagicMock(spec=VectorStoreIndex)
    index.as_retriever.return_value = MagicMock(spec=BaseRetriever)
    storage_context_cls = create_autospec(StorageContext)
    load_index = create_autospec(load_index_from_storage, return_value=index)
    monkeypatch.setattr("llama_index.core.StorageContext", storage_context_cls)
    monkeypatch.setattr("llama_index.core.load_index_from_storage", load_index)
    return {
        "StorageContext": storage_context_cls,
        "load_index_from_storage": load_index,
    }


def _scored_node(text: str, score: float, metadata: dict | None = None, node_id: str = "n"):
    return NodeWithScore(node=TextNode(id_=node_id, text=text, metadata=metadata or {}), score=score)


def _byo_embedding():
    """Return a duck-typed ``BaseEmbedding`` stand-in."""
    return MagicMock(name="MyBaseEmbedding", spec=["get_text_embedding", "_get_query_embedding"])


class TestRetrievalOperatorOutput:
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_chunk_shape(self, mock_get_embed, _li, tmp_path):
        # Make the persist_dir existence check pass.
        (tmp_path / "idx").mkdir()

        index = _li["load_index_from_storage"].return_value
        retriever = index.as_retriever.return_value
        retriever.retrieve.return_value = [
            _scored_node("chunk a", 0.91, {"src": "x"}, "node-a"),
            _scored_node("chunk b", 0.85, {"src": "y"}, "node-b"),
        ]

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="what is airflow",
            index_persist_dir=str(tmp_path / "idx"),
            embed_model="text-embedding-3-small",
        )
        result = op.execute(context={})

        assert result == {
            "query": "what is airflow",
            "chunks": [
                {"text": "chunk a", "score": 0.91, "metadata": {"src": "x"}, "node_id": "node-a"},
                {"text": "chunk b", "score": 0.85, "metadata": {"src": "y"}, "node_id": "node-b"},
            ],
        }
        # The retrieval-time embedding model is passed directly (no Settings mutation).
        _li["load_index_from_storage"].assert_called_once()
        kwargs = _li["load_index_from_storage"].call_args.kwargs
        assert "embed_model" in kwargs
        index.as_retriever.assert_called_once_with(similarity_top_k=5)

    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_top_k_forwarded(self, mock_get_embed, _li, tmp_path):
        (tmp_path / "idx").mkdir()
        index = _li["load_index_from_storage"].return_value
        index.as_retriever.return_value.retrieve.return_value = []

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir=str(tmp_path / "idx"),
            embed_model="text-embedding-3-small",
            top_k=12,
        )
        op.execute(context={})

        index.as_retriever.assert_called_once_with(similarity_top_k=12)

    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook", autospec=True)
    def test_string_embed_model_forwards_embed_conn_id(self, mock_hook_cls, _li, tmp_path):
        # ``embed_conn_id`` overrides ``llm_conn_id`` for the embedding API.
        (tmp_path / "idx").mkdir()
        index = _li["load_index_from_storage"].return_value
        index.as_retriever.return_value.retrieve.return_value = []

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir=str(tmp_path / "idx"),
            embed_model="text-embedding-3-small",
            llm_conn_id="my_llm_conn",
            embed_conn_id="my_embed_conn",
            embedding_kwargs={"dimensions": 128},
        )
        op.execute(context={})

        mock_hook_cls.assert_called_once_with(
            llm_conn_id="my_llm_conn",
            embed_conn_id="my_embed_conn",
            embed_model="text-embedding-3-small",
            embedding_kwargs={"dimensions": 128},
        )

    @pytest.mark.parametrize(
        ("embedding_kwargs", "expect_warning"),
        [
            (None, False),
            ({"dimensions": 128}, True),
        ],
    )
    def test_byo_embed_model_bypasses_hook(self, _li, tmp_path, caplog, embedding_kwargs, expect_warning):
        (tmp_path / "idx").mkdir()
        byo = _byo_embedding()
        index = _li["load_index_from_storage"].return_value
        index.as_retriever.return_value.retrieve.return_value = []

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir=str(tmp_path / "idx"),
            embed_model=byo,
            embedding_kwargs=embedding_kwargs,
        )
        op.execute(context={})

        kwargs = _li["load_index_from_storage"].call_args.kwargs
        assert kwargs["embed_model"] is byo
        warning = "embedding_kwargs is ignored when embed_model is a pre-built embedding model"
        assert any(warning in record.message for record in caplog.records) is expect_warning

    def test_invalid_embed_model_raises_typeerror(self, _li, tmp_path):
        # An object that's neither None/str nor duck-types as BaseEmbedding
        # raises TypeError with a clear pointer.
        (tmp_path / "idx").mkdir()

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir=str(tmp_path / "idx"),
            embed_model=12345,
        )
        with pytest.raises(TypeError, match="embed_model must be"):
            op.execute(context={})


class TestRetrievalOperatorMissingIndex:
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_local_missing_dir_raises_with_hint(self, mock_get_embed, _li, tmp_path):
        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir=str(tmp_path / "no_such_dir"),
            embed_model="text-embedding-3-small",
        )
        with pytest.raises(FileNotFoundError, match="LlamaIndexEmbeddingOperator"):
            op.execute(context={})

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_cloud_missing_uri_raises_with_hint(self, mock_get_embed, mock_osp_cls, _li):
        missing = MagicMock(spec=ObjectStoragePath)
        missing.is_dir.return_value = False
        mock_osp_cls.return_value = missing

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir="s3://bucket/missing/",
            embed_model="text-embedding-3-small",
        )
        with pytest.raises(FileNotFoundError, match="LlamaIndexEmbeddingOperator"):
            op.execute(context={})


class TestRetrievalOperatorCloudURI:
    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_cloud_uri_opens_storage_with_fs(self, mock_get_embed, mock_osp_cls, _li):
        # ``ObjectStoragePath.__str__`` returns ``<scheme>://<conn_id>@<bucket>/...``
        # when ``conn_id`` is set, which fsspec misinterprets. The operator must
        # pass the **raw** user URI to ``persist_dir=`` and supply
        # ``fs=target.fs`` for credentials. Asserting against the raw URI here
        # catches a regression where ``str(target)`` is used instead.
        target = MagicMock(spec=ObjectStoragePath)
        target.is_dir.return_value = True
        target.fs = sentinel.s3fs
        mock_osp_cls.return_value = target

        index = _li["load_index_from_storage"].return_value
        index.as_retriever.return_value.retrieve.return_value = []

        op = LlamaIndexRetrievalOperator(
            task_id="test",
            query="q",
            index_persist_dir="s3://bucket/idx/",
            persist_conn_id="aws_default",
            embed_model="text-embedding-3-small",
        )
        op.execute(context={})

        mock_osp_cls.assert_called_once_with("s3://bucket/idx/", conn_id="aws_default")
        _li["StorageContext"].from_defaults.assert_called_once_with(
            persist_dir="s3://bucket/idx/",
            fs=target.fs,
        )


class _WordCountEmbedding(MockEmbedding):
    """Embed a text as how often it uses each of a few words, so a question finds its chunk."""

    def _vector(self, text: str) -> list[float]:
        words = text.lower().split()
        return [sum(word.startswith(key) for word in words) + 0.01 for key in ("revenue", "risk", "cloud")]

    def _get_text_embedding(self, text: str) -> list[float]:
        return self._vector(text)

    def _get_query_embedding(self, query: str) -> list[float]:
        return self._vector(query)

    async def _aget_query_embedding(self, query: str) -> list[float]:
        return self._vector(query)


class TestRetrievalOperatorVectorStore:
    def test_finds_what_the_embedding_operator_added_to_the_store(self):
        store = MemoryVectorStore()
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=[
                {
                    "text": "Revenue grew in every segment.",
                    "metadata": {"document_id": "aapl", "page_number": 4},
                },
                {
                    "text": "Risk factors include supply.",
                    "metadata": {"document_id": "aapl", "page_number": 9},
                },
                {"text": "Cloud revenue doubled.", "metadata": {"document_id": "msft", "page_number": 2}},
            ],
            embed_model=_WordCountEmbedding(embed_dim=3),
            vector_store=lambda: store,
        ).execute(context={})

        result = LlamaIndexRetrievalOperator(
            task_id="retrieve",
            query="What are the risk factors?",
            vector_store=lambda: store,
            embed_model=_WordCountEmbedding(embed_dim=3),
            top_k=1,
        ).execute(context={})

        [chunk] = result["chunks"]
        assert chunk["text"] == "Risk factors include supply."
        assert chunk["metadata"] == {"document_id": "aapl", "page_number": 9}

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="neither"),
            pytest.param({"index_persist_dir": "/tmp/index", "vector_store": MemoryVectorStore}, id="both"),
        ],
    )
    def test_an_index_persist_dir_or_a_vector_store_is_required(self, kwargs):
        with pytest.raises(ValueError, match="Pass either index_persist_dir or vector_store"):
            LlamaIndexRetrievalOperator(task_id="test", query="q", **kwargs)

    def test_a_store_instead_of_a_function_is_refused(self):
        with pytest.raises(TypeError, match="must be a function"):
            LlamaIndexRetrievalOperator(task_id="test", query="q", vector_store=MemoryVectorStore())

    def test_a_function_that_returns_no_store_fails_without_retrying(self):
        op = LlamaIndexRetrievalOperator(
            task_id="test", query="q", vector_store=lambda: None, embed_model=_WordCountEmbedding(embed_dim=3)
        )

        with pytest.raises(AirflowFailException, match="must return a LlamaIndex vector store"):
            op.execute(context={})


_FILINGS = [
    {
        "text": "Revenue grew in every segment.",
        "metadata": {"document_id": "aapl-2024", "ticker": "AAPL", "fiscal_year": 2024},
    },
    {
        "text": "Revenue fell in services.",
        "metadata": {"document_id": "aapl-2025", "ticker": "AAPL", "fiscal_year": 2025},
    },
    {
        "text": "Revenue doubled in cloud.",
        "metadata": {"document_id": "msft-2025", "ticker": "MSFT", "fiscal_year": 2025},
    },
    {
        "text": "Revenue rose in rides.",
        "metadata": {"document_id": "uber-2023", "ticker": "UBER", "fiscal_year": 2023},
    },
]


class _FilterIgnoringStore(MemoryVectorStore):
    """A store that ignores metadata filters and searches every chunk."""

    def query(self, query, **kwargs):
        return super().query(dataclasses.replace(query, filters=None), **kwargs)


def _retrieve(filters, **kwargs):
    """Search the filings for revenue, keeping every match, and return the matching document IDs."""
    result = LlamaIndexRetrievalOperator(
        task_id="retrieve",
        query="How did revenue change?",
        embed_model=_WordCountEmbedding(embed_dim=3),
        top_k=10,
        filters=filters,
        **kwargs,
    ).execute(context={})
    return sorted(chunk["metadata"]["document_id"] for chunk in result["chunks"])


class TestRetrievalOperatorFilters:
    @pytest.fixture
    def store(self):
        store = MemoryVectorStore()
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=_FILINGS,
            embed_model=_WordCountEmbedding(embed_dim=3),
            vector_store=lambda: store,
        ).execute(context={})
        return store

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            pytest.param({"ticker": "AAPL"}, ["aapl-2024", "aapl-2025"], id="one-value"),
            pytest.param({"fiscal_year": [2024, 2025]}, ["aapl-2024", "aapl-2025", "msft-2025"], id="list"),
            pytest.param({"ticker": "AAPL", "fiscal_year": 2025}, ["aapl-2025"], id="every-key"),
            pytest.param({"ticker": ("MSFT", "UBER")}, ["msft-2025", "uber-2023"], id="tuple"),
            pytest.param({"document_id": "uber-2023"}, ["uber-2023"], id="document-id"),
            pytest.param({}, ["aapl-2024", "aapl-2025", "msft-2025", "uber-2023"], id="empty"),
        ],
    )
    def test_filters_limit_the_search_in_a_vector_store(self, store, filters, expected):
        assert _retrieve(filters, vector_store=lambda: store) == expected

    def test_a_string_is_compared_as_text_and_a_number_as_a_number(self):
        # PGVectorStore compares an EQ value as a number whenever it reads as one, so a ticker
        # such as "7203" (Toyota in Tokyo) would fail on a table that also holds "AAPL". It
        # compares an IN list as text.
        op = LlamaIndexRetrievalOperator(
            task_id="retrieve",
            query="How did revenue change?",
            vector_store=MemoryVectorStore,
            filters={"ticker": "7203", "fiscal_year": 2025},
        )

        conditions = {f.key: (f.operator, f.value) for f in op._build_metadata_filters().filters}

        assert conditions == {
            "ticker": (FilterOperator.IN, ["7203"]),
            "fiscal_year": (FilterOperator.EQ, 2025),
        }

    def test_filters_work_on_a_persisted_index(self, tmp_path):
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=_FILINGS,
            embed_model=_WordCountEmbedding(embed_dim=3),
            persist_dir=str(tmp_path / "idx"),
        ).execute(context={})

        index_persist_dir = str(tmp_path / "idx")
        assert _retrieve({"ticker": "AAPL", "fiscal_year": [2025]}, index_persist_dir=index_persist_dir) == [
            "aapl-2025"
        ]
        assert _retrieve({"document_id": "msft-2025"}, index_persist_dir=index_persist_dir) == ["msft-2025"]

    def test_a_persisted_index_takes_any_field_name_and_string(self, tmp_path):
        # LlamaIndex's file store compares filters in Python and writes no query text.
        mcdonalds = {
            "text": "Revenue rose in restaurants.",
            "metadata": {"document_id": "mcd-2025", "company": "McDonald's", "fiscal-year": 2025},
        }
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=[*_FILINGS, mcdonalds],
            embed_model=_WordCountEmbedding(embed_dim=3),
            persist_dir=str(tmp_path / "idx"),
        ).execute(context={})

        index_persist_dir = str(tmp_path / "idx")
        assert _retrieve({"company": "McDonald's"}, index_persist_dir=index_persist_dir) == ["mcd-2025"]
        assert _retrieve({"fiscal-year": 2025}, index_persist_dir=index_persist_dir) == ["mcd-2025"]

    def test_a_store_that_ignores_filters_fails_without_retrying(self):
        # Its chunks would include another company's filings.
        store = _FilterIgnoringStore()
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=_FILINGS,
            embed_model=_WordCountEmbedding(embed_dim=3),
            vector_store=lambda: store,
        ).execute(context={})

        with pytest.raises(
            AirflowFailException,
            match=r"_FilterIgnoringStore returned a chunk with ticker='(MSFT|UBER)', "
            r"which the filters \{'ticker': 'AAPL'\} exclude",
        ):
            _retrieve({"ticker": "AAPL"}, vector_store=lambda: store)

    @pytest.mark.parametrize(
        ("metadata", "filters", "mismatch"),
        [
            # PGVectorStore compares a single number as a number, even with a string stored.
            pytest.param({"fiscal_year": "2025"}, {"fiscal_year": 2025}, None, id="number-held-as-text"),
            # It compares a string, or a list, as text.
            pytest.param({"ticker": 7203}, {"ticker": "7203"}, None, id="text-held-as-number"),
            pytest.param({"fiscal_year": 2024}, {"fiscal_year": [2024, 2025]}, None, id="in-list"),
            pytest.param({"ticker": "MSFT"}, {"ticker": ["AAPL"]}, "ticker='MSFT'", id="other-value"),
            pytest.param({"ticker": "AAPL"}, {"fiscal_year": 2025}, "no fiscal_year", id="missing-field"),
        ],
    )
    def test_a_chunk_is_checked_against_the_filters_as_a_store_compares(self, metadata, filters, mismatch):
        assert _filter_mismatch(metadata, filters) == mismatch

    def test_no_match_returns_no_chunks_and_logs_a_warning(self, store, caplog):
        assert _retrieve({"ticker": "NVDA"}, vector_store=lambda: store) == []
        assert caplog.messages == [
            "Retrieved 0 chunks for query: How did revenue change?",
            "No chunk matches the filters {'ticker': 'NVDA'}. Check the field names, and that each value has "
            "the type the metadata holds.",
        ]

    def test_filters_are_templated(self):
        op = LlamaIndexRetrievalOperator(
            task_id="retrieve",
            query="q",
            vector_store=MemoryVectorStore,
            filters={"ticker": "{{ params.ticker }}"},
        )
        op.render_template_fields(context={"params": {"ticker": "AAPL"}})

        assert op.filters == {"ticker": "AAPL"}

    @pytest.mark.parametrize(
        ("filters", "message"),
        [
            pytest.param("ticker=AAPL", "filters must be a dict", id="not-a-dict"),
            pytest.param({"ticker' OR '1'='1": "AAPL"}, "must be a field name", id="quote-in-key"),
            pytest.param({"fiscal year": 2025}, "must be a field name", id="space-in-key"),
            pytest.param({"ticker": "AAPL' OR '1'='1"}, "a single quote or a backslash", id="quote-in-value"),
            pytest.param({"ticker": "AAPL\\"}, "a single quote or a backslash", id="backslash-in-value"),
            pytest.param({"ticker": ["AAPL", "MSFT'"]}, "a single quote or a backslash", id="quote-in-list"),
            pytest.param({"ticker": "AAPL :x"}, "a colon that starts a word", id="colon-in-value"),
            pytest.param({"ticker": []}, "an empty list", id="empty-list"),
            pytest.param({"fiscal_year": float("nan")}, "takes a finite number", id="nan"),
            pytest.param({"fiscal_year": [float("inf")]}, "takes a finite number", id="inf-in-list"),
            pytest.param({"ticker": None}, "takes strings and numbers, got NoneType", id="none"),
            pytest.param({"audited": True}, "takes strings and numbers, got bool", id="bool"),
            pytest.param({"ticker": {"eq": "AAPL"}}, "takes strings and numbers, got dict", id="dict"),
            pytest.param({"fiscal_year": [2025, "2024"]}, "mixes types", id="mixed-list"),
        ],
    )
    def test_a_filter_a_store_could_misread_fails_before_the_store_is_opened(self, filters, message):
        opened = []

        def vector_store():
            opened.append(True)
            return MemoryVectorStore()

        op = LlamaIndexRetrievalOperator(
            task_id="retrieve",
            query="q",
            embed_model=_WordCountEmbedding(embed_dim=3),
            vector_store=vector_store,
            filters=filters,
        )

        with pytest.raises(AirflowFailException, match=message):
            op.execute(context={})
        assert opened == []


# Vector search, which only knows the words "revenue", "risk" and "cloud", ranks the iPhone chunk
# low for a question about iPhone net sales; keyword search ranks it first.
_SALES = [
    {"text": "Revenue grew in every segment.", "metadata": {"document_id": "aapl-1", "ticker": "AAPL"}},
    {
        "text": "iPhone net sales were 201 billion dollars.",
        "metadata": {"document_id": "aapl-2", "ticker": "AAPL"},
    },
    {"text": "Risk factors include supply.", "metadata": {"document_id": "aapl-3", "ticker": "AAPL"}},
    {"text": "Cloud revenue doubled.", "metadata": {"document_id": "msft-1", "ticker": "MSFT"}},
]
_SALES_QUESTION = "How much revenue came from iPhone net sales?"


class _KeywordStore(MemoryVectorStore):
    """Like a PGVectorStore created with hybrid_search, once the fixture below allows it."""

    hybrid_search: bool = True


class _VectorOnlyStore(MemoryVectorStore):
    """Like Chroma's and Qdrant's stores: any search mode runs the vector search."""

    def query(self, query, **kwargs):
        return super().query(dataclasses.replace(query, mode=VectorStoreQueryMode.DEFAULT), **kwargs)


class _DatabaseError(Exception):
    """Like SQLAlchemy's DBAPIError, which keeps the driver's own error in ``orig``."""

    def __init__(self, message, **codes):
        super().__init__(message)
        self.orig = Exception(message)
        for name, code in codes.items():
            setattr(self.orig, name, code)


@pytest.fixture
def _allow_keyword_store(monkeypatch):
    monkeypatch.setattr(
        "airflow.providers.common.ai.operators.llamaindex_retrieval._KEYWORD_SEARCH_STORES",
        frozenset({f"{_KeywordStore.__module__}.{_KeywordStore.__name__}"}),
    )


def _sales_store(store=None):
    store = store if store is not None else _KeywordStore()
    LlamaIndexEmbeddingOperator(
        task_id="embed",
        documents=_SALES,
        embed_model=_WordCountEmbedding(embed_dim=3),
        vector_store=lambda: store,
    ).execute(context={})
    store.queries.clear()
    return store


def _search(store, **kwargs):
    kwargs.setdefault("top_k", 2)
    return LlamaIndexRetrievalOperator(
        task_id="retrieve",
        query=_SALES_QUESTION,
        embed_model=_WordCountEmbedding(embed_dim=3),
        vector_store=lambda: store,
        **kwargs,
    ).execute(context={})["chunks"]


@pytest.mark.usefixtures("_allow_keyword_store")
class TestRetrievalOperatorHybridSearch:
    def test_finds_a_chunk_with_the_exact_words_that_vector_search_ranks_low(self, caplog):
        store = _sales_store()

        vector_only = _search(store)
        hybrid = _search(store, hybrid_search=True)

        assert [c["metadata"]["document_id"] for c in vector_only] == ["aapl-1", "msft-1"]
        assert [c["metadata"]["document_id"] for c in hybrid] == ["aapl-1", "aapl-2"]
        # Fusion scores: first in vector search and second in keyword search, then first in
        # keyword search only.
        assert [c["score"] for c in hybrid] == pytest.approx([1 / 61 + 1 / 62, 1 / 61])
        assert "Vector search found 2 chunks and keyword search 2; 1 found by both, 1 only by keyword" in (
            caplog.text
        )

    def test_embeds_the_query_once_and_sends_each_search_its_own_size(self):
        store = _sales_store()

        with patch.object(
            _WordCountEmbedding,
            "_get_query_embedding",
            autospec=True,
            side_effect=lambda embedding, query: embedding._vector(query),
        ) as embed_query:
            _search(store, top_k=3, hybrid_search=True, sparse_top_k=1)

        embed_query.assert_called_once()
        vector_query, keyword_query = store.queries
        assert (vector_query.mode, vector_query.similarity_top_k) == (VectorStoreQueryMode.DEFAULT, 3)
        assert (keyword_query.mode, keyword_query.sparse_top_k) == (VectorStoreQueryMode.TEXT_SEARCH, 1)
        assert keyword_query.query_str == _SALES_QUESTION
        # The keyword search's own limit, for a store that reads only similarity_top_k.
        assert keyword_query.similarity_top_k == 1

    def test_both_searches_share_one_query_so_it_is_embedded_once(self):
        # Newer LlamaIndex releases don't embed a query for a keyword search, and older ones do
        # unless the query already carries its embedding.
        store = _sales_store()
        retrieve = VectorIndexRetriever.retrieve
        queries = []

        def record(retriever, query):
            queries.append(query)
            # Bound as a method call binds it: LlamaIndex wraps retrieve, and the wrapper needs its instance.
            return retrieve.__get__(retriever)(query)

        with patch.object(VectorIndexRetriever, "retrieve", record):
            _search(store, hybrid_search=True)

        vector_query, keyword_query = queries
        assert isinstance(vector_query, QueryBundle)
        assert keyword_query is vector_query

    def test_filters_apply_to_both_searches(self):
        store = _sales_store()

        chunks = _search(store, top_k=5, hybrid_search=True, filters={"ticker": "MSFT"})

        assert [c["metadata"]["document_id"] for c in chunks] == ["msft-1"]
        assert all(query.filters is not None for query in store.queries)

    @pytest.mark.parametrize(
        ("store", "message"),
        [
            # Without the check the task would succeed, with a keyword list that copies the vector list.
            pytest.param(
                _VectorOnlyStore(),
                "returned a _VectorOnlyStore, which isn't known to search by keyword",
                id="unknown-store",
            ),
            pytest.param(
                _KeywordStore(hybrid_search=False),
                "_KeywordStore was created with hybrid_search=False",
                id="created-without-it",
            ),
        ],
    )
    def test_a_store_that_cannot_search_by_keyword_fails_before_searching(self, store, message):
        store = _sales_store(store)

        with pytest.raises(AirflowFailException, match=message):
            _search(store, hybrid_search=True)
        assert store.queries == []

    @pytest.mark.parametrize("attribute", ["pgcode", "sqlstate"])
    def test_a_table_without_the_full_text_column_fails_without_retrying(self, attribute):
        store = _sales_store()
        error = _DatabaseError("column data_filings.text_search_tsv does not exist", **{attribute: "42703"})

        with (
            patch.object(
                _KeywordStore,
                "query",
                autospec=True,
                side_effect=[VectorStoreQueryResult(nodes=[], similarities=[], ids=[]), error],
            ),
            pytest.raises(AirflowFailException, match="table was created without it"),
        ):
            _search(store, hybrid_search=True)

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(_DatabaseError("the connection was closed", pgcode="08006"), id="lost-connection"),
            pytest.param(
                _DatabaseError("column data_filings.other does not exist", pgcode="42703"), id="other-column"
            ),
            pytest.param(ValueError("bad"), id="not-from-the-database"),
        ],
    )
    def test_any_other_error_from_the_keyword_search_can_be_retried(self, error):
        store = _sales_store()

        with (
            patch.object(
                _KeywordStore,
                "query",
                autospec=True,
                side_effect=[VectorStoreQueryResult(nodes=[], similarities=[], ids=[]), error],
            ),
            pytest.raises(type(error)) as raised,
        ):
            _search(store, hybrid_search=True)
        assert raised.value is error

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param(
                {"index_persist_dir": "/tmp/index", "hybrid_search": True},
                "a persisted index can't",
                id="persisted-index",
            ),
            pytest.param(
                {"vector_store": MemoryVectorStore, "sparse_top_k": 10},
                "only with hybrid_search",
                id="sparse-top-k-alone",
            ),
            pytest.param(
                {"vector_store": MemoryVectorStore, "hybrid_search": True, "sparse_top_k": 0},
                "sparse_top_k must be at least 1, got 0",
                id="sparse-top-k-zero",
            ),
        ],
    )
    def test_settings_hybrid_search_cannot_use_are_refused(self, kwargs, message):
        with pytest.raises(ValueError, match=message):
            LlamaIndexRetrievalOperator(task_id="retrieve", query="q", **kwargs)


def test_llamaindexs_own_pgvector_store_is_known_to_search_by_keyword():
    postgres = pytest.importorskip("llama_index.vector_stores.postgres")

    class CompanyStore(postgres.PGVectorStore):
        """A team's own subclass counts too."""

    for cls in (postgres.PGVectorStore, CompanyStore):
        options = {"host": "h", "port": "5432", "database": "d", "user": "u", "password": "p"}
        _check_keyword_search(
            cls.from_params(**options, embed_dim=3, hybrid_search=True, text_search_config="english")
        )
        with pytest.raises(AirflowFailException, match="was created with hybrid_search=False"):
            _check_keyword_search(cls.from_params(**options, embed_dim=3))


def _ranked(*node_ids):
    return [NodeWithScore(node=TextNode(id_=node_id, text=node_id), score=0.0) for node_id in node_ids]


class TestFuseByRank:
    def test_a_chunk_both_lists_rank_well_comes_first(self):
        fused = _fuse_by_rank([_ranked("a", "b", "c"), _ranked("c", "d")], top_k=10)

        assert [result.node.node_id for result in fused] == ["c", "a", "b", "d"]
        assert [result.score for result in fused] == pytest.approx([1 / 63 + 1 / 61, 1 / 61, 1 / 62, 1 / 62])

    def test_keeps_top_k(self):
        fused = _fuse_by_rank([_ranked("a", "b", "c"), _ranked("c", "d")], top_k=2)

        assert [result.node.node_id for result in fused] == ["c", "a"]

    def test_empty_lists_give_nothing(self):
        assert _fuse_by_rank([[], []], top_k=5) == []
