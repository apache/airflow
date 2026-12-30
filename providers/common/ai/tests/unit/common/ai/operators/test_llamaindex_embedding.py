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

from unittest.mock import MagicMock, call, create_autospec, patch, sentinel

import pytest
from llama_index.core import MockEmbedding, VectorStoreIndex
from llama_index.core.node_parser import SentenceSplitter
from llama_index.core.schema import MetadataMode, TextNode
from llama_index.core.vector_stores.simple import SimpleVectorStore
from llama_index.core.vector_stores.types import BasePydanticVectorStore, FilterOperator

from airflow.providers.common.ai.durable.storage import DurableStorage
from airflow.providers.common.ai.operators.llamaindex_embedding import LlamaIndexEmbeddingOperator
from airflow.providers.common.compat.sdk import AirflowFailException, ObjectStoragePath

from tests_common.test_utils.config import conf_vars
from unit.common.ai.durable.memory_storage import MemoryStorage
from unit.common.ai.utils.memory_vector_store import MemoryVectorStore


@pytest.fixture
def _li(monkeypatch):
    """Patch the two LlamaIndex constructors the operator uses inside execute()."""
    index_cls = create_autospec(VectorStoreIndex)
    splitter_cls = create_autospec(SentenceSplitter)
    monkeypatch.setattr("llama_index.core.VectorStoreIndex", index_cls)
    monkeypatch.setattr("llama_index.core.node_parser.SentenceSplitter", splitter_cls)
    return {"VectorStoreIndex": index_cls, "SentenceSplitter": splitter_cls}


def _node(text: str = "chunk text", metadata: dict | None = None):
    node = MagicMock(spec=TextNode, relationships={})
    node.text = text
    node.metadata = metadata or {}
    node.embedding = None
    node.get_content.return_value = text
    return node


def _byo_embedding(vectors: list[list[float]] | None = None):
    """Return a duck-typed ``BaseEmbedding`` stand-in (has the methods the operator checks and calls)."""
    embedding = MagicMock(
        name="MyBaseEmbedding",
        spec=["get_text_embedding_batch", "_get_query_embedding"],
    )
    embedding.get_text_embedding_batch.return_value = [[0.0]] if vectors is None else vectors
    return embedding


class TestEmbeddingOperatorInit:
    def test_template_fields(self):
        # ``documents`` must be templated so ``loader.output`` (XComArg) is
        # resolved before execute. The earlier rationale that "list[dict]
        # doesn't survive Jinja stringification" was wrong -- Templater
        # unwraps resolvables before Jinja runs.
        assert set(LlamaIndexEmbeddingOperator.template_fields) == {
            "documents",
            "embed_model",
            "llm_conn_id",
            "embed_conn_id",
            "embedding_kwargs",
            "persist_dir",
            "persist_conn_id",
        }


class TestEmbeddingOperatorExecute:
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_string_embed_model_goes_through_hook(self, mock_get_embed, _li):
        # `embed_model` as a string -> hook builds OpenAIEmbedding.
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [
            _node(text="chunk a"),
        ]
        mock_get_embed.return_value = _byo_embedding(vectors=[[0.1, 0.2]])

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc", "metadata": {"src": "x"}}],
            embed_model="text-embedding-3-small",
            llm_conn_id="my_conn",
        )
        result = op.execute(context={})

        mock_get_embed.assert_called_once()
        assert result["document_count"] == 1
        assert result["chunk_count"] == 1
        assert result["chunks"][0]["text"] == "chunk a"
        assert result["chunks"][0]["vector"] == [0.1, 0.2]

    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook", autospec=True)
    def test_string_embed_model_forwards_embed_conn_id(self, mock_hook_cls, _li):
        # ``embed_conn_id`` overrides ``llm_conn_id`` for the embedding API.
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [_node()]
        mock_hook_cls.return_value.get_embedding_model.return_value = _byo_embedding()

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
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
    def test_byo_embed_model_bypasses_hook(self, _li, caplog, embedding_kwargs, expect_warning):
        # `embed_model` is a non-string instance -> hook is bypassed and the
        # user's instance does the embedding.
        byo = _byo_embedding(vectors=[[0.5]])
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [_node()]

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=byo,
            embedding_kwargs=embedding_kwargs,
        )
        result = op.execute(context={})

        byo.get_text_embedding_batch.assert_called_once()
        assert result["chunks"][0]["vector"] == [0.5]
        warning = "embedding_kwargs is ignored when embed_model is a pre-built embedding model"
        assert any(warning in record.message for record in caplog.records) is expect_warning

    def test_invalid_embed_model_raises_typeerror(self, _li):
        # An object that's neither None/str nor duck-types as BaseEmbedding
        # (e.g. an unresolved XComArg or random user input) raises TypeError
        # with a clear pointer rather than a cryptic downstream error.
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [_node()]

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=12345,
        )
        with pytest.raises(TypeError, match="embed_model must be"):
            op.execute(context={})

    def test_chunks_carry_text_metadata_vector(self, _li):
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [
            _node(text="x", metadata={"k": "v"}),
            _node(text="y", metadata={"k": "v2"}),
        ]

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=_byo_embedding(vectors=[[1.0, 2.0], [3.0, 4.0]]),
        )
        result = op.execute(context={})

        assert result["chunks"] == [
            {"text": "x", "metadata": {"k": "v"}, "vector": [1.0, 2.0]},
            {"text": "y", "metadata": {"k": "v2"}, "vector": [3.0, 4.0]},
        ]

    def test_nodes_embedded_with_embed_metadata_mode(self, _li):
        # llama-index's own ``embed_nodes()`` embeds
        # ``node.get_content(metadata_mode=MetadataMode.EMBED)`` (includes
        # metadata, respects ``excluded_embed_metadata_keys``). The pre-embed
        # step must match, or the vectors silently change semantics.
        node = _node(text="chunk a")
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [node]
        byo = _byo_embedding()

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=byo,
        )
        op.execute(context={})

        node.get_content.assert_called_once_with(metadata_mode=MetadataMode.EMBED)
        byo.get_text_embedding_batch.assert_called_once()
        assert byo.get_text_embedding_batch.call_args.args[0] == ["chunk a"]

    def test_index_only_built_when_persisting(self, _li):
        # Without ``persist_dir`` the index would be built and immediately
        # discarded; the vectors come from the pre-embed step.
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [_node()]

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=_byo_embedding(),
        )
        op.execute(context={})

        _li["VectorStoreIndex"].assert_not_called()

    def test_vectors_populated_with_real_llama_index(self):
        # Regression test for #68416: ``VectorStoreIndex`` attaches embeddings
        # to node *copies* (``model_copy()`` in ``_get_node_with_embedding``),
        # so reading ``node.embedding`` after index construction returns
        # ``None``. Run the real llama-index code path with its offline
        # ``MockEmbedding`` -- no mocks on the operator's internals.
        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "hello world", "metadata": {"src": "a"}}],
            embed_model=MockEmbedding(embed_dim=8),
        )
        result = op.execute(context={})

        assert result["chunk_count"] >= 1
        assert all(chunk["vector"] is not None for chunk in result["chunks"])
        assert all(len(chunk["vector"]) == 8 for chunk in result["chunks"])


_LOADER_METADATA = {
    "file_name": "report.pdf",
    "page_number": 3,
    "has_text": True,
    "content_sha256": "0f" * 32,
    "file_size": 48213,
}


def _embed_and_record(**kwargs):
    """Run the operator with an offline embedding; return its result and the text embedded per chunk."""
    embedded: list[str] = []

    class RecordingEmbedding(MockEmbedding):
        def _get_text_embedding(self, text: str) -> list[float]:
            embedded.append(text)
            return super()._get_text_embedding(text)

    op = LlamaIndexEmbeddingOperator(task_id="test", embed_model=RecordingEmbedding(embed_dim=8), **kwargs)
    return op.execute(context={}), embedded


class TestEmbeddingOperatorMetadata:
    def test_bookkeeping_metadata_is_left_out_of_the_embedded_text_and_kept_in_the_output(self):
        result, embedded = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": _LOADER_METADATA}]
        )

        assert embedded == ["file_name: report.pdf\npage_number: 3\n\nRevenue grew."]
        assert result["chunks"][0]["metadata"] == _LOADER_METADATA

    def test_more_keys_can_be_left_out(self):
        result, embedded = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": _LOADER_METADATA}],
            excluded_metadata_keys=["content_sha256", "file_size", "has_text", "file_name"],
        )

        assert embedded == ["page_number: 3\n\nRevenue grew."]
        assert result["chunks"][0]["metadata"] == _LOADER_METADATA

    def test_a_list_replaces_the_default(self):
        _, embedded = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": _LOADER_METADATA}],
            excluded_metadata_keys=["file_name"],
        )

        [text] = embedded
        assert "file_name" not in text
        assert "file_size: 48213" in text
        assert "has_text: True" in text

    def test_an_empty_list_embeds_every_key(self):
        _, embedded = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": _LOADER_METADATA}], excluded_metadata_keys=[]
        )

        [text] = embedded
        assert [line.split(":")[0] for line in text.split("\n\n")[0].split("\n")] == list(_LOADER_METADATA)

    def test_bookkeeping_metadata_takes_no_room_from_a_chunk(self):
        # The splitter sizes a chunk by the longer of its embedded and LLM metadata text, so a
        # key left out of the embedded text alone would still make every chunk smaller.
        text = " ".join(f"Sentence {i} of the annual report." for i in range(200))

        def get_chunk_texts(metadata):
            result, _ = _embed_and_record(
                documents=[{"text": text, "metadata": metadata}], chunk_size=128, chunk_overlap=0
            )
            return [chunk["text"] for chunk in result["chunks"]]

        assert get_chunk_texts(_LOADER_METADATA) == get_chunk_texts(
            {"file_name": "report.pdf", "page_number": 3}
        )

    def test_a_string_of_keys_is_refused(self):
        with pytest.raises(TypeError, match="list of keys"):
            LlamaIndexEmbeddingOperator(task_id="test", documents=[], excluded_metadata_keys="file_name")


class TestEmbeddingOperatorVectorStore:
    def test_chunks_are_added_to_the_store_with_their_text_and_vectors(self):
        store = MemoryVectorStore()

        result, _ = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": {"file_name": "a.txt"}}],
            vector_store=lambda: store,
            return_vectors=True,
        )

        assert [row["text"] for row in store.rows] == ["Revenue grew."]
        assert [row["embedding"] for row in store.rows] == [chunk["vector"] for chunk in result["chunks"]]

    @pytest.mark.parametrize(
        ("with_store", "return_vectors", "has_vectors"),
        [
            pytest.param(True, None, False, id="store-default"),
            pytest.param(True, True, True, id="store-asked-for-vectors"),
            pytest.param(False, None, True, id="no-store-default"),
            pytest.param(False, False, False, id="no-store-asked-for-none"),
        ],
    )
    def test_the_output_has_vectors_unless_a_store_holds_them(self, with_store, return_vectors, has_vectors):
        store = MemoryVectorStore()
        extra = {"vector_store": lambda: store} if with_store else {}

        result, _ = _embed_and_record(
            documents=[{"text": "Revenue grew.", "metadata": {"file_name": "a.txt"}}],
            return_vectors=return_vectors,
            **extra,
        )

        [chunk] = result["chunks"]
        assert ("vector" in chunk) is has_vectors
        assert chunk["text"] == "Revenue grew."
        assert chunk["metadata"] == {"file_name": "a.txt"}

    def test_each_chunk_is_stored_under_its_documents_id_which_is_not_embedded(self):
        store = MemoryVectorStore()
        documents = [
            {"text": "Page one.", "metadata": {"document_id": "aapl-10k-2026", "page_number": 1}},
            {"text": "Page two.", "metadata": {"document_id": "aapl-10k-2026", "page_number": 2}},
            {"text": "Other filing.", "metadata": {"document_id": "msft-10k-2026"}},
        ]

        result, embedded = _embed_and_record(documents=documents, vector_store=lambda: store)

        assert [row["metadata"]["ref_doc_id"] for row in store.rows] == [
            "aapl-10k-2026",
            "aapl-10k-2026",
            "msft-10k-2026",
        ]
        assert embedded == ["page_number: 1\n\nPage one.", "page_number: 2\n\nPage two.", "Other filing."]
        assert [chunk["metadata"] for chunk in result["chunks"]] == [doc["metadata"] for doc in documents]

    def test_a_document_without_an_id_is_added_again_on_every_run(self):
        store = MemoryVectorStore()
        documents = [{"text": "No ID.", "metadata": {}}]

        _embed_and_record(documents=documents, vector_store=lambda: store)
        _embed_and_record(documents=documents, vector_store=lambda: store)

        first, second = (row["metadata"]["ref_doc_id"] for row in store.rows)
        assert first != second
        assert store.listed == []
        assert store.deleted_chunks == []

    def test_a_new_run_replaces_the_chunks_of_each_document_it_has_an_id_for(self):
        store = MemoryVectorStore()

        def run(*documents):
            _embed_and_record(documents=list(documents), vector_store=lambda: store)

        run(
            {"text": "Revenue grew.", "metadata": {"document_id": "aapl", "page_number": 1}},
            {"text": "Risks rose.", "metadata": {"document_id": "aapl", "page_number": 2}},
            {"text": "Cloud grew.", "metadata": {"document_id": "msft"}},
        )
        # The two pages that share an ID are looked up once.
        assert store.listed == ["aapl", "msft"]
        store.listed.clear()
        run({"text": "Revenue grew 5%.", "metadata": {"document_id": "aapl", "page_number": 1}})

        # A run replaces every chunk of an ID it includes, so the page it leaves out goes too,
        # and an ID it doesn't include keeps its chunks.
        assert store.listed == ["aapl"]
        assert sorted(row["text"] for row in store.rows) == ["Cloud grew.", "Revenue grew 5%."]

    def test_a_document_s_chunks_are_listed_by_comparing_its_id_as_text(self):
        # PGVectorStore compares an EQ filter's value as a number whenever it reads as one, so
        # "7" would also find "007"'s chunks, and a table holding any other ID would fail the
        # query. It compares an IN list as text.
        store = MemoryVectorStore()

        def run(document_id, text):
            _embed_and_record(
                documents=[{"text": text, "metadata": {"document_id": document_id}}],
                vector_store=lambda: store,
            )

        run("007", "Bond.")
        run("7", "Seven.")
        run("7", "Seven again.")

        assert set(store.list_operators) == {FilterOperator.IN}
        assert sorted(row["text"] for row in store.rows) == ["Bond.", "Seven again."]

    def test_a_failed_embedding_leaves_the_store_as_it_was(self):
        store = MemoryVectorStore()
        documents = [{"text": "Revenue grew.", "metadata": {"document_id": "aapl"}}]
        _embed_and_record(documents=documents, vector_store=lambda: store)
        embedding = _byo_embedding()
        embedding.get_text_embedding_batch.side_effect = ConnectionError("the embedding API went away")

        with pytest.raises(ConnectionError):
            LlamaIndexEmbeddingOperator(
                task_id="test", documents=documents, embed_model=embedding, vector_store=lambda: store
            ).execute(context={})

        assert store.deleted_chunks == []
        assert [row["text"] for row in store.rows] == ["Revenue grew."]

    def test_an_add_that_fails_on_every_attempt_keeps_the_old_chunks(self, caplog):
        class RefusesAddsStore(MemoryVectorStore):
            refuse: bool = False

            def add(self, nodes, **kwargs):
                if self.refuse:
                    raise ValueError("the table refuses these chunks")
                return super().add(nodes, **kwargs)

        store = RefusesAddsStore()
        documents = [
            {"text": "Revenue grew.", "metadata": {"document_id": "aapl"}},
            {"text": "Cloud grew.", "metadata": {"document_id": "msft"}},
        ]
        _embed_and_record(documents=documents, vector_store=lambda: store)
        store.refuse = True

        for _attempt in range(2):
            with pytest.raises(ValueError, match="refuses these chunks"):
                _embed_and_record(documents=documents, vector_store=lambda: store)

        assert sorted(row["text"] for row in store.rows) == ["Cloud grew.", "Revenue grew."]
        # Nothing was deleted: the old chunks go only once the new ones are in.
        assert store.deleted_chunks == []
        assert (
            "Adding the chunks to RefusesAddsStore failed. It keeps the old chunks of these 2 documents, "
            "with any new chunks added before the failure, until a run succeeds: aapl, msft"
        ) in caplog.text

    def test_a_failed_delete_keeps_old_and_new_chunks_until_a_retry_replaces_them(self, caplog):
        class FailsOneDeleteStore(MemoryVectorStore):
            fail: bool = False

            def delete_nodes(self, node_ids=None, filters=None, **kwargs):
                if self.fail:
                    self.fail = False
                    raise ConnectionError("the database went away")
                return super().delete_nodes(node_ids, filters, **kwargs)

        store = FailsOneDeleteStore()
        _embed_and_record(
            documents=[{"text": "Old.", "metadata": {"document_id": "aapl"}}], vector_store=lambda: store
        )
        store.fail = True
        documents = [{"text": "New.", "metadata": {"document_id": "aapl"}}]

        with pytest.raises(ConnectionError):
            _embed_and_record(documents=documents, vector_store=lambda: store)
        assert sorted(row["text"] for row in store.rows) == ["New.", "Old."]
        assert (
            "It holds both the old and the new chunks of these 1 documents until a run succeeds: aapl"
            in caplog.text
        )

        _embed_and_record(documents=documents, vector_store=lambda: store)

        assert [row["text"] for row in store.rows] == ["New."]

    def test_a_retry_after_a_failed_add_stores_each_chunk_once(self, monkeypatch):
        monkeypatch.setattr("airflow.providers.common.ai.operators.llamaindex_embedding._ADD_BATCH_SIZE", 1)

        class FailsOnceStore(MemoryVectorStore):
            failed: bool = False

            def add(self, nodes, **kwargs):
                # The first attempt stores one chunk, then loses the database.
                if self.rows and not self.failed:
                    self.failed = True
                    raise ConnectionError("the database went away")
                return super().add(nodes, **kwargs)

        store = FailsOnceStore()
        documents = [{"text": f"Page {i}.", "metadata": {"document_id": "aapl"}} for i in range(3)]

        with pytest.raises(ConnectionError):
            _embed_and_record(documents=documents, vector_store=lambda: store)
        assert [row["text"] for row in store.rows] == ["Page 0."]

        _embed_and_record(documents=documents, vector_store=lambda: store)

        assert [row["text"] for row in store.rows] == ["Page 0.", "Page 1.", "Page 2."]

    def test_a_store_that_cannot_list_and_delete_chunks_by_id_fails_before_anything_is_embedded(self):
        class DeletesOnlyByDocumentStore(MemoryVectorStore):
            get_nodes = BasePydanticVectorStore.get_nodes
            delete_nodes = BasePydanticVectorStore.delete_nodes

        store = DeletesOnlyByDocumentStore()
        embedding = _byo_embedding()

        with pytest.raises(AirflowFailException, match="cannot list and delete chunks by ID"):
            LlamaIndexEmbeddingOperator(
                task_id="test",
                documents=[{"text": "Page.", "metadata": {"document_id": "aapl"}}],
                embed_model=embedding,
                vector_store=lambda: store,
            ).execute(context={})

        embedding.get_text_embedding_batch.assert_not_called()
        assert store.rows == []

    @pytest.mark.parametrize(
        ("document_id", "problem"),
        [
            ("filings/O'Neil 10-K.htm", "a single quote or a backslash"),
            ("doc :1", "a colon that starts a word"),
        ],
    )
    def test_a_document_id_a_store_could_misread_fails_before_anything_is_embedded(
        self, document_id, problem
    ):
        embedding = _byo_embedding()

        with pytest.raises(AirflowFailException, match=f"has {problem}, which some vector stores"):
            LlamaIndexEmbeddingOperator(
                task_id="test",
                documents=[{"text": "Page.", "metadata": {"document_id": document_id}}],
                embed_model=embedding,
                vector_store=MemoryVectorStore,
            ).execute(context={})

        embedding.get_text_embedding_batch.assert_not_called()

    def test_chunks_are_added_in_batches(self, monkeypatch):
        monkeypatch.setattr("airflow.providers.common.ai.operators.llamaindex_embedding._ADD_BATCH_SIZE", 2)
        store = MemoryVectorStore()

        _embed_and_record(
            documents=[{"text": f"Document {i}."} for i in range(5)], vector_store=lambda: store
        )

        assert store.add_calls == [2, 2, 1]

    def test_a_store_it_cannot_use_fails_before_anything_is_embedded(self):
        # The cases open_vector_store refuses are tested with it; this checks the operator calls it
        # before embedding.
        embedding = _byo_embedding()
        op = LlamaIndexEmbeddingOperator(
            task_id="test", documents=[{"text": "doc"}], embed_model=embedding, vector_store=SimpleVectorStore
        )

        with pytest.raises(AirflowFailException, match="does not keep each chunk's text"):
            op.execute(context={})

        embedding.get_text_embedding_batch.assert_not_called()

    def test_a_store_instead_of_a_function_is_refused(self):
        with pytest.raises(TypeError, match="must be a function"):
            LlamaIndexEmbeddingOperator(task_id="test", documents=[], vector_store=MemoryVectorStore())

    def test_persist_dir_and_vector_store_together_are_refused(self):
        with pytest.raises(ValueError, match="not both"):
            LlamaIndexEmbeddingOperator(
                task_id="test", documents=[], persist_dir="/tmp/index", vector_store=MemoryVectorStore
            )


class TestEmbeddingOperatorPersist:
    def test_persist_path_embeds_each_chunk_once_with_real_llama_index(self, tmp_path):
        # ``embed_nodes()`` inside ``VectorStoreIndex`` must skip the
        # pre-embedded nodes -- if it re-embeds, every chunk pays the
        # embedding API twice. Runs the real llama-index persist path.
        embedded_texts: list[str] = []

        class CountingMockEmbedding(MockEmbedding):
            def _get_text_embedding(self, text: str) -> list[float]:
                embedded_texts.append(text)
                return super()._get_text_embedding(text)

        persist_dir = tmp_path / "idx"
        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "hello world", "metadata": {"src": "a"}}],
            embed_model=CountingMockEmbedding(embed_dim=8),
            persist_dir=str(persist_dir),
        )
        result = op.execute(context={})

        assert result["chunk_count"] == 1
        assert len(embedded_texts) == result["chunk_count"]
        assert all(chunk["vector"] is not None for chunk in result["chunks"])
        assert any(persist_dir.iterdir())

    @patch("os.makedirs", autospec=True)
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_local_persist_dir_calls_makedirs_and_storage_persist(
        self, mock_get_embed, mock_makedirs, _li, tmp_path
    ):
        node = _node()
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [node]
        mock_get_embed.return_value = _byo_embedding(vectors=[[0.1]])
        index = _li["VectorStoreIndex"].return_value

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model="text-embedding-3-small",
            persist_dir=str(tmp_path / "idx"),
        )
        op.execute(context={})

        mock_makedirs.assert_called_once_with(str(tmp_path / "idx"), exist_ok=True)
        index.storage_context.persist.assert_called_once_with(persist_dir=str(tmp_path / "idx"))
        # Nodes are already embedded when handed to the index (the
        # no-double-embed behavior itself is pinned by
        # ``test_persist_path_embeds_each_chunk_once_with_real_llama_index``).
        nodes_arg = _li["VectorStoreIndex"].call_args.args[0]
        assert nodes_arg[0].embedding == [0.1]

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    @patch("airflow.providers.common.ai.hooks.llamaindex.LlamaIndexHook.get_embedding_model", autospec=True)
    def test_cloud_uri_persist_dir_uses_object_storage_path(self, mock_get_embed, mock_osp_cls, _li):
        # ``ObjectStoragePath.__str__`` returns ``<scheme>://<conn_id>@<bucket>/...``
        # when ``conn_id`` is set, which fsspec misinterprets. The operator must
        # pass the **raw** user URI to ``persist_dir=`` and supply
        # ``fs=target.fs`` for credentials. Asserting against the raw URI here
        # catches a regression where ``str(target)`` is used instead.
        target = MagicMock(spec=ObjectStoragePath)
        target.fs = sentinel.s3fs
        mock_osp_cls.return_value = target

        node = _node()
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [node]
        mock_get_embed.return_value = _byo_embedding()
        index = _li["VectorStoreIndex"].return_value

        op = LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model="text-embedding-3-small",
            persist_dir="s3://bucket/idx/",
            persist_conn_id="aws_default",
        )
        op.execute(context={})

        mock_osp_cls.assert_called_once_with("s3://bucket/idx/", conn_id="aws_default")
        target.mkdir.assert_called_once_with(parents=True, exist_ok=True)
        index.storage_context.persist.assert_called_once_with(persist_dir="s3://bucket/idx/", fs=target.fs)


# What a task on Airflow 3.3+ gets; the tests replace the storage the store would back.
_CONTEXT = {"task_state_store": object()}


# Settings of an OpenAIEmbedding, which the fingerprint of a kept batch covers.
_SETTINGS = {
    "model_name": "text-embedding-3-small",
    "dimensions": 512,
    "api_base": "https://api.openai.com/v1",
    "api_version": None,
    "additional_kwargs": {"user": "etl"},
}


def _embedding_by_text(fail_on_call: int | None = None, size: int = 1, **settings):
    """
    An embedding model whose vector is the chunk number repeated ``size`` times.

    It fails on the given call, and carries ``settings`` as attributes like a real model.
    """
    embedding = MagicMock(
        name="MyBaseEmbedding", spec=["get_text_embedding_batch", "_get_query_embedding", *settings]
    )
    for name, value in settings.items():
        setattr(embedding, name, value)
    calls = []

    def embed(texts, show_progress=False):
        calls.append(texts)
        if len(calls) == fail_on_call:
            raise ConnectionError("embedding API unavailable")
        return [[float(text.split()[-1])] * size for text in texts]

    embedding.get_text_embedding_batch.side_effect = embed
    return embedding


class TestEmbeddingOperatorDurable:
    @pytest.fixture
    def storage(self, monkeypatch, _li):
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [
            _node(text=f"chunk {i}") for i in range(5)
        ]
        storage = MemoryStorage()
        monkeypatch.setattr(
            "airflow.providers.common.ai.operators.llamaindex_embedding.build_task_storage", lambda _: storage
        )
        # Run as on Airflow 3.3+ whatever version the tests run on; a test that needs the
        # older behaviour sets it back.
        monkeypatch.setattr(
            "airflow.providers.common.ai.operators.llamaindex_embedding.AIRFLOW_V_3_3_PLUS", True
        )
        return storage

    def _operator(self, embedding, **kwargs):
        return LlamaIndexEmbeddingOperator(
            task_id="test", documents=[{"text": "doc"}], embed_model=embedding, durable_batch_size=2, **kwargs
        )

    def test_retry_embeds_only_the_batches_an_earlier_attempt_did_not_finish(self, storage):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        assert sorted(storage.entries) == [
            "__commonai_durable__embed_batch_0",
            "__commonai_durable__embed_batch_1",
            "__commonai_durable__embed_batch_count",
        ]
        assert storage.entries["__commonai_durable__embed_batch_count"] == {"count": 3}

        retry_embedding = _embedding_by_text()
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        retry_embedding.get_text_embedding_batch.assert_called_once_with(["chunk 4"], show_progress=False)
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        assert storage.entries == {}

    def test_retry_embeds_again_a_batch_whose_save_was_refused(self, storage, caplog):
        # The store refuses the second batch, as the task state store does with a value it cannot write.
        storage.refuse.add("__commonai_durable__embed_batch_1")
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        assert sorted(storage.entries) == [
            "__commonai_durable__embed_batch_0",
            "__commonai_durable__embed_batch_count",
        ]

        caplog.clear()
        retry_embedding = _embedding_by_text()
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_args_list == [
            call(["chunk 2", "chunk 3"], show_progress=False),
            call(["chunk 4"], show_progress=False),
        ]
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        assert caplog.messages == [
            "Split 1 documents into 5 chunks",
            "Durable: reused 1 of 3 batches from an earlier attempt",
        ]
        assert storage.entries == {}

    @pytest.mark.parametrize(
        ("chunks", "batch_size"),
        [
            pytest.param(2, 2, id="fewer-chunks"),
            pytest.param(5, 5, id="larger-batch-size"),
        ],
    )
    def test_success_deletes_every_batch_an_earlier_attempt_kept(self, storage, _li, chunks, batch_size):
        # The first attempt keeps batches 0 and 1 of 3, then fails.
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [
            _node(text=f"chunk {i}") for i in range(chunks)
        ]

        # The retry has a single batch, so it never uses position 1 itself.
        LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=_embedding_by_text(),
            durable=True,
            durable_batch_size=batch_size,
        ).execute(context=_CONTEXT)

        assert storage.entries == {}

    def test_success_deletes_batches_past_a_gap(self, storage):
        # What an earlier attempt can leave: a refused save at position 1, a batch kept at 2.
        storage.entries = {
            "__commonai_durable__embed_batch_count": {"count": 3},
            "__commonai_durable__embed_batch_0": {"fingerprint": "stale", "dim": 0, "data": ""},
            "__commonai_durable__embed_batch_2": {"fingerprint": "stale", "dim": 0, "data": ""},
        }

        LlamaIndexEmbeddingOperator(
            task_id="test",
            documents=[{"text": "doc"}],
            embed_model=_embedding_by_text(),
            durable=True,
            durable_batch_size=5,
        ).execute(context=_CONTEXT)

        assert storage.entries == {}

    def test_retry_embeds_again_a_batch_whose_text_changed(self, storage, _li):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        _li["SentenceSplitter"].return_value.get_nodes_from_documents.return_value = [
            _node(text=text) for text in ["chunk 0", "chunk 1", "amended chunk 2", "chunk 3", "chunk 4"]
        ]

        retry_embedding = _embedding_by_text()
        self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_args_list == [
            call(["amended chunk 2", "chunk 3"], show_progress=False),
            call(["chunk 4"], show_progress=False),
        ]

    @pytest.mark.parametrize(
        ("changed", "calls"),
        [
            pytest.param({}, 1, id="unchanged"),
            pytest.param({"model_name": "text-embedding-3-large"}, 3, id="model_name"),
            pytest.param({"dimensions": 256}, 3, id="dimensions"),
            pytest.param({"api_base": "https://proxy.example.com/v1"}, 3, id="api_base"),
            pytest.param({"api_version": "2024-06-01"}, 3, id="api_version"),
            pytest.param({"additional_kwargs": {"user": "backfill"}}, 3, id="additional_kwargs"),
        ],
    )
    def test_retry_with_a_changed_model_setting_embeds_every_batch_again(self, storage, changed, calls):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3, **_SETTINGS), durable=True).execute(
                context=_CONTEXT
            )

        retry_embedding = _embedding_by_text(**{**_SETTINGS, **changed})
        self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_count == calls

    def test_kept_batches_of_another_vector_size_are_embedded_again(self, storage, caplog):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)

        caplog.clear()
        # Same settings, so the fingerprints match, but the vectors now have two values.
        retry_embedding = _embedding_by_text(size=2)
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_args_list == [
            call(["chunk 4"], show_progress=False),
            call(["chunk 0", "chunk 1"], show_progress=False),
            call(["chunk 2", "chunk 3"], show_progress=False),
        ]
        assert [chunk["vector"] for chunk in result["chunks"]] == [[float(i)] * 2 for i in range(5)]
        assert caplog.messages == [
            "Split 1 documents into 5 chunks",
            "Durable: the kept batches hold vectors of a different size from this attempt's, "
            "so they are embedded again",
            "Durable: reused 0 of 3 batches from an earlier attempt",
        ]
        assert storage.entries == {}

    def test_a_corrupt_journal_before_3_3_embeds_without_failing(
        self, storage, monkeypatch, caplog, tmp_path
    ):
        monkeypatch.setattr(
            "airflow.providers.common.ai.operators.llamaindex_embedding.AIRFLOW_V_3_3_PLUS", False
        )
        cache_path = f"file://{tmp_path.as_posix()}"
        embedding = _embedding_by_text()

        with (
            conf_vars({("common.ai", "durable_cache_path"): cache_path}),
            patch("airflow.providers.common.ai.durable.storage._get_base_path", autospec=True) as base_path,
        ):
            base_path.return_value = ObjectStoragePath(cache_path)
            # The real journal of Airflow before 3.3, holding a file cut off mid-write.
            journal = DurableStorage(dag_id="dag", task_id="embed", run_id="run")
            journal._get_path().write_bytes(b"{truncated")
            monkeypatch.setattr(
                "airflow.providers.common.ai.operators.llamaindex_embedding.build_task_storage",
                lambda _: journal,
            )

            op = self._operator(embedding, durable=True)
            result = op.execute(context={})

        embedding.get_text_embedding_batch.assert_called_once_with(
            ["chunk 0", "chunk 1", "chunk 2", "chunk 3", "chunk 4"], show_progress=False
        )
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        # Only this operator's lines: the shared storage also warns that the journal is corrupt,
        # through a task logger that pytest captures on Airflow 3.1+ but not on 2.11 or 3.0.
        assert [record.getMessage() for record in caplog.records if record.name == op.log.name] == [
            "Split 1 documents into 5 chunks",
            "Durable: could not read the kept batches, so this attempt embeds the rest without keeping them",
        ]

    def test_a_failed_read_embeds_the_rest_without_keeping_them(self, storage, monkeypatch, caplog):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        load_step = storage.load_step

        def load_step_failing_on_batch_1(key):
            if key == "__commonai_durable__embed_batch_1":
                raise ConnectionError("API server unavailable")
            return load_step(key)

        monkeypatch.setattr(storage, "load_step", load_step_failing_on_batch_1)
        saves_before = len(storage.saves())
        caplog.clear()

        retry_embedding = _embedding_by_text()
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_args_list == [
            call(["chunk 2", "chunk 3"], show_progress=False),
            call(["chunk 4"], show_progress=False),
        ]
        assert storage.saves()[saves_before:] == []
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        assert caplog.messages == [
            "Split 1 documents into 5 chunks",
            "Durable: could not read the kept batches, so this attempt embeds the rest without keeping them",
            "Durable: reused 1 of 3 batches from an earlier attempt",
        ]
        assert storage.entries == {}

    def test_a_failed_count_read_still_deletes_this_attempts_batches(self, storage, monkeypatch, caplog):
        # The first attempt keeps batches 0 and 1 of 3, then fails.
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        load_step = storage.load_step

        def load_step_failing_on_the_count(key):
            if key == "__commonai_durable__embed_batch_count":
                raise ConnectionError("API server unavailable")
            return load_step(key)

        monkeypatch.setattr(storage, "load_step", load_step_failing_on_the_count)
        saves_before = len(storage.saves())
        caplog.clear()

        retry_embedding = _embedding_by_text()
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        retry_embedding.get_text_embedding_batch.assert_called_once_with(
            ["chunk 0", "chunk 1", "chunk 2", "chunk 3", "chunk 4"], show_progress=False
        )
        assert storage.saves()[saves_before:] == []
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        assert caplog.messages == [
            "Split 1 documents into 5 chunks",
            "Durable: could not read the kept batches, so this attempt embeds the rest without keeping them",
        ]
        # The batches at this attempt's positions are gone; the count stays, as the only record
        # of any higher positions an earlier attempt kept.
        assert storage.entries == {"__commonai_durable__embed_batch_count": {"count": 3}}

    def test_an_attempt_whose_count_is_refused_keeps_no_batch(self, storage, caplog):
        # Cleanup reaches only the positions a recorded count covers, so a batch kept without
        # one would outlive the task.
        storage.refuse.add("__commonai_durable__embed_batch_count")

        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)

        assert storage.saves() == ["__commonai_durable__embed_batch_count"]
        assert storage.entries == {}
        assert caplog.messages == [
            "Split 1 documents into 5 chunks",
            "Durable: could not record how many batches this attempt keeps, so it keeps none of them",
        ]

    def test_kept_batches_stay_until_the_chunks_are_in_the_vector_store(self, storage):
        class UnreachableStore(MemoryVectorStore):
            def add(self, nodes, **kwargs):
                raise ConnectionError("the database is down")

        class CountingStore(MemoryVectorStore):
            def add(self, nodes, **kwargs):
                self.add_calls.append(len(nodes))
                return [str(i) for i, _ in enumerate(nodes)]

        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(), durable=True, vector_store=UnreachableStore).execute(
                context=_CONTEXT
            )
        assert "__commonai_durable__embed_batch_count" in storage.entries

        retry_embedding = _embedding_by_text()
        store = CountingStore()
        self._operator(retry_embedding, durable=True, vector_store=lambda: store).execute(context=_CONTEXT)

        retry_embedding.get_text_embedding_batch.assert_not_called()
        assert store.add_calls == [5]
        assert storage.entries == {}

    def test_a_malformed_kept_batch_is_embedded_again(self, storage):
        with pytest.raises(ConnectionError):
            self._operator(_embedding_by_text(fail_on_call=3), durable=True).execute(context=_CONTEXT)
        storage.entries["__commonai_durable__embed_batch_0"]["data"] = "not base64!"

        retry_embedding = _embedding_by_text()
        result = self._operator(retry_embedding, durable=True).execute(context=_CONTEXT)

        assert retry_embedding.get_text_embedding_batch.call_args_list == [
            call(["chunk 0", "chunk 1"], show_progress=False),
            call(["chunk 4"], show_progress=False),
        ]
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]

    @pytest.mark.parametrize(
        ("kwargs", "batches"),
        [
            pytest.param({"retries": 2}, 1, id="off-by-default-even-with-retries"),
            pytest.param({"durable": False, "retries": 2}, 1, id="off"),
            pytest.param({"durable": True}, 3, id="on-without-retries"),
        ],
    )
    def test_durable_is_off_unless_turned_on(self, storage, kwargs, batches):
        embedding = _embedding_by_text()

        self._operator(embedding, **kwargs).execute(context=_CONTEXT)

        assert embedding.get_text_embedding_batch.call_count == batches

    @pytest.mark.parametrize(
        ("airflow_3_3", "context", "cache_path", "batches", "message"),
        [
            pytest.param(
                True,
                _CONTEXT,
                "",
                3,
                "Durable: reused 0 of 3 batches from an earlier attempt",
                id="3.3+",
            ),
            pytest.param(
                True,
                {},
                "",
                1,
                "Durable: off for this attempt, since there is no task state store to keep "
                "the batches in; a retry embeds every batch again",
                id="3.3+-without-task-state-store",
            ),
            pytest.param(
                False,
                {},
                "file:///tmp/durable",
                3,
                "Durable: reused 0 of 3 batches from an earlier attempt",
                id="before-3.3",
            ),
            pytest.param(
                False,
                {},
                "",
                1,
                "Durable: off for this attempt, since [common.ai] durable_cache_path is not set "
                "to say where to keep the batches; a retry embeds every batch again",
                id="before-3.3-without-durable-cache-path",
            ),
        ],
    )
    def test_nowhere_to_keep_the_batches_embeds_without_durability(
        self, storage, monkeypatch, caplog, airflow_3_3, context, cache_path, batches, message
    ):
        monkeypatch.setattr(
            "airflow.providers.common.ai.operators.llamaindex_embedding.AIRFLOW_V_3_3_PLUS", airflow_3_3
        )
        embedding = _embedding_by_text()

        with conf_vars({("common.ai", "durable_cache_path"): cache_path}):
            result = self._operator(embedding, durable=True).execute(context=context)

        assert embedding.get_text_embedding_batch.call_count == batches
        assert [chunk["vector"] for chunk in result["chunks"]] == [[0.0], [1.0], [2.0], [3.0], [4.0]]
        assert caplog.messages == ["Split 1 documents into 5 chunks", message]


def test_kept_batch_is_reused_only_for_the_same_input():
    from airflow.providers.common.ai.operators.llamaindex_embedding import _decode_batch, _encode_batch

    vectors = [[0.1, -2.5, 1e-300], [3.141592653589793, 0.0, -0.0]]
    entry = {"fingerprint": "f", **_encode_batch(vectors)}

    assert _decode_batch(entry, "f", 2) == vectors
    assert _decode_batch(entry, "other input", 2) is None
    assert _decode_batch(entry, "f", 3) is None
    # Six values read as three vectors of two would be a different batch than the one kept.
    assert _decode_batch({**entry, "dim": 2}, "f", 2) is None


def test_fingerprint_keeps_the_boundaries_between_texts():
    from airflow.providers.common.ai.operators.llamaindex_embedding import _fingerprint

    assert _fingerprint("m", ["a\x00b", "c"]) != _fingerprint("m", ["a", "b\x00c"])
    assert _fingerprint("m", ["a", "b"]) == _fingerprint("m", ["a", "b"])


@pytest.mark.parametrize(
    "damage",
    [
        pytest.param({"data": "not base64!"}, id="not-base64"),
        pytest.param({"data": "AAAA"}, id="cut-off"),
        pytest.param({"data": 5}, id="data-not-text"),
        pytest.param({"data": None}, id="no-data"),
        pytest.param({"dim": "3"}, id="dim-not-a-number"),
        pytest.param({"dim": None}, id="no-dim"),
    ],
)
def test_a_malformed_kept_batch_is_not_reused(damage):
    from airflow.providers.common.ai.operators.llamaindex_embedding import _decode_batch, _encode_batch

    entry = {"fingerprint": "f", **_encode_batch([[0.1, -2.5, 1e-300], [3.0, 0.0, -0.0]]), **damage}

    assert _decode_batch(entry, "f", 2) is None
