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

import asyncio
import json
from typing import Any

import pytest
from pydantic_ai import Agent, RunContext
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.test import TestModel
from pydantic_ai.usage import RunUsage

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.operators.llamaindex_embedding import LlamaIndexEmbeddingOperator
from airflow.providers.common.ai.toolsets.llamaindex_retrieval import LlamaIndexRetrievalToolset

from unit.common.ai.operators.test_llamaindex_retrieval import _WordCountEmbedding
from unit.common.ai.tool_parts import is_tool_result
from unit.common.ai.utils.memory_vector_store import MemoryVectorStore

DOCUMENTS = [
    {"text": "Revenue grew in every segment.", "metadata": {"document_id": "aapl", "page_number": 4}},
    {"text": "Risk factors include supply.", "metadata": {"document_id": "aapl", "page_number": 9}},
    {"text": "Cloud revenue doubled.", "metadata": {"document_id": "msft", "page_number": 2}},
]


def _embed_model() -> _WordCountEmbedding:
    return _WordCountEmbedding(embed_dim=3)


@pytest.fixture
def store():
    """A vector store holding ``DOCUMENTS``, as ``LlamaIndexEmbeddingOperator`` leaves it."""
    store = MemoryVectorStore()
    LlamaIndexEmbeddingOperator(
        task_id="embed", documents=DOCUMENTS, embed_model=_embed_model(), vector_store=lambda: store
    ).execute(context={})
    return store


def _call(toolset: LlamaIndexRetrievalToolset, query: str, name: str = "search_documents") -> Any:
    async def call() -> Any:
        ctx = RunContext(deps=None, model=TestModel(), usage=RunUsage())
        tools = await toolset.get_tools(ctx)
        validated = tools[name].args_validator.validate_python({"query": query})
        return json.loads(await toolset.call_tool(name, validated, ctx, tools[name]))

    return asyncio.run(call())


class TestTool:
    def test_a_prefix_renames_the_tool_and_the_id(self, store):
        toolset = LlamaIndexRetrievalToolset(
            vector_store=lambda: store, embed_model=_embed_model(), tool_prefix="filings"
        )

        result = _call(toolset, "risk", name="filings_search_documents")

        assert toolset.id == "llamaindex-retrieval-filings"
        assert len(result["chunks"]) == 3

    def test_the_description_opens_the_tools_description(self, store):
        ctx = RunContext(deps=None, model=TestModel(), usage=RunUsage())
        toolset = LlamaIndexRetrievalToolset(
            vector_store=lambda: store, embed_model=_embed_model(), description="Annual reports of Acme."
        )

        tools = asyncio.run(toolset.get_tools(ctx))

        assert tools["search_documents"].tool_def.description.startswith(
            "Annual reports of Acme. Search the indexed documents"
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="neither"),
            pytest.param({"index_persist_dir": "/tmp/index", "vector_store": MemoryVectorStore}, id="both"),
        ],
    )
    def test_an_index_persist_dir_or_a_vector_store_is_required(self, kwargs):
        with pytest.raises(ValueError, match="Pass either index_persist_dir or vector_store"):
            LlamaIndexRetrievalToolset(**kwargs)

    def test_a_store_instead_of_a_function_is_refused(self):
        with pytest.raises(TypeError, match="must be a function that returns a LlamaIndex vector store"):
            LlamaIndexRetrievalToolset(vector_store=MemoryVectorStore())

    def test_top_k_must_be_positive(self):
        with pytest.raises(ValueError, match="top_k must be at least 1, got 0"):
            LlamaIndexRetrievalToolset(vector_store=MemoryVectorStore, top_k=0)


class TestSearch:
    def test_finds_what_the_embedding_operator_added_to_the_store(self, store):
        toolset = LlamaIndexRetrievalToolset(vector_store=lambda: store, embed_model=_embed_model(), top_k=1)

        result = _call(toolset, "What are the risk factors?")

        [chunk] = result["chunks"]
        assert chunk["text"] == "Risk factors include supply."
        assert chunk["metadata"] == {"document_id": "aapl", "page_number": 9}
        assert chunk["score"] > 0

    def test_finds_what_the_embedding_operator_persisted(self, tmp_path):
        LlamaIndexEmbeddingOperator(
            task_id="embed",
            documents=DOCUMENTS,
            embed_model=_embed_model(),
            persist_dir=str(tmp_path / "index"),
        ).execute(context={})
        toolset = LlamaIndexRetrievalToolset(
            index_persist_dir=str(tmp_path / "index"), embed_model=_embed_model(), top_k=1
        )

        result = _call(toolset, "How did cloud do?")

        assert [chunk["text"] for chunk in result["chunks"]] == ["Cloud revenue doubled."]

    def test_the_store_is_opened_once_for_all_the_searches_of_a_run(self, store):
        opened = []

        def open_store():
            opened.append(1)
            return store

        toolset = LlamaIndexRetrievalToolset(vector_store=open_store, embed_model=_embed_model(), top_k=1)

        first = _call(toolset, "risk")
        second = _call(toolset, "cloud")

        assert len(opened) == 1
        assert first["chunks"][0]["text"] == "Risk factors include supply."
        assert second["chunks"][0]["text"] == "Cloud revenue doubled."

    def test_a_missing_index_fails_the_run_with_a_hint(self, tmp_path):
        toolset = LlamaIndexRetrievalToolset(
            index_persist_dir=str(tmp_path / "no_such_dir"), embed_model=_embed_model()
        )

        with pytest.raises(FileNotFoundError, match="Did you run LlamaIndexEmbeddingOperator"):
            _call(toolset, "risk")


class TestWithAnAgent:
    def test_an_agent_searches_again_until_it_finds_the_passage(self, store):
        queries = iter(["cloud", "risk"])

        def model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            results = [str(part.content) for part in messages[-1].parts if is_tool_result(part)]
            if results and "Risk factors" in results[0]:
                return ModelResponse(parts=[TextPart(json.loads(results[0])["chunks"][0]["text"])])
            return ModelResponse(parts=[ToolCallPart("search_documents", {"query": next(queries)})])

        toolset = LlamaIndexRetrievalToolset(vector_store=lambda: store, embed_model=_embed_model(), top_k=1)

        result = Agent(FunctionModel(model), toolsets=[toolset]).run_sync("What are the risks?")

        assert result.output == "Risk factors include supply."
        assert list(queries) == []

    def test_agent_operator_renders_the_index_location_on_a_copy(self):
        toolset = LlamaIndexRetrievalToolset(
            index_persist_dir="s3://indexes/{{ params.customer }}",
            persist_conn_id="aws_{{ params.customer }}",
            llm_conn_id="llamaindex_{{ params.customer }}",
            embed_conn_id="embed_{{ params.customer }}",
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields({"params": {"customer": "acme"}})

        (rendered,) = op.toolsets
        assert rendered is not toolset
        assert rendered._index_persist_dir == "s3://indexes/acme"
        assert rendered._persist_conn_id == "aws_acme"
        assert rendered._llm_conn_id == "llamaindex_acme"
        assert rendered._embed_conn_id == "embed_acme"
        assert toolset._index_persist_dir == "s3://indexes/{{ params.customer }}"
