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
"""Example Dags: an agent that searches a LlamaIndex index for the passages it needs."""

from __future__ import annotations

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.toolsets import LlamaIndexRetrievalToolset
from airflow.providers.common.compat.sdk import BaseHook, dag, task


# [START howto_toolset_llamaindex_retrieval]
@dag(tags=["example"])
def example_llamaindex_retrieval_toolset():
    @task.agent(
        llm_conn_id="pydanticai_default",
        system_prompt=(
            "You answer questions about the reports in the index. Search for the passages "
            "you need, and search again with other words when they do not hold the answer. "
            "Cite the file each fact comes from."
        ),
        toolsets=[
            LlamaIndexRetrievalToolset(
                # The index that example_llamaindex_index_pdf builds every week.
                index_persist_dir="/opt/airflow/data/indexes/reports_index",
                embed_model="text-embedding-3-small",
                llm_conn_id="llamaindex_default",
                description="The company's quarterly reports.",
            ),
        ],
    )
    def answer(question: str) -> str:
        return question

    answer("How did revenue change between the last two quarters, and what drove it?")


# [END howto_toolset_llamaindex_retrieval]


example_llamaindex_retrieval_toolset()


# [START howto_toolset_llamaindex_retrieval_two_indexes]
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


@dag(tags=["example"])
def example_llamaindex_retrieval_toolset_two_indexes():
    AgentOperator(
        task_id="compare_filing_with_policy",
        prompt="Does the latest 10-K disclose every risk our disclosure policy requires?",
        llm_conn_id="pydanticai_default",
        toolsets=[
            LlamaIndexRetrievalToolset(
                vector_store=filings_store,
                embed_model="text-embedding-3-small",
                description="10-K filings, one chunk per passage, with the ticker and year in the metadata.",
                tool_prefix="filings",
                top_k=8,
            ),
            LlamaIndexRetrievalToolset(
                index_persist_dir="s3://acme-indexes/policies/",
                persist_conn_id="aws_default",
                embed_model="text-embedding-3-small",
                description="The company's internal disclosure policies.",
                tool_prefix="policies",
            ),
        ],
    )


# [END howto_toolset_llamaindex_retrieval_two_indexes]


example_llamaindex_retrieval_toolset_two_indexes()
