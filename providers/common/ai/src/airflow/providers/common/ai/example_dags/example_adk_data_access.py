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
"""
Give a Google ADK agent bounded access to a warehouse and a bucket.

The agent reads two tables through a ``SQLToolset`` and one prefix of a bucket through
an ``ObjectStorageToolset``. Each toolset logs in through an Airflow connection, and
:class:`~airflow.providers.common.ai.tools.adk.AirflowTools` hands their tools to the
agent with Airflow's secret masker applied to every result.

Before running:

1. Install ADK, this provider's ``anthropic`` and ``sql`` extras and the Amazon
   provider's ``s3fs`` extra, without Airflow's constraints file:
   ``pip install "google-adk>=2.9.1" "apache-airflow-providers-common-ai[anthropic,sql]"
   "apache-airflow-providers-amazon[s3fs]"``.
2. Create a connection (``LLM_CONN_ID``, default ``anthropic_default``) whose
   password is an Anthropic API key. Set its host only to route through a gateway.
3. Create ``warehouse_agent_reader``, a connection whose hook is a ``DbApiHook`` and
   whose role can read the ``orders`` and ``customers`` tables.
4. Create ``aws_reports_reader``, an AWS connection that can read the reports prefix.
"""

from __future__ import annotations

import asyncio
import os

from airflow.providers.common.compat.sdk import BaseHook, dag, task

LLM_CONN_ID = os.environ.get("LLM_CONN_ID", "anthropic_default")
LLM_MODEL = os.environ.get("LLM_MODEL", "claude-sonnet-5")

DEFAULT_QUESTION = "Why did EMEA revenue drop in October?"


# [START example_adk_data_access]
@dag(tags=["example"])
def example_adk_data_access():
    """Answer a revenue question from the warehouse and the finance reports."""

    @task
    def explain_revenue(question: str = DEFAULT_QUESTION) -> str:
        # ADK is an optional dependency, so it is imported when the task runs, not at parse time.
        from anthropic import AsyncAnthropic
        from google.adk.agents import LlmAgent
        from google.adk.models.anthropic_llm import AnthropicLlm
        from google.adk.runners import InMemoryRunner
        from google.genai import types

        from airflow.providers.common.ai.tools.adk import AirflowTools
        from airflow.providers.common.ai.tools.tracing import agent_framework_tracing
        from airflow.providers.common.ai.toolsets import ObjectStorageToolset, SQLToolset

        warehouse = SQLToolset(
            # A role granted SELECT on these two tables only.
            db_conn_id="warehouse_agent_reader",
            allowed_tables=["orders", "customers"],
            max_rows=100,
        )
        reports = ObjectStorageToolset(
            # Every path the model asks for is relative to this prefix.
            "s3://acme-reports/finance/",
            conn_id="aws_reports_reader",
            max_read_bytes=1024 * 1024,
        )

        llm = BaseHook.get_connection(LLM_CONN_ID)
        agent = LlmAgent(
            name="revenue_analyst",
            model=AnthropicLlm(
                model=LLM_MODEL,
                client=AsyncAnthropic(api_key=llm.password, base_url=llm.host or None),
            ),
            instruction=(
                "Answer revenue questions. Query the warehouse for the numbers, and read "
                "the finance reports for context."
            ),
            tools=[AirflowTools(warehouse, reports)],
        )

        async def ask() -> str:
            runner = InMemoryRunner(agent=agent, app_name="airflow")
            session = await runner.session_service.create_session(app_name="airflow", user_id="airflow")
            message = types.Content(role="user", parts=[types.Part(text=question)])
            answer = ""
            async for event in runner.run_async(
                user_id="airflow", session_id=session.id, new_message=message
            ):
                if event.is_final_response() and event.content and event.content.parts:
                    answer = "".join(part.text or "" for part in event.content.parts)
            return answer

        with agent_framework_tracing():
            return asyncio.run(ask())

    explain_revenue()


# [END example_adk_data_access]


example_adk_data_access()
