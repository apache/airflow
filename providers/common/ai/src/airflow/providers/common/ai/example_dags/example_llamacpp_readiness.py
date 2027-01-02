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
"""Wait for a llama.cpp model server before sending an LLM request."""

from __future__ import annotations

from airflow.providers.common.ai.hooks.llamacpp import LlamaCppBackend
from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from airflow.providers.common.compat.sdk import dag, task


@dag(schedule=None, tags=["example", "common-ai", "self-hosted", "llama.cpp"])
def example_llamacpp_readiness():
    @task
    def wait_for_model():
        PydanticAIHook(llm_conn_id="pydanticai_default").ensure_model_ready(
            timeout=300,
            backend_factory=LlamaCppBackend,
        )

    @task.llm(llm_conn_id="pydanticai_default", system_prompt="Answer briefly.")
    def ask_model():
        return "Explain what an Airflow task does in one sentence."

    wait_for_model() >> ask_model()


example_llamacpp_readiness()
