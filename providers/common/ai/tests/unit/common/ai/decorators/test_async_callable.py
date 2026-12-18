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

import re

import pytest

from airflow.providers.common.ai.decorators.agent import agent_task
from airflow.providers.common.ai.decorators.llm import llm_task
from airflow.providers.common.ai.decorators.llm_batch import llm_batch_task
from airflow.providers.common.ai.decorators.llm_branch import llm_branch_task
from airflow.providers.common.ai.decorators.llm_file_analysis import llm_file_analysis_task
from airflow.providers.common.ai.decorators.llm_schema_compare import llm_schema_compare_task
from airflow.providers.common.ai.decorators.llm_sql import llm_sql_task


@pytest.mark.parametrize(
    ("decorator", "name", "arguments"),
    [
        pytest.param(agent_task, "@task.agent", {}, id="agent"),
        pytest.param(llm_task, "@task.llm", {}, id="llm"),
        pytest.param(llm_batch_task, "@task.llm_batch", {"model_id": "openai:gpt-5"}, id="llm_batch"),
        pytest.param(llm_branch_task, "@task.llm_branch", {}, id="llm_branch"),
        pytest.param(
            llm_file_analysis_task, "@task.llm_file_analysis", {"file_path": "/tmp/app.log"}, id="llm_file"
        ),
        pytest.param(
            llm_schema_compare_task,
            "@task.llm_schema_compare",
            {"db_conn_ids": ["source", "target"], "table_names": ["orders"]},
            id="llm_schema_compare",
        ),
        pytest.param(llm_sql_task, "@task.llm_sql", {}, id="llm_sql"),
    ],
)
def test_async_function_is_rejected_when_the_task_is_built(decorator, name, arguments):
    @decorator(llm_conn_id="my_llm", **arguments)
    async def build_prompt():
        return "prompt"

    with pytest.raises(TypeError, match=f"^{re.escape(name)} does not support an async function"):
        build_prompt()
