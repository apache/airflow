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
"""``example_agent_memory``: the example Dags that give an agent memory that outlives the run."""

from __future__ import annotations

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

# The example builds its Dags only when pydantic-ai-harness is installed.
pytest.importorskip("pydantic_ai_harness")

# The example Dags have no start_date, which Airflow 2 requires, so importing the module fails there.
if not AIRFLOW_V_3_0_PLUS:
    pytest.skip("The example Dags need Airflow >= 3.0", allow_module_level=True)

from airflow.providers.common.ai.example_dags import example_agent_memory as example


def test_the_git_example_is_a_dag_with_the_task_that_keeps_memory_in_git():
    dag = example.example_agent_memory_git()

    assert dag.dag_id == "example_agent_memory_git"
    assert dag.task_ids == ["triage_failures"]
