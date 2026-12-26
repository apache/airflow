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
"""Load the example Dag files the way the Dag processor does, on every supported Airflow version."""

from __future__ import annotations

from pathlib import Path

import pytest

from airflow.providers.common.ai import example_dags
from airflow.providers.common.ai.workspaces.git import GitWorkspaceBackend

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_2_PLUS

if AIRFLOW_V_3_2_PLUS:
    from airflow.dag_processing.dagbag import DagBag
else:  # back-compat for Airflow < 3.2
    from airflow.models.dagbag import DagBag  # type: ignore[no-redef, attr-defined]

EXAMPLE_DAGS_DIR = Path(example_dags.__file__).parent


# The core example-Dag test runs only against main, so the provider's compatibility runs
# (Airflow 2.11 and up) are the only place a Dag file that fails on an older version shows up.
@pytest.mark.parametrize("name", ["example_langchain_10k", "example_llamaindex_10k"])
def test_example_dag_file_loads(name):
    with conf_vars({("core", "load_examples"): "False"}):
        dagbag = DagBag(dag_folder=str(EXAMPLE_DAGS_DIR / f"{name}.py"))

    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == [f"{name}_analysis", f"{name}_index"]
    # The human steps need the HITL operators of Airflow 3.1+, and are left out before it.
    human_steps = {"analyst_input", "review_report"}
    expected = human_steps if AIRFLOW_V_3_1_PLUS else set()
    assert human_steps & set(dagbag.dags[f"{name}_analysis"].task_ids) == expected


def test_sandbox_example_dag_file_loads():
    with conf_vars({("core", "load_examples"): "False"}):
        dagbag = DagBag(dag_folder=str(EXAMPLE_DAGS_DIR / "example_sandbox_toolset.py"))

    assert dagbag.import_errors == {}
    # The investigation, attach and Modal Dags depend on optional packages and are left out without them.
    always_defined = {
        "example_sandbox_agent_local",
        "example_sandbox_task_artifact",
        "example_sandbox_agent_export",
        "example_sandbox_agent_opensandbox",
        "example_sandbox_spec_env_template",
        "example_sandbox_spec_callable",
        "example_sandbox_spec_callable_credential",
    }
    assert always_defined <= set(dagbag.dag_ids)


def test_sandbox_example_runs_the_harness_container_without_network():
    # Skipped in the test, not for the module: the other examples do not need the harness.
    docker_container = pytest.importorskip("pydantic_ai_harness.docker_container")
    with conf_vars({("core", "load_examples"): "False"}):
        dagbag = DagBag(dag_folder=str(EXAMPLE_DAGS_DIR / "example_sandbox_toolset.py"))

    assert dagbag.import_errors == {}
    task = dagbag.dags["example_sandbox_harness_docker"].get_task("run_script")
    (container,) = [item for item in task.capabilities if isinstance(item, docker_container.DockerContainer)]
    assert container.allow_internet_access is False


def test_http_toolset_example_dag_file_loads():
    with conf_vars({("core", "load_examples"): "False"}):
        dagbag = DagBag(dag_folder=str(EXAMPLE_DAGS_DIR / "example_http_toolset.py"))

    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == ["example_http_toolset"]


def test_git_memory_example_keeps_its_notes_in_a_git_repository():
    # Skipped in the test, not for the module: the other examples do not need the harness.
    memory = pytest.importorskip("pydantic_ai_harness.memory")
    if not AIRFLOW_V_3_0_PLUS:
        pytest.skip("The example Dags have no start_date, which Airflow 2 requires")
    with conf_vars({("core", "load_examples"): "False"}):
        dagbag = DagBag(dag_folder=str(EXAMPLE_DAGS_DIR / "example_agent_memory.py"))

    assert dagbag.import_errors == {}
    task = dagbag.dags["example_agent_memory_git"].get_task("triage_failures")
    (capability,) = [item for item in task.capabilities if isinstance(item, memory.Memory)]
    assert isinstance(capability.store.workspace, GitWorkspaceBackend)
