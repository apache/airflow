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
Chain load: Dag runs made of chains of short tasks, next to many running Dag runs that wait, with the base
checkout's code and then this checkout's.

It measures how soon a task follows the one it depends on: the scheduler's path from a task's success to its
downstream task running. See the "Chain load" section of README.md.
"""

from __future__ import annotations

import json
import os
import time

import pytest

from integration.performance.code_under_test import CodeUnderTest, create_runs, run_airflow
from integration.performance.dags.perf_chains_dag import CHAIN_COUNT, CHAIN_LENGTH, dag as chain_dag
from integration.performance.dags.perf_idle_dag import IDLE_POOL
from integration.performance.dependency_latency import measure_dependency_latency
from integration.performance.harness import DAG_FOLDER, PerformanceHarness
from tests_common.test_utils.integration_setup import print_to_terminal, terminate_processes

CHAIN_DAG_ID = chain_dag.dag_id
# See create_queued_dag_runs.
PAST = "2024-01-01T00:00:00+00:00"


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestChainLoad(PerformanceHarness):
    """Chains of dependent short tasks, in a deployment with many running Dag runs."""

    def test_chain_load(self, code_under_test: CodeUnderTest):
        """
        Run chain Dag runs to the end while idle runs keep the scheduler's examination busy.

        Keep the chains' parallel tasks (runs times chains) under the worker slots: with a backlog of ready
        tasks, a downstream task waits for a slot whatever the scheduler does.
        """
        code = code_under_test
        chain_run_count = int(os.environ.get("PERF_TEST__CHAIN_RUN_COUNT", "8"))
        # Running runs the scheduler examines with the chain runs, a fixed number per loop.
        idle_run_count = int(os.environ.get("PERF_TEST__IDLE_RUN_COUNT", "400"))
        _, _, timeout_seconds = self.read_load_settings()
        print_to_terminal(
            f"{code.name}: {chain_run_count} runs of {CHAIN_DAG_ID} ({CHAIN_COUNT} chains of {CHAIN_LENGTH} "
            f"tasks) next to {idle_run_count} idle runs, timeout {timeout_seconds}s, profile {self.profile}\n"
        )
        run_airflow(code, "pools", "set", IDLE_POOL, "0", "Tasks of the idle runs, which never run")
        runs = create_runs(
            code,
            dag_folder=DAG_FOLDER,
            specs=[
                {
                    "dag_id": dag_id,
                    "run_id_prefix": code.name,
                    "dag_run_count": count,
                    "logical_date_base": PAST,
                }
                for dag_id, count in (("perf_idle_dag", idle_run_count), (CHAIN_DAG_ID, chain_run_count))
            ],
        )
        chain_runs = [run for run in runs if run[0] == CHAIN_DAG_ID]
        processes, started_at = self.start_deployment(code)
        try:
            self.wait_for_runs_to_succeed(chain_runs, processes, timeout_seconds)
            elapsed_seconds = time.monotonic() - started_at
        finally:
            terminate_processes(processes)

        latency = measure_dependency_latency(
            CHAIN_DAG_ID, {task.task_id: task.upstream_task_ids for task in chain_dag.tasks}
        )
        summary = {
            "code": code.name,
            "elapsed_seconds": round(elapsed_seconds),
            **{name: round(value, 2) for name, value in latency.items()},
        }
        # After the processes are stopped, so their shutdown logging does not bury it.
        print_to_terminal(
            f"\n{code.name}: {len(chain_runs)} chain Dag runs finished in {elapsed_seconds:.0f}s\n"
            f"RESULT {json.dumps(summary)}\n"
        )
