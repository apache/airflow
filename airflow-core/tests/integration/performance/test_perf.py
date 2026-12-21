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
Scheduler load: a backlog of fan-out Dag runs, and how long the deployment takes to finish it, with the
base checkout's code and then this checkout's. See README.md.
"""

from __future__ import annotations

import time

import pytest

from integration.performance.code_under_test import CodeUnderTest, create_runs
from integration.performance.harness import DAG_FOLDER, PerformanceHarness
from tests_common.test_utils.integration_setup import print_to_terminal, terminate_processes


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestPerformance(PerformanceHarness):
    """The fan-out Dag under full load."""

    def test_scheduler_load(self, code_under_test: CodeUnderTest):
        """Run many Dag runs of the fan-out Dag at once, with the base code and then this checkout's."""
        code = code_under_test
        dag_run_count, mapped_task_count, timeout_seconds = self.read_load_settings()
        print_to_terminal(
            f"{code.name}: {dag_run_count} runs of perf_dag, {mapped_task_count} mapped instances per stage, "
            f"timeout {timeout_seconds}s, profile {self.profile}\n"
        )
        # Created before any process exists, so every test case starts from the same rows, all
        # eligible at once, and CLI triggering cannot cap the live runs at its own rate. This is the
        # scheduler under full load, not a production trickle.
        runs = create_runs(
            code,
            dag_folder=DAG_FOLDER,
            specs=[
                {
                    "dag_id": "perf_dag",
                    # Run ids carry the test case name.
                    "run_id_prefix": code.name,
                    "dag_run_count": dag_run_count,
                    "run_conf": {"mapped_task_count": mapped_task_count},
                }
            ],
        )
        processes, started_at = self.start_deployment(code)
        try:
            self.wait_for_runs_to_succeed(runs, processes, timeout_seconds)
            elapsed_seconds = time.monotonic() - started_at
        finally:
            terminate_processes(processes)
        # After the processes are stopped, so their shutdown logging does not bury it.
        print_to_terminal(f"\n{code.name}: {len(runs)} Dag runs finished in {elapsed_seconds:.0f}s\n")
