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
Triggerer load: thousands of deferred tasks firing over a window, Dag runs that miss a deadline and asset
watchers, on real triggerer processes, with the base checkout's code and then this checkout's. See README.md.
"""

from __future__ import annotations

import os
import shutil
import time

import pytest

from integration.performance.code_under_test import CodeUnderTest, create_runs
from integration.performance.harness import TEST_DIR, PerformanceHarness
from integration.performance.trigger_dags.perf_trigger_dags import WATCHED_FILE_DIR, WATCHER_COUNT
from integration.performance.triggerer_load import (
    TriggererMonitor,
    build_triggerer_env,
    format_percentiles,
    read_fire_to_resume_seconds,
    read_statement_stats,
    read_trigger_outcomes,
    reset_statement_stats,
)
from tests_common.test_utils.integration_setup import print_to_terminal, terminate_processes

TRIGGER_DAG_FOLDER = os.path.join(TEST_DIR, "trigger_dags")


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestTriggererPerformance(PerformanceHarness):
    """The triggerer under deferred tasks, deadline callbacks and asset watchers."""

    dag_folder = TRIGGER_DAG_FOLDER
    # Class-level, like the profile: it sizes the database connections before the database is created.
    triggerer_count = int(os.environ.get("PERF_TEST__TRIGGERER_COUNT", "1"))
    postgres_preload_libraries = ("pg_stat_statements",)

    @classmethod
    def setup_class(cls):
        super().setup_class()
        # The load decides how many triggers run, not the default capacity of 1000 per triggerer.
        os.environ["AIRFLOW__TRIGGERER__CAPACITY"] = "100000"

    def test_triggerer_load(self, code_under_test: CodeUnderTest):
        """Run the triggerer load with the base code and then this checkout's."""
        code = code_under_test
        dag_run_count = int(os.environ.get("PERF_TEST__DAG_RUN_COUNT", "40"))  # 50 deferred tasks each
        # Runs of the 400-task perf_deadline_dag; each runs one deadline callback in the triggerer.
        deadline_dag_run_count = int(os.environ.get("PERF_TEST__DEADLINE_DAG_RUN_COUNT", "20"))
        # The tasks' triggers are due from fire_after_seconds after their run started, spread evenly over
        # the next fire_window_seconds.
        fire_after_seconds = int(os.environ.get("PERF_TEST__FIRE_AFTER_SECONDS", "60"))
        fire_window_seconds = int(os.environ.get("PERF_TEST__FIRE_WINDOW_SECONDS", "120"))
        timeout_seconds = int(os.environ.get("PERF_TEST__TIMEOUT_SECONDS", "3600"))
        print_to_terminal(
            f"{code.name}: {dag_run_count} runs of perf_trigger_dag, {deadline_dag_run_count} runs of "
            f"perf_deadline_dag, {WATCHER_COUNT} asset watchers, {self.triggerer_count} triggerers, triggers "
            f"due from {fire_after_seconds}s over {fire_window_seconds}s, timeout {timeout_seconds}s\n"
        )
        # Every watcher fires once, as soon as it starts.
        shutil.rmtree(WATCHED_FILE_DIR, ignore_errors=True)
        os.makedirs(WATCHED_FILE_DIR)
        for index in range(WATCHER_COUNT):
            open(os.path.join(WATCHED_FILE_DIR, str(index)), "w").close()

        run_conf = {"fire_after_seconds": fire_after_seconds, "fire_window_seconds": fire_window_seconds}
        runs = create_runs(
            code,
            dag_folder=self.dag_folder,
            specs=[
                {
                    "dag_id": dag_id,
                    "run_id_prefix": code.name,
                    "dag_run_count": count,
                    "run_conf": run_conf,
                }
                for dag_id, count in (
                    ("perf_trigger_dag", dag_run_count),
                    ("perf_deadline_dag", deadline_dag_run_count),
                )
            ],
        )
        triggerer_env = build_triggerer_env(code.env)
        reset_statement_stats()
        processes, started_at = self.start_deployment(code, triggerer_env=triggerer_env)
        triggerers = {role: process for role, process in processes.items() if role.startswith("triggerer_")}
        try:
            with TriggererMonitor(triggerers, "perf_trigger_dag", started_at) as monitor:
                self.wait_for_runs_to_succeed(runs, processes, timeout_seconds)
                elapsed_seconds = time.monotonic() - started_at
        finally:
            terminate_processes(processes)
        statement_count, statement_seconds, top_statements = read_statement_stats()
        latencies = read_fire_to_resume_seconds("perf_trigger_dag", fire_after_seconds, fire_window_seconds)
        callbacks, asset_events = read_trigger_outcomes()
        assigned_after = (
            "never" if monitor.all_assigned_after is None else f"{monitor.all_assigned_after:.0f}s"
        )
        slowest = "\n".join(
            f"    {seconds:7.2f}s {calls:7d}x  {query}" for calls, seconds, query in top_statements
        )
        # After the processes are stopped, so their shutdown logging does not bury it.
        print_to_terminal(
            f"\n{code.name}: {len(runs)} Dag runs finished in {elapsed_seconds:.0f}s\n"
            f"  every deferred task had a triggerer after {assigned_after}\n"
            f"  task resumed after its trigger was due: {format_percentiles(latencies)} ({len(latencies)} tasks)\n"
            f"  triggerers: {monitor.cpu_seconds:.0f}s CPU, peak RSS {monitor.peak_rss_bytes / 2**20:.0f} MiB\n"
            f"  triggerer database: {statement_count} statements, {statement_seconds:.1f}s executing; slowest:\n"
            f"{slowest}\n"
            f"  deadline callbacks by state: {callbacks}, asset events: {asset_events}\n"
        )
