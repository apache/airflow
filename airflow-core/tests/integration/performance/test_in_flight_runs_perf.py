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
In-flight Dag run load: a backlog of fan-out Dag runs next to many Dag runs whose task instances are all
in flight, with the base checkout's code and then this checkout's.

It measures what examining a Dag run that cannot progress costs the scheduler. See the "In-flight Dag run
load" section of README.md.
"""

from __future__ import annotations

import os
import time

import pytest
from sqlalchemy.engine import make_url

from airflow.configuration import conf

from integration.performance.code_under_test import CodeUnderTest, create_runs
from integration.performance.dags.perf_in_flight_dag import TASK_COUNT as IN_FLIGHT_TASK_COUNT
from integration.performance.harness import DAG_FOLDER, PerformanceHarness
from tests_common.test_utils.integration_setup import print_to_terminal, run_psql, terminate_processes

IN_FLIGHT_DAG_ID = "perf_in_flight_dag"


def set_runs_in_flight(dag_id: str) -> None:
    """Start every Dag run of ``dag_id`` and defer all their task instances, with no trigger behind them."""
    # Plain SQL on columns both sides have. Nothing moves the task instances afterwards: without a trigger
    # nor a trigger timeout, a deferred task instance waits for a triggerer that this deployment does not run.
    database = make_url(conf.get("database", "sql_alchemy_conn")).database
    if not database:
        raise RuntimeError("[database] sql_alchemy_conn names no database")
    run_psql(
        # create_runs spaces the logical dates one second apart from now. The scheduler does not examine a
        # run whose logical date is in the future, and such a run keeps its turn: a day back, every run is
        # examined.
        f"UPDATE dag_run SET state = 'running', start_date = now(), "
        f"logical_date = logical_date - interval '1 day' WHERE dag_id = '{dag_id}'; "
        f"UPDATE task_instance SET state = 'deferred' WHERE dag_id = '{dag_id}';",
        database=database,
    )


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestInFlightRunLoad(PerformanceHarness):
    """The fan-out Dag next to many running Dag runs that cannot progress."""

    def test_in_flight_run_load(self, code_under_test: CodeUnderTest):
        """
        Run the perf_dag backlog while many runs of perf_in_flight_dag have all their task instances deferred.

        The scheduler examines the running Dag runs in turns, a few per loop, so the in-flight runs take
        turns that the perf_dag runs wait for, and each of their examinations costs a loop.
        """
        code = code_under_test
        in_flight_run_count = int(os.environ.get("PERF_TEST__IN_FLIGHT_RUN_COUNT", "1000"))
        dag_run_count, mapped_task_count, timeout_seconds = self.read_load_settings()
        print_to_terminal(
            f"{code.name}: {dag_run_count} runs of perf_dag, {mapped_task_count} mapped instances per stage, "
            f"next to {in_flight_run_count} in-flight runs of {IN_FLIGHT_TASK_COUNT} deferred task instances, "
            f"timeout {timeout_seconds}s, profile {self.profile}\n"
        )
        runs = create_runs(
            code,
            dag_folder=DAG_FOLDER,
            specs=[
                {
                    "dag_id": IN_FLIGHT_DAG_ID,
                    "run_id_prefix": code.name,
                    "dag_run_count": in_flight_run_count,
                },
                {
                    "dag_id": "perf_dag",
                    "run_id_prefix": code.name,
                    "dag_run_count": dag_run_count,
                    "run_conf": {"mapped_task_count": mapped_task_count},
                },
            ],
        )
        perf_runs = [run for run in runs if run[0] == "perf_dag"]
        set_runs_in_flight(IN_FLIGHT_DAG_ID)
        processes, started_at = self.start_deployment(code)
        try:
            # The in-flight runs never finish: only the perf_dag runs are waited for.
            self.wait_for_runs_to_succeed(perf_runs, processes, timeout_seconds)
            elapsed_seconds = time.monotonic() - started_at
        finally:
            terminate_processes(processes)
        print_to_terminal(
            f"\n{code.name}: {len(perf_runs)} perf_dag runs finished in {elapsed_seconds:.0f}s "
            f"next to {in_flight_run_count} in-flight runs\n"
        )
