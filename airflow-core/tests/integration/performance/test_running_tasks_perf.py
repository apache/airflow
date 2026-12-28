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
Running task load: many running tasks that heartbeat, what that costs the metadata database, and the
regular load next to them, with the base checkout's code and then this checkout's.

It guards the write path of a running task: the heartbeat endpoint, the columns it writes and the indexes on
them, and the scheduler's heartbeat-timeout check that scans the running rows. See the "Running task load"
section of README.md.
"""

from __future__ import annotations

import json
import os
import statistics
import time

import pytest

from integration.performance.code_under_test import CodeUnderTest, create_runs, run_airflow
from integration.performance.db_stats import TableStats, run_sql
from integration.performance.harness import DAG_FOLDER, PerformanceHarness
from integration.performance.running_tasks import (
    SEEDED_POOL,
    HeartbeatLoad,
    mint_tokens,
    seed_task_instances,
    time_heartbeat_timeout_check,
)
from tests_common.test_utils.integration_setup import print_to_terminal, terminate_processes


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestRunningTaskLoad(PerformanceHarness):
    """Seeded running task instances that heartbeat through the Execution API."""

    def test_running_task_load(self, code_under_test: CodeUnderTest):
        """
        Heartbeats of many running tasks, then the regular perf_dag load while they continue.

        Phase 1 sends heartbeats alone and reads what they cost Postgres: HOT updates, WAL, index growth.
        Then the scheduler's heartbeat-timeout check is timed. Phase 2 unpauses perf_dag and measures how
        long its runs take with the heartbeats still going, and the heartbeat latency meanwhile.
        """
        code = code_under_test
        running_count = int(os.environ.get("PERF_TEST__RUNNING_TASK_COUNT", "20000"))
        finished_count = int(os.environ.get("PERF_TEST__FINISHED_TASK_COUNT", "0"))
        rate = float(os.environ.get("PERF_TEST__HEARTBEAT_RATE", "500"))  # per second, all senders
        # Lower: the perf_dag tasks share the API server and the CPUs with the senders.
        rate_with_load = float(os.environ.get("PERF_TEST__HEARTBEAT_RATE_WITH_LOAD", "200"))
        window_seconds = int(os.environ.get("PERF_TEST__HEARTBEAT_SECONDS", "120"))  # phase 1, measured
        sender_count = int(os.environ.get("PERF_TEST__HEARTBEAT_SENDERS", "4"))
        dag_run_count, mapped_task_count, timeout_seconds = self.read_load_settings()
        warm_up_seconds = max(15.0, running_count / rate)
        # Postgres' default checkpoint_timeout: a timed checkpoint inside the window adds full page images to
        # its WAL (see the CHECKPOINT below).
        if warm_up_seconds + window_seconds >= 300:
            pytest.fail(
                f"Warm-up ({warm_up_seconds:.0f}s, PERF_TEST__RUNNING_TASK_COUNT / PERF_TEST__HEARTBEAT_RATE) "
                f"plus PERF_TEST__HEARTBEAT_SECONDS ({window_seconds}s) must stay under 300s"
            )
        print_to_terminal(
            f"{code.name}: {running_count} running and {finished_count} finished task instances, "
            f"{rate:.0f} heartbeats/s for {window_seconds}s, then {dag_run_count} runs of perf_dag "
            f"({mapped_task_count} mapped instances per stage) with {rate_with_load:.0f} heartbeats/s, "
            f"profile {self.profile}\n"
        )

        seeded_runs = create_runs(
            code,
            dag_folder=DAG_FOLDER,
            specs=[
                # Paused: the scheduler never examines it.
                {
                    "dag_id": "perf_running_tasks_dag",
                    "run_id_prefix": code.name,
                    "dag_run_count": 1,
                    "unpause": False,
                },
                # Paused until phase 2.
                {
                    "dag_id": "perf_dag",
                    "run_id_prefix": code.name,
                    "dag_run_count": dag_run_count,
                    "run_conf": {"mapped_task_count": mapped_task_count},
                    "unpause": False,
                },
            ],
        )
        [(seeded_dag_id, seeded_run_id)] = [run for run in seeded_runs if run[0] == "perf_running_tasks_dag"]
        perf_runs = [run for run in seeded_runs if run[0] == "perf_dag"]
        run_airflow(code, "pools", "set", SEEDED_POOL, str(running_count), "Seeded heartbeat task instances")
        ti_ids = seed_task_instances(
            dag_id=seeded_dag_id,
            run_id=seeded_run_id,
            running_count=running_count,
            finished_count=finished_count,
        )
        tokens = mint_tokens(ti_ids, valid_for=timeout_seconds + 3600)

        def send(duration: float, heartbeat_rate: float = rate) -> HeartbeatLoad:
            return HeartbeatLoad(
                ti_ids, tokens, rate=heartbeat_rate, process_count=sender_count, duration=duration
            )

        processes, _ = self.start_deployment(code)
        try:
            # After a checkpoint, the first write to each page puts a full page image in WAL. Checkpoint now so
            # the warm-up takes those writes and the next timed checkpoint (every 5 minutes by default) falls
            # after the window, since warm-up and window stay under 5 minutes (checked above).
            run_sql("CHECKPOINT")
            # Warm-up: connection pools, plan caches and the first heartbeat of every row.
            send(warm_up_seconds).wait()
            # Postgres publishes the other backends' counters with a delay of up to a second.
            time.sleep(2)
            before = TableStats.capture("task_instance")
            phase_1 = send(window_seconds).wait()
            # An overloaded API server makes every number below meaningless; stop before phase 2.
            assert phase_1.succeeded >= 0.99 * phase_1.sent, (
                f"phase 1: the API server did not keep up, lower PERF_TEST__HEARTBEAT_RATE: {phase_1.format()}"
            )
            time.sleep(2)
            after = TableStats.capture("task_instance")
            table = before.compare(after, operations=phase_1.succeeded)
            timeout_check_ms = statistics.median(time_heartbeat_timeout_check(code))
            # Now, so a failure in phase 2 does not lose them.
            print_to_terminal(
                f"\n{code.name}, phase 1: {phase_1.format()}\n"
                f"{code.name}, task_instance: {table}\n"
                f"{code.name}, heartbeat-timeout check: median {timeout_check_ms:.1f} ms\n"
            )

            run_sql("UPDATE dag SET is_paused = false WHERE dag_id = 'perf_dag'")
            phase_2_load = send(0, rate_with_load)
            phase_2_started_at = time.monotonic()
            try:
                self.wait_for_runs_to_succeed(perf_runs, processes, timeout_seconds)
                perf_dag_seconds = time.monotonic() - phase_2_started_at
            finally:
                phase_2 = phase_2_load.stop()
        finally:
            terminate_processes(processes)

        summary = {
            "code": code.name,
            "hot_percent": round(table["hot_percent"], 1),
            "wal_mb_per_1000_heartbeats": round(table["wal_mb_per_1000_operations"], 3),
            "index_growth_mb": round(table["index_growth_mb"], 1),
            "heartbeat_rate": round(phase_1.achieved_rate),
            "heartbeat_p50_ms": round(phase_1.p50_ms, 1),
            "heartbeat_p99_ms": round(phase_1.p99_ms, 1),
            "timeout_check_ms": round(timeout_check_ms, 1),
            "perf_dag_seconds": round(perf_dag_seconds),
            "heartbeat_p50_ms_with_perf_dag": round(phase_2.p50_ms, 1),
            "heartbeat_p99_ms_with_perf_dag": round(phase_2.p99_ms, 1),
        }
        # Before the check below, so an overloaded phase 2 still reports how long perf_dag took.
        print_to_terminal(f"\n{code.name}, phase 2: {phase_2.format()}\nRESULT {json.dumps(summary)}\n")
        assert phase_2.succeeded >= 0.99 * phase_2.sent, (
            "phase 2: the API server did not keep up with the heartbeats and perf_dag, lower "
            f"PERF_TEST__HEARTBEAT_RATE_WITH_LOAD: {phase_2.format()}"
        )
