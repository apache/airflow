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
Many running task instances that heartbeat: seeding them, their tokens, the senders, and the timeout check.

The rows are seeded with plain SQL built from the live column list, so it works on the schema of either side
of the comparison without importing its models.
"""

from __future__ import annotations

import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from airflow.api_fastapi.auth.tokens import JWTGenerator, get_signing_args
from airflow.configuration import conf

from integration.performance.code_under_test import CodeUnderTest, run_with_code
from integration.performance.db_stats import run_sql
from tests_common.test_utils.integration_setup import API_SERVER_PORT, start_process

HEARTBEAT_LOAD_SCRIPT = Path(__file__).resolve().parent / "heartbeat_load.py"
RUNNING_TASKS_DB_SCRIPT = Path(__file__).resolve().parent / "running_tasks_db.py"
# What the seeded task instances claim to run on; the heartbeat's fast path matches on both.
SEEDED_HOSTNAME = "perf-running-task"
SEEDED_PID = 1
# Their own pool: in the default pool, thousands of RUNNING rows would leave no slot for the regular load.
SEEDED_POOL = "perf_running_tasks"


def seed_task_instances(*, dag_id: str, run_id: str, running_count: int, finished_count: int) -> list[str]:
    """
    Copy the task instance of ``run_id`` into ``running_count`` RUNNING and ``finished_count`` SUCCESS ones.

    Returns the ids of the running ones. They have no ``queued_by_job_id``, so the scheduler neither adopts
    nor resets them, and they stay RUNNING as long as they heartbeat. They are in the ``SEEDED_POOL`` pool,
    which the caller creates.
    """
    columns = [
        row[0]
        for row in run_sql(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = 'task_instance' ORDER BY ordinal_position"
        )
    ]
    # map_index is an ORM synonym of region_index on newer schemas.
    index_column = "region_index" if "region_index" in columns else "map_index"

    def copy_rows(*, state: str, first_map_index: int, count: int, finished: bool) -> None:
        if not count:
            return
        overrides = {
            "id": "gen_random_uuid()",
            index_column: "g",
            "state": f"'{state}'",
            "hostname": f"'{SEEDED_HOSTNAME}'",
            "pool": f"'{SEEDED_POOL}'",
            "pid": str(SEEDED_PID),
            "try_number": "1",
            "start_date": "now()",
            "end_date": "now()" if finished else "NULL",
            "last_heartbeat_at": "now()",
            "queued_by_job_id": "NULL",
        }
        column_list = ", ".join(f'"{column}"' for column in columns)
        select_list = ", ".join(overrides.get(column, f't."{column}"') for column in columns)
        run_sql(
            f"INSERT INTO task_instance ({column_list}) "
            f"SELECT {select_list} FROM task_instance t, generate_series(CAST(:first AS integer), CAST(:last AS integer)) AS g "
            f'WHERE t.dag_id = :dag_id AND t.run_id = :run_id AND t."{index_column}" = -1',
            first=first_map_index,
            last=first_map_index + count - 1,
            dag_id=dag_id,
            run_id=run_id,
        )

    copy_rows(state="running", first_map_index=0, count=running_count, finished=False)
    copy_rows(state="success", first_map_index=running_count, count=finished_count, finished=True)
    # The template row stays behind with no state, like a task that has not started.
    run_sql("VACUUM ANALYZE task_instance")
    return [
        str(row[0])
        for row in run_sql(
            "SELECT id FROM task_instance WHERE dag_id = :dag_id AND run_id = :run_id AND state = 'running'",
            dag_id=dag_id,
            run_id=run_id,
        )
    ]


def mint_tokens(ti_ids: list[str], *, valid_for: int) -> list[str]:
    """One Execution API token per task instance, signed like the scheduler signs them."""
    generator = JWTGenerator(
        valid_for=valid_for,
        audience=conf.get_mandatory_list_value("execution_api", "jwt_audience")[0],
        issuer=conf.get("api_auth", "jwt_issuer", fallback=None),
        **get_signing_args(make_secret_key_if_needed=False),
    )
    return [generator.generate(extras={"sub": ti_id}) for ti_id in ti_ids]


@dataclass
class HeartbeatResult:
    sent: int
    succeeded: int
    statuses: dict[str, int]
    achieved_rate: float
    p50_ms: float
    p99_ms: float

    def format(self) -> str:
        return (
            f"{self.sent} heartbeats at {self.achieved_rate:.0f}/s, p50 {self.p50_ms:.1f} ms, "
            f"p99 {self.p99_ms:.1f} ms, statuses {self.statuses}"
        )


class HeartbeatLoad:
    """
    Heartbeats for ``ti_ids`` at ``rate`` per second, split over ``process_count`` sender processes.

    With ``duration`` 0 the senders run until :meth:`stop`; otherwise :meth:`wait` returns after it.
    """

    def __init__(
        self,
        ti_ids: list[str],
        tokens: list[str],
        *,
        rate: float,
        process_count: int,
        duration: float = 0,
        env: dict[str, str] | None = None,
    ):
        self._work_dir = tempfile.TemporaryDirectory(prefix="perf-heartbeats-")
        self._duration = duration
        self._outputs: list[str] = []
        self._processes: list[subprocess.Popen] = []
        targets = list(zip(ti_ids, tokens))
        for index in range(process_count):
            targets_path = os.path.join(self._work_dir.name, f"targets-{index}.txt")
            with open(targets_path, "w") as targets_file:
                targets_file.writelines(
                    f"{ti_id} {token}\n" for ti_id, token in targets[index::process_count]
                )
            out_path = os.path.join(self._work_dir.name, f"result-{index}.json")
            self._outputs.append(out_path)
            command = [
                sys.executable,
                str(HEARTBEAT_LOAD_SCRIPT),
                "--url",
                f"http://localhost:{API_SERVER_PORT}",
                "--targets",
                targets_path,
                "--rate",
                str(rate / process_count),
                "--duration",
                str(duration),
                "--hostname",
                SEEDED_HOSTNAME,
                "--pid",
                str(SEEDED_PID),
                "--out",
                out_path,
            ]
            self._processes.append(start_process(command, env))

    def stop(self) -> HeartbeatResult:
        for process in self._processes:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
        return self.wait()

    def wait(self) -> HeartbeatResult:
        # Room for the senders' startup and their 10 s grace for the last answers. With duration 0 (stop()),
        # SIGTERM is already sent, so only that room is left.
        timeout = self._duration + 120
        for index, process in enumerate(self._processes):
            returncode = process.wait(timeout=timeout)
            if returncode:
                raise RuntimeError(f"Heartbeat sender {index} exited with code {returncode}")
        sent = 0
        sending_seconds = 0.0
        statuses: dict[str, int] = {}
        latencies: list[float] = []
        for out_path in self._outputs:
            with open(out_path) as out:
                result = json.load(out)
            sent += result["sent"]
            sending_seconds = max(sending_seconds, result["sending_seconds"])
            for status, count in result["statuses"].items():
                statuses[status] = statuses.get(status, 0) + count
            latencies += result["latencies_ms"]
        self._work_dir.cleanup()
        percentiles = statistics.quantiles(latencies, n=100) if len(latencies) > 1 else [0.0] * 99
        return HeartbeatResult(
            sent=sent,
            succeeded=statuses.get("204", 0),
            statuses=statuses,
            achieved_rate=sent / sending_seconds if sending_seconds else 0.0,
            p50_ms=percentiles[49],
            p99_ms=percentiles[98],
        )


def time_heartbeat_timeout_check(code: CodeUnderTest, repeats: int = 20) -> list[float]:
    """Durations, in milliseconds, of the scheduler's heartbeat-timeout query with the code of ``code``."""
    return run_with_code(
        code, RUNNING_TASKS_DB_SCRIPT, "time-heartbeat-timeout-check", "--repeats", str(repeats)
    )
