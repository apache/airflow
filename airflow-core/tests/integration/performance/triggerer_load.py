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
Measurements of the triggerer for ``test_triggerer.py``: when every deferred task had a triggerer, how late
the tasks resumed after their trigger was due, the triggerers' CPU and memory, and their database statements.

The statements come from ``pg_stat_statements``: the triggerers connect as their own database role, so
their statements are counted apart from the scheduler's and the API server's.
"""

from __future__ import annotations

import statistics
import subprocess
import threading
import time
from datetime import timedelta

from sqlalchemy import text
from sqlalchemy.engine import make_url

from airflow.configuration import conf
from airflow.utils.session import create_session

from integration.performance.poll_usage import sample_tree
from tests_common.test_utils.integration_setup import run_psql

TRIGGERER_DB_ROLE = "perf_triggerer"
# pg_stat_statements lives in this database, which the test cases do not drop.
STATS_DATABASE = "postgres"

UNASSIGNED_DEFERRED_TASKS = text(
    """
    SELECT count(*) FROM task_instance ti LEFT JOIN trigger t ON t.id = ti.trigger_id
    WHERE ti.dag_id = :dag_id
    -- Not deferred yet, or deferred without a triggerer. A resumed task is scheduled again, with a next_method.
    AND ((ti.state IS NULL OR ti.state IN ('scheduled', 'queued')) AND ti.next_method IS NULL
         OR ti.state = 'deferred' AND t.triggerer_id IS NULL)
    """
)


def build_triggerer_env(env: dict[str, str]) -> dict[str, str]:
    """``env`` with the metadata DB reached as the triggerers' own role, which is created if missing."""
    url = make_url(conf.get("database", "sql_alchemy_conn"))
    # Superuser, so the role needs no grants on the tables that each test case creates again.
    run_psql(
        f"DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{TRIGGERER_DB_ROLE}') THEN "
        f"CREATE ROLE {TRIGGERER_DB_ROLE} LOGIN SUPERUSER PASSWORD '{url.password}'; END IF; END $$"
    )
    run_psql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", database=STATS_DATABASE)
    triggerer_url = url.set(username=TRIGGERER_DB_ROLE).render_as_string(hide_password=False)
    return {**env, "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": triggerer_url}


def reset_statement_stats() -> None:
    run_psql("SELECT pg_stat_statements_reset()", database=STATS_DATABASE)


def read_statement_stats(top: int = 5) -> tuple[int, float, list[tuple[int, float, str]]]:
    """The triggerers' statement count, their execution time in seconds, and the ``top`` statements by time."""
    rows = run_psql(
        "SELECT calls, total_exec_time, regexp_replace(left(query, 120), '\\s+', ' ', 'g') "
        "FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid "
        f"WHERE r.rolname = '{TRIGGERER_DB_ROLE}' ORDER BY total_exec_time DESC",
        database=STATS_DATABASE,
    ).splitlines()
    statements = []
    for row in rows:
        calls, exec_ms, query = row.split("|", 2)
        statements.append((int(calls), float(exec_ms) / 1000, query))
    total_calls = sum(calls for calls, _, _ in statements)
    total_seconds = sum(seconds for _, seconds, _ in statements)
    return total_calls, total_seconds, statements[:top]


class TriggererMonitor:
    """
    Sample, once a second, whether every task of ``dag_id`` is deferred with a triggerer, and the CPU and
    memory of the ``triggerers`` process trees.
    """

    def __init__(self, triggerers: dict[str, subprocess.Popen], dag_id: str, started_at: float):
        self._pids = {role: process.pid for role, process in triggerers.items()}
        self._dag_id = dag_id
        self._started_at = started_at
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._poll, daemon=True)
        self.all_assigned_after: float | None = None
        self.cpu_seconds = 0.0
        self.peak_rss_bytes = 0

    def __enter__(self) -> TriggererMonitor:
        self._thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        self._stop.set()
        self._thread.join(timeout=10)

    def _poll(self) -> None:
        while not self._stop.wait(1):
            samples = [sample for pid in self._pids.values() if (sample := sample_tree(pid)) is not None]
            if samples:
                # Cumulative, so the last sample before the processes stop is the total.
                self.cpu_seconds = sum(cpu for cpu, _ in samples)
                self.peak_rss_bytes = max(self.peak_rss_bytes, sum(rss for _, rss in samples))
            if self.all_assigned_after is None:
                with create_session() as session:
                    waiting = session.scalar(UNASSIGNED_DEFERRED_TASKS, {"dag_id": self._dag_id})
                if waiting == 0:
                    self.all_assigned_after = time.monotonic() - self._started_at


def read_fire_to_resume_seconds(
    dag_id: str, fire_after_seconds: int, fire_window_seconds: int
) -> list[float]:
    """
    For each task of ``dag_id``: how long after its trigger was due the triggerer resumed the task.

    ``wait_<i>`` of ``N`` tasks is due ``fire_after_seconds + fire_window_seconds * i / N`` after its run
    started, as ``perf_trigger_dags.fire_time`` renders it.
    """
    with create_session() as session:
        rows = session.execute(
            text(
                # The triggerer sets scheduled_dttm when it hands the event to the task.
                "SELECT ti.task_id, ti.scheduled_dttm, dr.start_date FROM task_instance ti "
                "JOIN dag_run dr ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id WHERE ti.dag_id = :dag_id"
            ),
            {"dag_id": dag_id},
        ).all()
    task_count = len({task_id for task_id, _, _ in rows})
    latencies = []
    for task_id, resumed_at, run_started_at in rows:
        index = int(task_id.rsplit("_", 1)[1])
        due = run_started_at + timedelta(
            seconds=fire_after_seconds + fire_window_seconds * index / task_count
        )
        latencies.append((resumed_at - due).total_seconds())
    return latencies


def read_trigger_outcomes() -> tuple[dict[str, int], int]:
    """The deadline callbacks by state, and the number of asset events."""
    with create_session() as session:
        callbacks: dict[str, int] = {
            state: count
            for state, count in session.execute(text("SELECT state, count(*) FROM callback GROUP BY state"))
        }
        asset_events = session.scalar(text("SELECT count(*) FROM asset_event"))
    return callbacks, asset_events


def format_percentiles(values: list[float]) -> str:
    if len(values) < 2:
        return "-"
    percentiles = statistics.quantiles(values, n=100)
    return f"p50 {percentiles[49]:.1f}s, p95 {percentiles[94]:.1f}s, max {max(values):.1f}s"
