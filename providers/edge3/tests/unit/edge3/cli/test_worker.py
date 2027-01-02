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

import contextlib
import importlib
import json
import logging
import os
import signal
import stat
import subprocess
import sys
import tempfile
from asyncio import (
    Event,
    Task,
    Timeout,
    create_task,
    current_task,
    gather,
    get_running_loop,
    sleep,
    timeout,
    wait_for,
)
from datetime import datetime
from io import StringIO
from multiprocessing import Process
from pathlib import Path
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import call, patch
from uuid import uuid4

import anyio
import pytest
import pytest_asyncio
import time_machine
from aiohttp import ClientConnectionError, ClientOSError, ClientResponseError, RequestInfo
from yarl import URL

from airflow.cli import cli_parser
from airflow.executors.executor_utils import ExecutorName
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.edge3.cli import edge_command
from airflow.providers.edge3.cli.api_client import get_client_timeout
from airflow.providers.edge3.cli.dataclasses import Job, JobReport, MaintenanceMarker, WorkerStatus
from airflow.providers.edge3.cli.signalling import SIG_STATUS
from airflow.providers.edge3.cli.worker import EdgeWorker
from airflow.providers.edge3.models.edge_worker import (
    EdgeWorkerModel,
    EdgeWorkerState,
    EdgeWorkerVersionException,
)
from airflow.providers.edge3.models.types import EXECUTE_CALLBACK_TAG, TEST_CONNECTION_TAG
from airflow.providers.edge3.worker_api.datamodels import (
    EdgeJobFetched,
    WorkerRegistrationReturn,
    WorkerSetStateReturn,
)
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from airflow.executors.workloads import ExecuteCallback

if AIRFLOW_V_3_3_PLUS:
    from airflow.executors.workloads import ExecuteCallback, TestConnection as ConnectionTestWorkload

pytest.importorskip("pydantic", minversion="2.0.0")
pytestmark = [pytest.mark.asyncio]


MOCK_COMMAND = {
    "token": "mock",
    "ti": {
        "id": "4d828a62-a417-4936-a7a6-2b3fabacecab",
        "task_id": "mock",
        "dag_id": "mock",
        "run_id": "mock",
        "try_number": 1,
        "dag_version_id": "01234567-89ab-cdef-0123-456789abcdef",
        "pool_slots": 1,
        "queue": "default",
        "priority_weight": 1,
        "start_date": "2023-01-01T00:00:00+00:00",
        "map_index": -1,
    },
    "dag_rel_path": "mock.py",
    "log_path": "mock.log",
    "bundle_info": {"name": "hello", "version": "abc"},
    "type": "ExecuteTask",
}

MOCK_CALLBACK_COMMAND = {
    "token": "mock",
    "callback": {
        "id": "12345678-1234-5678-1234-567812345678",
        "fetch_method": "import_path",
        "data": {
            "path": "builtins.dict",
            "kwargs": {"a": 1, "b": 2, "c": 3},
        },
    },
    "dag_rel_path": "test.py",
    "log_path": "test.log",
    "bundle_info": {"name": "test_bundle", "version": "1.0"},
    "type": "ExecuteCallback",
}

MOCK_TEST_CONNECTION_COMMAND = {
    "token": "mock",
    "connection_test_id": "12345678-1234-5678-1234-567812345678",
    "connection_id": "test_conn",
    "timeout": 60,
    "type": "TestConnection",
}


class _MockProcess(Process):
    def __init__(self, returncode=None, *, is_alive=False):
        self.generated_returncode = returncode
        self._is_alive = is_alive

    def poll(self):
        pass

    @property
    def returncode(self):
        return self.generated_returncode

    @property
    def exitcode(self):
        return self.generated_returncode

    def is_alive(self):
        return self._is_alive

    def terminate(self):
        self._is_alive = False

    def kill(self):
        self._is_alive = False

    def join(self, timeout=None):
        pass


class _MockPopen(subprocess.Popen):
    def __init__(self, returncode: int | None = None, pid: int = 1234):
        self.returncode = returncode
        self.pid = pid

    def poll(self):
        return self.returncode


async def _yield_control():
    await sleep(0)


class TestEdgeWorker:
    @pytest.fixture(autouse=True)
    def setup_parser(self):
        if AIRFLOW_V_3_2_PLUS:
            importlib.reload(cli_parser)
            self.parser = cli_parser.get_parser()
        else:
            with patch(
                "airflow.executors.executor_loader.ExecutorLoader.get_executor_names", autospec=True
            ) as mock_get_executor_names:
                mock_get_executor_names.return_value = [
                    ExecutorName("airflow.providers.edge3.executors.EdgeExecutor")
                ]
                importlib.reload(cli_parser)
                self.parser = cli_parser.get_parser()

    @pytest.fixture
    def cli_worker_with_team(self, tmp_path: Path) -> EdgeWorker:
        test_worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8, team_name="team_a")
        return test_worker

    @pytest.fixture
    def mock_joblist(self, tmp_path: Path) -> list[Job]:
        logfile = tmp_path / "file.log"
        logfile.touch()

        return [
            Job(
                edge_job=EdgeJobFetched(
                    dag_id="test",
                    task_id="test1",
                    run_id="test",
                    map_index=-1,
                    try_number=1,
                    concurrency_slots=1,
                    command=MOCK_COMMAND,  # type: ignore[arg-type]
                ),
                process=_MockProcess(),
                logfile=logfile,
                logsize=0,
            ),
        ]

    @pytest_asyncio.fixture
    async def worker_with_job(self, tmp_path: Path, mock_joblist: list[Job]):
        test_worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
        test_worker.jobs = mock_joblist
        yield test_worker
        tasks = list(test_worker.background_tasks)
        for task in tasks:
            task.cancel()
        await gather(*tasks, return_exceptions=True)

    @pytest.fixture
    def worker_with_job_and_sysinfo(self, tmp_path: Path, mock_joblist: list[Job]) -> EdgeWorker:
        with conf_vars(
            {
                (
                    "edge",
                    "extended_system_info_function",
                ): "airflow.providers.edge3.cli.example_extended_sysinfo.get_example_extended_sysinfo"
            }
        ):
            test_worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
            test_worker.jobs = mock_joblist
            return test_worker

    @pytest.fixture
    def mock_edgeworker(self) -> EdgeWorkerModel:
        test_edgeworker = EdgeWorkerModel(
            worker_name="test_edge_worker",
            state="idle",
            queues=["default"],
        )
        return test_edgeworker

    def test_worker_with_team_name(self, cli_worker_with_team: EdgeWorker):
        assert cli_worker_with_team.team_name == "team_a"

    def test_worker_without_team_name(self, tmp_path: Path):
        worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
        assert worker.team_name is None

    def test_workers_keep_runtime_state_separate(self, tmp_path: Path, mock_joblist):
        first = EdgeWorker(str(tmp_path / "first.pid"), "first", None, 1)
        second = EdgeWorker(str(tmp_path / "second.pid"), "second", None, 1)
        first.jobs.extend(mock_joblist)
        first.maintenance_mode = True
        first.pending_job_reports[first._get_job_key(mock_joblist[0].edge_job)] = JobReport(
            edge_job=mock_joblist[0].edge_job, state=TaskInstanceState.RUNNING
        )
        assert not second.jobs
        assert not second.pending_job_reports
        assert not second.maintenance_mode

    @pytest.mark.parametrize(
        ("operation_timeout", "outage_timeout"),
        [
            ("0", "0"),
            ("-1", "0"),
            ("1", "-1"),
            ("nan", "0"),
            ("inf", "0"),
            ("1", "nan"),
            ("1", "inf"),
            ("", "0"),
            ("1", "soon"),
        ],
    )
    def test_worker_rejects_invalid_recovery_timeouts(self, tmp_path, operation_timeout, outage_timeout):
        with conf_vars(
            {
                ("edge", "api_operation_timeout"): operation_timeout,
                ("edge", "api_outage_timeout"): outage_timeout,
            }
        ):
            with pytest.raises(ValueError, match=r"\[edge\] api_(operation|outage)_timeout must be"):
                EdgeWorker(str(tmp_path / "worker.pid"), "worker", None, 1)

    def test_worker_rejects_invalid_request_timeout_at_startup(self, tmp_path):
        get_client_timeout.cache_clear()
        with conf_vars({("edge", "api_request_timeout"): "0"}):
            with pytest.raises(ValueError, match="api_request_timeout"):
                EdgeWorker(str(tmp_path / "worker.pid"), "worker", None, 1)

    @pytest.mark.parametrize("failure_count", [1, 2])
    async def test_heartbeat_recovers_without_forgetting_live_jobs(
        self, worker_with_job, mocker, failure_count
    ):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        heartbeat = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            side_effect=[
                *[ClientConnectionError("API unavailable") for _ in range(failure_count)],
                WorkerSetStateReturn(state=EdgeWorkerState.RUNNING, queues=None),
            ],
        )
        for _ in range(failure_count):
            await worker_with_job.heartbeat()
            assert worker_with_job._api_failures == {"heartbeat"}
            assert worker_with_job.jobs == [job]
            assert job.is_running
            assert not worker_with_job.drain
        await worker_with_job.heartbeat()
        assert not worker_with_job._api_failures
        assert worker_with_job.jobs == [job]
        assert heartbeat.await_count == failure_count + 1

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(ClientConnectionError("state endpoint unavailable"), id="recoverable"),
            pytest.param(
                ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=403), id="permanent"
            ),
        ],
    )
    async def test_successful_heartbeat_keeps_failed_state_reporting_paused(
        self, worker_with_job, mocker, error
    ):
        job = worker_with_job.jobs[0]
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
            edge_job=job.edge_job, state=TaskInstanceState.RUNNING
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state",
            autospec=True,
            side_effect=error,
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.RUNNING, queues=None),
        )
        await worker_with_job._flush_job_reports()
        await worker_with_job.heartbeat()
        assert worker_with_job._api_failures == {"state"}
        assert worker_with_job._next_api_attempt_at > 0
        assert len(worker_with_job.pending_job_reports) == 1

    async def test_heartbeat_operation_deadline_preserves_jobs(self, worker_with_job, mocker):
        worker_with_job.jobs[0].process._is_alive = True
        entered = Event()
        cancelled = Event()

        async def blocked_heartbeat(*args, **kwargs):
            entered.set()
            try:
                await Event().wait()
            finally:
                cancelled.set()

        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            side_effect=blocked_heartbeat,
        )
        worker_with_job.api_operation_timeout = 0.01
        await wait_for(worker_with_job.heartbeat(), timeout=1)
        assert entered.is_set()
        assert cancelled.is_set()
        assert len(worker_with_job.jobs) == 1
        assert worker_with_job._api_failures == {"heartbeat"}

    async def test_local_monitoring_does_not_wait_for_long_acquisition_interval(self, worker_with_job):
        worker_with_job.jobs[0].process._is_alive = True
        worker_with_job.job_poll_interval = 60
        await wait_for(worker_with_job.interruptible_sleep(), timeout=5)

    async def test_stalled_system_info_uses_heartbeat_recovery(self, worker_with_job, mocker):
        worker_with_job.api_operation_timeout = 0.01

        async def blocked_sysinfo():
            await Event().wait()

        mocker.patch.object(worker_with_job, "_get_sysinfo", autospec=True, side_effect=blocked_sysinfo)
        await wait_for(worker_with_job.heartbeat(), timeout=5)
        assert worker_with_job._api_failures == {"heartbeat"}
        assert not worker_with_job.drain

    async def test_loop_observes_exit_while_heartbeat_is_blocked(self, worker_with_job, mocker):
        entered = Event()
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        worker_with_job.signal_drain()

        async def blocked_heartbeat(*args, **kwargs):
            entered.set()
            await Event().wait()

        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            side_effect=blocked_heartbeat,
        )
        report_state = mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)
        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=_yield_control)
        loop_task = create_task(worker_with_job.loop())
        await wait_for(entered.wait(), timeout=1)
        job.process._is_alive = False
        job.process.generated_returncode = 0
        await wait_for(loop_task, timeout=1)
        assert not worker_with_job.jobs
        assert not worker_with_job.pending_job_reports
        report_state.assert_awaited_once_with(
            job.edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=job.edge_job.task_instance_id
        )

    async def test_draining_loop_retries_completion_after_all_processes_exit(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process.generated_returncode = 0
        worker_with_job._collect_completed_jobs()
        worker_with_job.signal_drain()
        report_state = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state",
            autospec=True,
            side_effect=[ClientConnectionError("API unavailable"), None],
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.OFFLINE, queues=None),
        )
        mocker.patch("airflow.providers.edge3.cli.worker.random.uniform", autospec=True, return_value=0)
        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)
        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=_yield_control)
        await wait_for(worker_with_job.loop(), timeout=1)
        assert report_state.await_count == 2
        assert not worker_with_job.pending_job_reports
        assert not worker_with_job._api_failures

    async def test_running_acknowledgement_cannot_discard_new_completion(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        worker_with_job.jobs.clear()
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, return_value=job.edge_job
        )
        mocker.patch.object(worker_with_job, "_launch_job", autospec=True, return_value=job)
        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)
        await worker_with_job.fetch_and_run_job()
        entered = Event()
        release = Event()

        async def acknowledge_state(key, state, **kwargs):
            if state == TaskInstanceState.RUNNING:
                entered.set()
                await release.wait()

        state = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True, side_effect=acknowledge_state
        )
        report_task = create_task(worker_with_job._flush_job_reports())
        await wait_for(entered.wait(), timeout=1)
        job.process._is_alive = False
        job.process.generated_returncode = 0
        worker_with_job._collect_completed_jobs()
        release.set()
        await wait_for(report_task, timeout=1)
        assert next(iter(worker_with_job.pending_job_reports.values())).state == TaskInstanceState.SUCCESS
        await worker_with_job._flush_job_reports()
        assert not worker_with_job.pending_job_reports
        assert state.await_args_list == [
            call(job.edge_job.key, TaskInstanceState.RUNNING, task_instance_id=job.edge_job.task_instance_id),
            call(job.edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=job.edge_job.task_instance_id),
        ]

    async def test_report_flush_skips_another_jobs_superseded_running_report(self, worker_with_job, mocker):
        first_job = worker_with_job.jobs[0].edge_job
        second_job = first_job.model_copy(update={"task_id": "second"})
        first_key = worker_with_job._get_job_key(first_job)
        second_key = worker_with_job._get_job_key(second_job)
        terminal_report = JobReport(edge_job=second_job, state=TaskInstanceState.SUCCESS)
        worker_with_job.pending_job_reports = {
            first_key: JobReport(edge_job=first_job, state=TaskInstanceState.RUNNING),
            second_key: JobReport(edge_job=second_job, state=TaskInstanceState.RUNNING),
        }

        async def acknowledge_state(key, state, **kwargs):
            if key == first_job.key:
                worker_with_job.pending_job_reports[second_key] = terminal_report

        report_state = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state",
            autospec=True,
            side_effect=acknowledge_state,
        )
        await worker_with_job._flush_job_reports()
        assert worker_with_job.pending_job_reports == {second_key: terminal_report}
        report_state.assert_awaited_once_with(
            first_job.key, TaskInstanceState.RUNNING, task_instance_id=first_job.task_instance_id
        )
        await worker_with_job._flush_job_reports()
        assert not worker_with_job.pending_job_reports
        assert report_state.await_args_list[-1] == call(
            second_job.key, TaskInstanceState.SUCCESS, task_instance_id=second_job.task_instance_id
        )

    async def test_loop_immediately_reports_a_heartbeat_requested_state_change(self, worker_with_job, mocker):
        worker_with_job.jobs.clear()
        second_heartbeat = Event()

        async def heartbeat(hostname, state, *args, **kwargs):
            if state == EdgeWorkerState.IDLE:
                return WorkerSetStateReturn(state=EdgeWorkerState.MAINTENANCE_REQUEST, queues=None)
            second_heartbeat.set()
            worker_with_job.signal_drain()
            return WorkerSetStateReturn(state=state, queues=None)

        report_state = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=heartbeat
        )
        fetch = mocker.patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
        worker_with_job.hb_interval = 3600
        await wait_for(worker_with_job.loop(), timeout=5)
        assert second_heartbeat.is_set()
        assert report_state.await_count == 2
        assert report_state.await_args_list[-1].args[1] == EdgeWorkerState.MAINTENANCE_MODE
        fetch.assert_not_awaited()

    @pytest.mark.parametrize(
        ("already_draining", "request_state", "expected_states"),
        [
            pytest.param(
                False,
                EdgeWorkerState.SHUTDOWN_REQUEST,
                [EdgeWorkerState.RUNNING, EdgeWorkerState.TERMINATING],
                id="shutdown",
            ),
            pytest.param(
                True,
                EdgeWorkerState.MAINTENANCE_REQUEST,
                [EdgeWorkerState.TERMINATING],
                id="maintenance-while-draining",
            ),
        ],
    )
    async def test_repeated_server_request_does_not_cause_back_to_back_heartbeats(
        self, worker_with_job, mocker, already_draining, request_state, expected_states
    ):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        job.process.generated_returncode = 0
        worker_with_job.hb_interval = 3600
        if already_draining:
            worker_with_job.signal_drain()
        report_state = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=request_state, queues=None),
        )
        mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)
        passes = 0
        states_while_job_runs = []

        async def finish_job_after_many_passes():
            nonlocal passes
            passes += 1
            if passes == 50:
                states_while_job_runs.extend(args.args[1] for args in report_state.await_args_list)
                job.process._is_alive = False
            await sleep(0)

        mocker.patch.object(
            worker_with_job, "interruptible_sleep", autospec=True, side_effect=finish_job_after_many_passes
        )
        await wait_for(worker_with_job.loop(), timeout=5)
        assert states_while_job_runs == expected_states

    async def test_loop_keeps_single_fetch_and_heartbeat_in_flight(self, worker_with_job, mocker):
        worker_with_job.jobs.clear()
        release = Event()
        ticked = Event()
        heartbeat_entered = Event()
        heartbeat_release = Event()
        fetch_entered = Event()
        ticks = 0

        async def heartbeat(*args, **kwargs):
            heartbeat_entered.set()
            await heartbeat_release.wait()
            return WorkerSetStateReturn(state=EdgeWorkerState.IDLE, queues=None)

        async def fetch(*args, **kwargs):
            fetch_entered.set()
            await release.wait()

        async def yield_control():
            nonlocal ticks
            ticks += 1
            if ticks >= 5:
                ticked.set()
            await sleep(0)

        heartbeat_request = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=heartbeat
        )
        fetch_request = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, side_effect=fetch
        )
        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=yield_control)
        loop_task = create_task(worker_with_job.loop())
        await wait_for(heartbeat_entered.wait(), timeout=1)
        await wait_for(ticked.wait(), timeout=1)
        fetch_request.assert_not_awaited()
        heartbeat_release.set()
        await wait_for(fetch_entered.wait(), timeout=1)
        worker_with_job.signal_drain()
        release.set()
        await wait_for(loop_task, timeout=1)
        heartbeat_request.assert_awaited_once()
        fetch_request.assert_awaited_once()

    @pytest.mark.parametrize("reason", ["drain", "maintenance", "capacity"])
    async def test_in_flight_claim_is_returned_when_worker_stops_accepting_jobs(
        self, worker_with_job, mocker, reason
    ):
        job = worker_with_job.jobs.pop()
        entered = Event()
        release = Event()

        async def fetch(*args, **kwargs):
            entered.set()
            await release.wait()
            return job.edge_job

        mocker.patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, side_effect=fetch)
        launch = mocker.patch.object(worker_with_job, "_launch_job", autospec=True)
        hand_back = mocker.patch("airflow.providers.edge3.cli.worker.jobs_hand_back", autospec=True)
        fetch_task = create_task(worker_with_job.fetch_and_run_job())
        await wait_for(entered.wait(), timeout=1)
        if reason == "drain":
            worker_with_job.signal_drain()
        elif reason == "maintenance":
            worker_with_job.maintenance_mode = True
        else:
            worker_with_job.concurrency = 0
        release.set()
        await wait_for(fetch_task, timeout=1)
        launch.assert_not_called()
        assert not worker_with_job.jobs
        await worker_with_job._flush_job_reports()
        hand_back.assert_awaited_once_with(
            worker_with_job.hostname, job.edge_job.key, task_instance_id=job.edge_job.task_instance_id
        )

    async def test_worker_fetches_no_job_until_hand_back_is_confirmed(self, worker_with_job, mocker):
        edge_job = worker_with_job.jobs.pop().edge_job
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(edge_job)] = JobReport(
            edge_job=edge_job, state=TaskInstanceState.QUEUED
        )
        mocker.patch("airflow.providers.edge3.cli.worker.jobs_hand_back", autospec=True)
        assert worker_with_job._is_acquisition_paused()
        await worker_with_job._flush_job_reports()
        assert not worker_with_job._is_acquisition_paused()

    @pytest.mark.parametrize("reason", ["pending_report", "heartbeat_failure"])
    async def test_in_flight_claim_is_launched_while_reports_pend_or_api_fails(
        self, worker_with_job, mocker, reason
    ):
        claimed = worker_with_job.jobs.pop()
        claimed.process._is_alive = True
        finished_job = claimed.edge_job.model_copy(update={"task_id": "finished"})
        entered = Event()
        release = Event()

        async def fetch(*args, **kwargs):
            entered.set()
            await release.wait()
            return claimed.edge_job

        mocker.patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, side_effect=fetch)
        launch = mocker.patch.object(worker_with_job, "_launch_job", autospec=True, return_value=claimed)
        fetch_task = create_task(worker_with_job.fetch_and_run_job())
        await wait_for(entered.wait(), timeout=1)
        if reason == "pending_report":
            worker_with_job.pending_job_reports[worker_with_job._get_job_key(finished_job)] = JobReport(
                edge_job=finished_job, state=TaskInstanceState.SUCCESS
            )
        else:
            worker_with_job._handle_api_error("heartbeat", ClientConnectionError("unavailable"))
        release.set()
        await wait_for(fetch_task, timeout=1)
        launch.assert_called_once()
        assert worker_with_job.jobs == [claimed]
        claimed_report = worker_with_job.pending_job_reports[worker_with_job._get_job_key(claimed.edge_job)]
        assert claimed_report.state == TaskInstanceState.RUNNING
        assert worker_with_job._is_acquisition_paused() == (reason == "heartbeat_failure")

    async def test_acknowledged_report_resumes_acquisition_while_new_reports_arrive(
        self, worker_with_job, mocker
    ):
        first_job = worker_with_job.jobs.pop().edge_job
        second_job = first_job.model_copy(update={"task_id": "second"})
        second_key = worker_with_job._get_job_key(second_job)
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(first_job)] = JobReport(
            edge_job=first_job, state=TaskInstanceState.SUCCESS, logs_pushed=True
        )
        attempts = 0

        async def acknowledge_while_second_job_finishes(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ClientConnectionError("unavailable")
            worker_with_job.pending_job_reports[second_key] = JobReport(
                edge_job=second_job, state=TaskInstanceState.SUCCESS, logs_pushed=True
            )

        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state",
            autospec=True,
            side_effect=acknowledge_while_second_job_finishes,
        )
        await worker_with_job._flush_job_reports()
        assert worker_with_job._api_failures == {"state"}
        await worker_with_job._flush_job_reports()
        assert not worker_with_job._api_failures
        assert list(worker_with_job.pending_job_reports) == [second_key]

    async def test_permanent_heartbeat_failure_drains_without_discarding_process(
        self, worker_with_job, mocker
    ):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        error = ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=403)
        mocker.patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=error)
        await worker_with_job.heartbeat()
        assert worker_with_job.drain
        assert worker_with_job._permanent_api_error is error
        assert job.is_running
        assert worker_with_job.jobs == [job]
        assert worker_with_job._api_failures == {"heartbeat"}

    async def test_rejected_report_does_not_block_other_reports(self, worker_with_job, mocker):
        rejected = worker_with_job.jobs.pop().edge_job
        accepted = rejected.model_copy(update={"task_id": "accepted"})
        for edge_job in (rejected, accepted):
            worker_with_job.pending_job_reports[worker_with_job._get_job_key(edge_job)] = JobReport(
                edge_job=edge_job, state=TaskInstanceState.SUCCESS
            )

        async def set_state(key, *args, **kwargs):
            if key == rejected.key:
                raise ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=422)

        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True, side_effect=set_state
        )
        await worker_with_job._flush_job_reports()
        await worker_with_job._flush_job_reports()
        assert list(worker_with_job.pending_job_reports) == [worker_with_job._get_job_key(rejected)]

    @pytest.mark.parametrize("blocked_operation", ["heartbeat", "logs"])
    async def test_loop_cancellation_keeps_live_process_and_cancels_communication(
        self, worker_with_job, mocker, blocked_operation
    ):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        entered = Event()
        cancelled = Event()
        ticked = Event()
        ticks = 0

        async def heartbeat(*args, **kwargs):
            entered.set()
            try:
                await Event().wait()
            finally:
                cancelled.set()

        async def yield_control():
            nonlocal ticks
            ticks += 1
            if ticks >= 5:
                ticked.set()
            await sleep(0)

        heartbeat_request = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.RUNNING, queues=None),
        )
        logs = mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)
        if blocked_operation == "heartbeat":
            heartbeat_request.side_effect = heartbeat
        else:
            logs.side_effect = heartbeat
        mocker.patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, return_value=None)
        if blocked_operation == "logs":
            mocker.patch.object(
                worker_with_job, "interruptible_sleep", autospec=True, side_effect=yield_control
            )
            worker_with_job.job_poll_interval = 0
        loop_task = create_task(worker_with_job.loop())
        await wait_for(entered.wait(), timeout=1)
        if blocked_operation == "logs":
            await wait_for(ticked.wait(), timeout=1)
        loop_task.cancel()
        await gather(loop_task, return_exceptions=True)
        assert loop_task.cancelled()
        assert cancelled.is_set()
        assert worker_with_job.jobs == [job]
        assert job.is_running
        assert not worker_with_job.background_tasks
        if blocked_operation == "logs":
            logs.assert_awaited_once()

    async def test_stalled_logs_leave_time_to_report_all_states_on_shutdown(self, worker_with_job, mocker):
        first = worker_with_job.jobs.pop()
        second = Job(first.edge_job.model_copy(update={"task_id": "second"}), _MockProcess(), first.logfile)
        for job in (first, second):
            worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
                edge_job=job.edge_job, state=TaskInstanceState.SUCCESS, job=job
            )
        worker_with_job.api_operation_timeout = 0.5

        async def blocked_logs(*args):
            await Event().wait()

        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True, side_effect=blocked_logs)
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.OFFLINE, queues=None),
        )
        mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        worker_with_job.shutdown_handler()
        await wait_for(worker_with_job.loop(), timeout=5)
        assert not worker_with_job.pending_job_reports

    async def test_final_logs_are_sent_after_outage_ends(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process.generated_returncode = 1
        job.logfile.write_text("last lines")
        worker_with_job.push_logs = True
        worker_with_job._collect_completed_jobs()
        error = ClientConnectionError("unavailable")
        logs = mocker.patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True, side_effect=error)
        state = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True, side_effect=error
        )
        await worker_with_job._flush_job_reports()
        assert len(worker_with_job.pending_job_reports) == 1
        failed_attempts = logs.await_count
        logs.side_effect = None
        state.side_effect = None
        await worker_with_job._flush_job_reports()
        sent = [args.kwargs["log_chunk_data"] for args in logs.await_args_list[failed_attempts:]]
        assert len(sent) == 2
        assert sent[0] == "last lines"
        assert sent[1].startswith("Error executing job:")
        assert not worker_with_job.pending_job_reports

    @pytest.fixture
    def slow_log_upload(self, worker_with_job, mocker) -> list[tuple[str, str]]:
        """
        Let the upload timeout expire during every second log chunk and record what reaches the API.

        Another job starts while the first chunk stalls, so its report is queued during the upload.
        A stopping worker exits if the fake clock passes its deadline before a state request ends.
        """
        job = worker_with_job.jobs[0]
        job.process.generated_returncode = 0
        job.logfile.write_text("aaaabbbbcccc")
        worker_with_job.push_logs = True
        worker_with_job.push_log_chunk_size = 4
        worker_with_job.api_operation_timeout = 60
        other_job = job.edge_job.model_copy(update={"task_id": "other"})
        requests: list[tuple[str, str]] = []
        timeouts: dict[Task | None, tuple[float, Timeout]] = {}
        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 100.0

        def record_timeout(delay):
            timeouts[current_task()] = delay, timeout(delay)
            return timeouts[current_task()][1]

        async def push_log(*, log_chunk_data, **kwargs):
            if logs.call_count % 2 == 0:
                requests.append(("stalled log", log_chunk_data))
                if logs.call_count == 2:
                    worker_with_job.pending_job_reports[worker_with_job._get_job_key(other_job)] = JobReport(
                        edge_job=other_job, state=TaskInstanceState.RUNNING
                    )
                delay, upload_timeout = timeouts[current_task()]
                clock.monotonic.return_value += delay
                upload_timeout.reschedule(get_running_loop().time())
                await Event().wait()
            requests.append(("log", log_chunk_data))

        async def set_state(key, state, **kwargs):
            clock.monotonic.return_value += 1
            deadline = worker_with_job._final_report_deadline
            if deadline is not None and clock.monotonic.return_value >= deadline:
                await Event().wait()
            requests.append(("state", key.task_id))

        mocker.patch("airflow.providers.edge3.cli.worker.timeout", autospec=True, side_effect=record_timeout)
        logs = mocker.patch(
            "airflow.providers.edge3.cli.worker.logs_push", autospec=True, side_effect=push_log
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True, side_effect=set_state
        )
        return requests

    async def test_slow_final_log_upload_continues_while_it_progresses(
        self, worker_with_job, slow_log_upload
    ):
        worker_with_job._collect_completed_jobs()
        while worker_with_job.pending_job_reports:
            slow_log_upload.append(("flush", ""))
            await worker_with_job._flush_job_reports()

        assert slow_log_upload == [
            ("flush", ""),
            ("log", "aaaa"),
            ("stalled log", "bbbb"),
            ("flush", ""),
            ("state", "other"),
            ("log", "bbbb"),
            ("stalled log", "cccc"),
            ("flush", ""),
            ("log", "cccc"),
            ("state", "test1"),
        ]

    async def test_slow_final_log_upload_leaves_time_for_state_at_shutdown(
        self, worker_with_job, slow_log_upload, mocker
    ):
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.TERMINATING, queues=None),
        )
        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=_yield_control)
        worker_with_job._force_shutdown = True
        worker_with_job._start_draining()
        await wait_for(worker_with_job.loop(), timeout=5)

        assert slow_log_upload == [
            ("log", "aaaa"),
            ("stalled log", "bbbb"),
            ("state", "test1"),
            ("state", "other"),
        ]
        assert not worker_with_job.pending_job_reports

    async def test_stalled_final_logs_do_not_discard_completion(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process.generated_returncode = 0
        worker_with_job._collect_completed_jobs()
        worker_with_job.api_operation_timeout = 0.01

        async def blocked_logs(*args):
            await Event().wait()

        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True, side_effect=blocked_logs)
        state = mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        await wait_for(worker_with_job._flush_job_reports(), timeout=1)
        state.assert_awaited_once_with(
            job.edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=job.edge_job.task_instance_id
        )
        assert not worker_with_job.pending_job_reports

    async def test_stalled_running_report_preserves_live_process(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        worker_with_job.api_operation_timeout = 0.01
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
            edge_job=job.edge_job, state=TaskInstanceState.RUNNING
        )

        async def blocked_state(*args, **kwargs):
            await Event().wait()

        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True, side_effect=blocked_state
        )
        await wait_for(worker_with_job._flush_job_reports(), timeout=5)
        assert worker_with_job.jobs == [job]
        assert job.is_running
        assert worker_with_job.pending_job_reports
        assert worker_with_job._api_failures == {"state"}

    async def test_running_log_deadline_keeps_job_tracked(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        worker_with_job.api_operation_timeout = 0.01

        async def blocked_logs(*args):
            await Event().wait()

        mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True, side_effect=blocked_logs)
        await wait_for(worker_with_job._push_job_logs(job), timeout=5)
        assert worker_with_job.jobs == [job]
        assert not worker_with_job._api_failures

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(OSError(28, "No space left on device"), id="disk-full"),
            pytest.param(TimeoutError("network filesystem timed out"), id="recoverable-api-error-type"),
        ],
    )
    async def test_launch_failure_is_reported_without_api_error_or_drain(
        self, worker_with_job, mocker, error
    ):
        job = worker_with_job.jobs.pop()
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, return_value=job.edge_job
        )
        mocker.patch.object(worker_with_job, "_launch_job", autospec=True, side_effect=error)
        logs = mocker.patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
        state = mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        await worker_with_job.fetch_and_run_job()
        assert not worker_with_job.jobs
        assert not worker_with_job.drain
        assert not worker_with_job._is_acquisition_paused()
        sysinfo = await worker_with_job._get_sysinfo()
        assert sysinfo["consecutive_launch_failures"] == 1
        assert not sysinfo["communication_error"]
        await worker_with_job._flush_job_reports()
        assert str(error) in logs.await_args.kwargs["log_chunk_data"]
        state.assert_awaited_once_with(
            job.edge_job.key, TaskInstanceState.FAILED, task_instance_id=job.edge_job.task_instance_id
        )

    async def test_launch_failures_delay_next_fetch_until_a_launch_succeeds(self, worker_with_job, mocker):
        job = worker_with_job.jobs.pop()
        worker_with_job.job_poll_interval = 5
        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 100.0
        mocker.patch(
            "airflow.providers.edge3.cli.worker.random.uniform",
            autospec=True,
            side_effect=lambda low, high: high,
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, return_value=job.edge_job
        )
        mocker.patch.object(
            worker_with_job, "_launch_job", autospec=True, side_effect=[OSError("a"), OSError("b"), job]
        )
        await worker_with_job.fetch_and_run_job()
        assert worker_with_job._next_job_poll_at == 110
        await worker_with_job.fetch_and_run_job()
        assert worker_with_job._next_job_poll_at == 120
        await worker_with_job.fetch_and_run_job()
        assert worker_with_job._next_job_poll_at == 0
        assert worker_with_job._consecutive_launch_failures == 0
        assert worker_with_job.jobs == [job]

    async def test_unexpected_background_error_is_not_an_api_failure(self, worker_with_job):
        async def fail():
            raise TimeoutError("unexpected")

        task = worker_with_job._track_task(create_task(fail()))
        await gather(task, return_exceptions=True)
        await sleep(0)
        assert not worker_with_job.background_tasks
        assert not worker_with_job.drain
        assert not worker_with_job._api_failures

    async def test_fetch_failure_pauses_acquisition_without_discarding_job(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch",
            autospec=True,
            side_effect=ClientConnectionError("unavailable"),
        )
        await worker_with_job.fetch_and_run_job()
        assert worker_with_job._api_failures == {"fetch"}
        assert worker_with_job.jobs == [job]
        assert worker_with_job._is_acquisition_paused()

    @pytest.mark.parametrize("in_backoff", [False, True])
    async def test_external_shutdown_delivers_final_logs_and_state(self, worker_with_job, mocker, in_backoff):
        job = worker_with_job.jobs[0]
        job.process = _MockPopen(pid=4242)

        def stop_process(pid, sig):
            job.process.returncode = -sig

        mocker.patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True, side_effect=stop_process)
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.TERMINATING, queues=None),
        )
        logs = mocker.patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
        state = mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)

        async def shut_down_once():
            if not worker_with_job._force_shutdown:
                worker_with_job.shutdown_handler()
                if in_backoff:
                    worker_with_job._next_api_attempt_at = float("inf")
            await sleep(0)

        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=shut_down_once)
        await wait_for(worker_with_job.loop(), timeout=5)
        assert any(
            args.kwargs["log_chunk_data"].startswith("Error executing job:") for args in logs.await_args_list
        )
        state.assert_awaited_once_with(
            job.edge_job.key, TaskInstanceState.FAILED, task_instance_id=job.edge_job.task_instance_id
        )
        assert not worker_with_job.pending_job_reports

    @pytest.mark.parametrize("reason", ["sigterm", "permanent_error"])
    async def test_final_report_wait_is_bounded_when_api_does_not_answer(
        self, worker_with_job, mocker, reason
    ):
        job = worker_with_job.jobs.pop()
        worker_with_job.api_operation_timeout = 0.05
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
            edge_job=job.edge_job, state=TaskInstanceState.SUCCESS
        )

        async def blocked_request(*args, **kwargs):
            await Event().wait()

        for name in ("worker_set_state", "jobs_set_state"):
            mocker.patch(
                f"airflow.providers.edge3.cli.worker.{name}", autospec=True, side_effect=blocked_request
            )
        logger = mocker.patch("airflow.providers.edge3.cli.worker.logger", autospec=True)
        if reason == "sigterm":
            worker_with_job.shutdown_handler()
        else:
            worker_with_job._handle_api_error(
                "heartbeat", ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=403)
            )
        await wait_for(worker_with_job.loop(), timeout=5)
        assert worker_with_job.pending_job_reports
        assert not worker_with_job.background_tasks
        assert job.edge_job.identifier in logger.warning.call_args.args[1]

    async def test_drain_deadline_covers_pending_reports(self, worker_with_job, mocker):
        job = worker_with_job.jobs.pop()
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
            edge_job=job.edge_job, state=TaskInstanceState.SUCCESS
        )
        worker_with_job.drain_timeout_sec = 10
        worker_with_job.drain_kill_grace_sec = 5
        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 100.0
        for name in ("worker_set_state", "jobs_set_state"):
            mocker.patch(
                f"airflow.providers.edge3.cli.worker.{name}",
                autospec=True,
                side_effect=ClientConnectionError("unavailable"),
            )

        async def advance_clock():
            clock.monotonic.return_value += 1
            await sleep(0)

        mocker.patch.object(worker_with_job, "interruptible_sleep", autospec=True, side_effect=advance_clock)
        worker_with_job.signal_drain()
        await wait_for(worker_with_job.loop(), timeout=5)
        assert clock.monotonic.return_value == 115
        assert worker_with_job.pending_job_reports

    async def test_outage_budget_latches_drain_and_status_remains_local(
        self, worker_with_job, tmp_path, mocker
    ):
        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 100.0
        worker_with_job.api_outage_timeout = 10
        job = worker_with_job.jobs[0]
        worker_with_job.pending_job_reports[worker_with_job._get_job_key(job.edge_job)] = JobReport(
            edge_job=job.edge_job, state=TaskInstanceState.RUNNING, queued_at=90
        )
        worker_with_job._handle_api_error("heartbeat", ClientConnectionError("API unavailable"))
        clock.monotonic.return_value = 113.0
        worker_with_job._enforce_api_outage_timeout()
        status_path = tmp_path / "status.json"
        mocker.patch(
            "airflow.providers.edge3.cli.worker.status_file_path",
            autospec=True,
            return_value=str(status_path),
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.maintenance_marker_file_path",
            autospec=True,
            return_value=str(tmp_path / "absent-marker"),
        )
        worker_with_job.signal_status()
        status = WorkerStatus.from_json(status_path.read_text())
        assert status.communication_error
        assert status.outage_duration == 13
        assert status.job_count == 1
        assert status.drain
        assert status.acquisition_paused
        assert status.pending_job_reports == 1
        assert status.oldest_pending_report_age == 23
        worker_with_job._mark_api_recovered("heartbeat")
        assert worker_with_job.drain
        sysinfo = await worker_with_job._get_sysinfo()
        assert sysinfo["pending_job_reports"] == 1
        assert sysinfo["oldest_pending_report_age"] == 23
        assert sysinfo["last_successful_communication"] == worker_with_job._last_successful_communication

    def test_local_maintenance_request_schedules_heartbeat_without_network(
        self, worker_with_job, tmp_path, mocker
    ):
        marker_path = tmp_path / "maintenance.json"
        status_path = tmp_path / "status.json"
        marker_path.write_text(MaintenanceMarker(maintenance="on", comments="Local request").json)
        mocker.patch(
            "airflow.providers.edge3.cli.worker.maintenance_marker_file_path",
            autospec=True,
            return_value=str(marker_path),
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.status_file_path",
            autospec=True,
            return_value=str(status_path),
        )
        heartbeat = mocker.patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
        worker_with_job._heartbeat_requested = False
        worker_with_job.signal_status()
        status = WorkerStatus.from_json(status_path.read_text())
        assert status.maintenance
        assert status.maintenance_comments == "Local request"
        assert status.acquisition_paused
        assert worker_with_job._heartbeat_requested
        assert worker_with_job._wakeup.is_set()
        heartbeat.assert_not_called()

    async def test_running_job_is_still_reported_after_permanent_api_failure(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process._is_alive = True
        job.process.generated_returncode = 0
        error = ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=403)
        mocker.patch("airflow.providers.edge3.cli.worker.random.uniform", autospec=True, return_value=0)
        worker_with_job._handle_api_error("fetch", error)
        heartbeat = mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state",
            autospec=True,
            return_value=WorkerSetStateReturn(state=EdgeWorkerState.TERMINATING, queues=None),
        )
        fetch = mocker.patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
        state = mocker.patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
        push_logs = mocker.patch.object(worker_with_job, "_push_logs_in_chunks", autospec=True)

        async def finish_job_after_log_push():
            if push_logs.await_count:
                job.process._is_alive = False
            await sleep(0)

        mocker.patch.object(
            worker_with_job, "interruptible_sleep", autospec=True, side_effect=finish_job_after_log_push
        )
        await wait_for(worker_with_job.loop(), timeout=5)
        heartbeat.assert_awaited()
        fetch.assert_not_awaited()
        state.assert_awaited_once_with(
            job.edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=job.edge_job.task_instance_id
        )
        assert worker_with_job._permanent_api_error is error

    async def test_loop_exits_at_kill_deadline_despite_blocked_communication(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.process = _MockPopen(pid=4242)
        worker_with_job.signal_drain()
        worker_with_job.drain_timeout_sec = 1
        worker_with_job.drain_started_at = 0
        worker_with_job.drain_timed_out = True
        worker_with_job.drain_kill_deadline = 1
        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 2
        signal_job = mocker.patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)

        async def blocked_request(*args, **kwargs):
            await Event().wait()

        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=blocked_request
        )
        await wait_for(worker_with_job.loop(), timeout=5)
        signal_job.assert_called_once_with(4242, signal.SIGKILL)
        assert not worker_with_job.background_tasks

    @pytest.mark.parametrize("blocked_operation", ["offline", "sysinfo"])
    async def test_offline_announcement_has_deadline_and_removes_pid(
        self, worker_with_job, mocker, blocked_operation
    ):
        worker_with_job.jobs.clear()
        worker_with_job.api_operation_timeout = 0.01
        worker_with_job.signal_drain()
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_register",
            autospec=True,
            return_value=WorkerRegistrationReturn(last_update=timezone.utcnow()),
        )
        cancelled = Event()

        async def offline(*args, **kwargs):
            try:
                await Event().wait()
            finally:
                cancelled.set()

        if blocked_operation == "offline":
            mocker.patch(
                "airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=offline
            )
        else:
            initial_sysinfo = await worker_with_job._get_sysinfo()
            calls = 0

            async def sysinfo():
                nonlocal calls
                calls += 1
                if calls == 1:
                    return initial_sysinfo
                await offline()

            mocker.patch.object(worker_with_job, "_get_sysinfo", autospec=True, side_effect=sysinfo)
        await wait_for(worker_with_job.start(), timeout=1)
        assert cancelled.is_set()
        assert not await anyio.Path(worker_with_job.pid_file_path).exists()

    async def test_drain_sends_signal_before_blocked_notice(self, worker_with_job, mocker):
        entered = Event()
        worker_with_job.jobs[0].process = _MockPopen(pid=4242)
        worker_with_job.drain_timeout_sec = 1
        worker_with_job.drain = True
        worker_with_job.drain_started_at = 0

        async def blocked_notice(message):
            entered.set()
            await Event().wait()

        clock = mocker.patch("airflow.providers.edge3.cli.worker.time", autospec=True)
        clock.monotonic.return_value = 2
        signal_job = mocker.patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)
        mocker.patch.object(
            worker_with_job, "_push_drain_notice_to_all_jobs", autospec=True, side_effect=blocked_notice
        )
        assert await worker_with_job._enforce_drain_timeout() is False
        signal_job.assert_called_once_with(4242, signal.SIGTERM)
        await wait_for(entered.wait(), timeout=1)

    async def test_drain_notice_deadline_does_not_block_local_shutdown(self, worker_with_job, mocker):
        worker_with_job.api_operation_timeout = 0.01
        cancelled = Event()

        async def blocked_notice(*args, **kwargs):
            try:
                await Event().wait()
            finally:
                cancelled.set()

        mocker.patch(
            "airflow.providers.edge3.cli.worker.logs_push", autospec=True, side_effect=blocked_notice
        )
        await wait_for(worker_with_job._push_drain_notice_to_all_jobs("Stopping"), timeout=5)
        assert cancelled.is_set()

    @pytest.mark.parametrize("failing_operation", ["control_loop", "offline"])
    async def test_start_exposes_permanent_api_errors_after_removing_pid(
        self, worker_with_job, mocker, failing_operation
    ):
        worker_with_job.jobs.clear()
        worker_with_job.signal_drain()
        error = ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=403)
        mocker.patch(
            "airflow.providers.edge3.cli.worker.worker_register",
            autospec=True,
            return_value=WorkerRegistrationReturn(last_update=timezone.utcnow(), versions_match=True),
        )
        if failing_operation == "control_loop":
            worker_with_job._handle_api_error("heartbeat", error)
            mocker.patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
        else:
            mocker.patch(
                "airflow.providers.edge3.cli.worker.worker_set_state", autospec=True, side_effect=error
            )
        with pytest.raises(ClientResponseError) as raised:
            await wait_for(worker_with_job.start(), timeout=5)
        assert raised.value is error
        assert not await anyio.Path(worker_with_job.pid_file_path).exists()

    @pytest.mark.parametrize(
        ("configs", "expected_url"),
        [
            (
                {("edge", "api_url"): "https://api-host/edge_worker/v1/rpcapi"},
                "https://api-host/execution",
            ),
            (
                {("edge", "api_url"): "https://api:1234/subpath/edge_worker/v1/rpcapi"},
                "https://api:1234/subpath/execution",
            ),
            (
                {
                    ("edge", "api_url"): "https://api-endpoint",
                    ("core", "execution_api_server_url"): "https://other-endpoint",
                },
                "https://other-endpoint",
            ),
            (
                {("core", "execution_api_server_url"): "https://direct-execution-endpoint"},
                "https://direct-execution-endpoint",
            ),
        ],
    )
    def test_execution_api_server_url(
        self,
        configs,
        expected_url,
        tmp_path,
    ):
        with conf_vars(configs):
            test_worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
            url = test_worker._execution_api_server_url
            assert url == expected_url

    @pytest.mark.parametrize(
        ("has_fork", "use_new_interpreter", "expected_launch_method"),
        [
            pytest.param(True, False, "fork", id="fork_available_config_false"),
            pytest.param(True, True, "subprocess", id="fork_available_config_true"),
            pytest.param(False, False, "subprocess", id="fork_unavailable_config_false"),
            pytest.param(False, True, "subprocess", id="fork_unavailable_config_true"),
        ],
    )
    def test_launch_job_honors_execute_tasks_new_python_interpreter(
        self,
        has_fork,
        use_new_interpreter,
        expected_launch_method,
        monkeypatch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        if not has_fork:
            monkeypatch.delattr(os, "fork", raising=False)
        worker_with_job.conf = mock.MagicMock(spec=worker_with_job.conf)
        worker_with_job.conf.getboolean.return_value = use_new_interpreter
        edge_job = worker_with_job.jobs[0].edge_job
        workload = edge_job.command
        logfile = tmp_path / "mock.log"
        subprocess_process = _MockPopen(returncode=None)
        stderr_file_path = tmp_path / "stderr.log"
        workload_file_path = tmp_path / "workload.json"
        fork_process = _MockProcess()
        error_file_path = tmp_path / "fork-error.log"

        with (
            patch.object(
                worker_with_job,
                "_launch_job_subprocess",
                return_value=(subprocess_process, stderr_file_path, workload_file_path),
                autospec=True,
            ) as mock_launch_subprocess,
            patch.object(
                worker_with_job,
                "_launch_job_fork",
                return_value=(fork_process, error_file_path),
                autospec=True,
            ) as mock_launch_fork,
        ):
            job = worker_with_job._launch_job(edge_job, workload, logfile)

        if has_fork:
            worker_with_job.conf.getboolean.assert_called_once_with(
                "core", "execute_tasks_new_python_interpreter", fallback=False
            )
        else:
            worker_with_job.conf.getboolean.assert_not_called()
        if expected_launch_method == "subprocess":
            assert job.process is subprocess_process
            assert job.stderr_file_path == stderr_file_path
            assert job.workload_file_path == workload_file_path
            mock_launch_subprocess.assert_called_once_with(workload)
            mock_launch_fork.assert_not_called()
        else:
            assert job.process is fork_process
            assert job.stderr_file_path == error_file_path
            assert job.workload_file_path is None
            mock_launch_fork.assert_called_once_with(workload)
            mock_launch_subprocess.assert_not_called()

    @patch("airflow.providers.edge3.cli.worker.subprocess.Popen", autospec=True)
    def test_launch_job_subprocess_uses_fresh_interpreter_and_spools_stderr(
        self,
        mock_popen,
        worker_with_job: EdgeWorker,
    ):
        process = _MockPopen(returncode=None, pid=4321)
        mock_popen.return_value = process
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        workload = worker_with_job.jobs[0].edge_job.command
        workload.ti.dag_id = "żółw"
        stderr_file_path = None
        workload_file_path = None

        try:
            returned_process, stderr_file_path, workload_file_path = worker_with_job._launch_job_subprocess(
                workload
            )
            assert returned_process is process

            popen_args, popen_kwargs = mock_popen.call_args
            assert popen_args[0] == [
                sys.executable,
                "-m",
                "airflow.sdk.execution_time.execute_workload",
                "--json-path",
                str(workload_file_path),
            ]
            content = workload_file_path.read_bytes()
            assert content.isascii()
            assert json.loads(content) == json.loads(workload.model_dump_json())
            if os.name == "posix":
                assert stat.S_IMODE(workload_file_path.stat().st_mode) == 0o600
            assert (
                popen_kwargs["env"]["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"]
                == "https://mock-server/execution"
            )
            assert popen_kwargs["start_new_session"] is True
            assert popen_kwargs["stderr"] is not subprocess.PIPE
            assert Path(popen_kwargs["stderr"].name) == stderr_file_path
        finally:
            for path in (stderr_file_path, workload_file_path):
                if path:
                    path.unlink(missing_ok=True)

    @patch("airflow.providers.edge3.cli.worker.subprocess.Popen", autospec=True)
    def test_launch_job_subprocess_removes_files_when_start_fails(
        self,
        mock_popen,
        monkeypatch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        temp_dir = tmp_path / "temp"
        temp_dir.mkdir()
        monkeypatch.setattr(tempfile, "tempdir", str(temp_dir))
        mock_popen.side_effect = OSError("cannot start")
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"

        with pytest.raises(OSError, match="cannot start"):
            worker_with_job._launch_job_subprocess(worker_with_job.jobs[0].edge_job.command)

        mock_popen.assert_called_once()
        assert list(temp_dir.iterdir()) == []

    @patch("airflow.sdk.execution_time.supervisor.supervise", autospec=True)
    @pytest.mark.skipif(AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow < 3.3.0 where supervise was used")
    @pytest.mark.asyncio
    async def test_supervise_launch_pre_3_3(
        self,
        mock_supervise,
        worker_with_job: EdgeWorker,
        tmp_path: Path,
    ):
        mock_supervise.return_value = 0
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        edge_job = worker_with_job.jobs.pop().edge_job
        error_file_path = tmp_path / "fork-error.log"
        with mock.patch("os.setpgrp", autospec=True), pytest.raises(SystemExit) as exc_info:
            worker_with_job._run_job_via_supervisor(edge_job.command, error_file_path)

        # The child process must exit 0 on success so the parent's Job.is_success check passes.
        assert exc_info.value.code == 0
        assert not error_file_path.exists()  # no error written on success

    @patch("airflow.executors.base_executor.BaseExecutor.run_workload", autospec=True)
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow >= 3.3.0 where BaseExecutor.run_workload is used"
    )
    @pytest.mark.asyncio
    async def test_supervise_launch(
        self,
        mock_run_workload,
        worker_with_job: EdgeWorker,
        tmp_path: Path,
    ):
        mock_run_workload.return_value = 0
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        edge_job = worker_with_job.jobs.pop().edge_job
        error_file_path = tmp_path / "fork-error.log"
        with mock.patch("os.setpgrp", autospec=True), pytest.raises(SystemExit) as exc_info:
            worker_with_job._run_job_via_supervisor(edge_job.command, error_file_path)

        # The child process must exit 0 on success so the parent's Job.is_success check passes.
        assert exc_info.value.code == 0
        assert not error_file_path.exists()  # no error written on success

    @patch("airflow.sdk.execution_time.supervisor.supervise", autospec=True)
    @pytest.mark.skipif(AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow < 3.3.0 where supervise was used")
    @pytest.mark.asyncio
    async def test_supervise_launch_fail_pre_3_3(
        self,
        mock_supervise,
        worker_with_job: EdgeWorker,
        tmp_path: Path,
    ):
        mock_supervise.side_effect = Exception("Supervise failed")
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        edge_job = worker_with_job.jobs.pop().edge_job
        error_file_path = tmp_path / "fork-error.log"
        with mock.patch("os.setpgrp", autospec=True), pytest.raises(SystemExit) as exc_info:
            worker_with_job._run_job_via_supervisor(edge_job.command, error_file_path)

        assert exc_info.value.code == 1
        assert error_file_path.exists()
        assert "Supervise failed" in error_file_path.read_text()

    @patch("airflow.executors.base_executor.BaseExecutor.run_workload", autospec=True)
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow >= 3.3.0 where BaseExecutor.run_workload is used"
    )
    @pytest.mark.asyncio
    async def test_supervise_launch_fail(
        self,
        mock_run_workload,
        worker_with_job: EdgeWorker,
        tmp_path: Path,
    ):
        mock_run_workload.side_effect = Exception("Supervise failed")
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        edge_job = worker_with_job.jobs.pop().edge_job
        error_file_path = tmp_path / "fork-error.log"
        with mock.patch("os.setpgrp", autospec=True), pytest.raises(SystemExit) as exc_info:
            worker_with_job._run_job_via_supervisor(edge_job.command, error_file_path)

        assert exc_info.value.code == 1
        assert error_file_path.exists()
        assert "Supervise failed" in error_file_path.read_text()

    @patch("airflow.executors.base_executor.BaseExecutor.run_workload", autospec=True)
    @pytest.mark.skipif(not hasattr(os, "fork"), reason="Requires the fork start method")
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow >= 3.3.0 where BaseExecutor.run_workload is used"
    )
    def test_fork_child_exits_nonzero_when_supervisor_raises(
        self,
        mock_run_workload,
        worker_with_job: EdgeWorker,
        tmp_path: Path,
    ):
        """
        A supervisor exception must make the forked child terminate with a non-zero exit code so the
        parent's Job.is_success reports the failure.
        """
        import multiprocessing

        mock_run_workload.side_effect = RuntimeError("supervisor crashed")
        worker_with_job.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        edge_job = worker_with_job.jobs.pop().edge_job
        error_file_path = tmp_path / "fork-error.log"

        # Use the fork context explicitly so the child inherits the patched run_workload in memory.
        process = multiprocessing.get_context("fork").Process(
            target=worker_with_job._run_job_via_supervisor,
            kwargs={"workload": edge_job.command, "error_file_path": error_file_path},
        )
        process.start()
        process.join(timeout=30)

        # With ``return 1`` this would have been 0; ``sys.exit(1)`` propagates the non-zero code.
        assert process.exitcode == 1
        # And the parent's success check therefore reports failure instead of a false success.
        job = Job(edge_job=edge_job, process=process, logfile=tmp_path / "file.log")  # type: ignore[arg-type]
        assert job.is_success is False
        # Confirm the non-zero exit came from the supervisor failure path (not an unrelated early error).
        assert error_file_path.exists()
        assert "supervisor crashed" in error_file_path.read_text()

    @pytest.mark.asyncio
    async def test_fetch_capability_is_not_overridden_by_sysinfo_hook(
        self, worker_with_job_and_sysinfo: EdgeWorker, mocker
    ):
        mocker.patch.object(
            worker_with_job_and_sysinfo,
            "extended_sysinfo",
            autospec=True,
            return_value={"supports_task_instance_uuid": False},
        )
        fetch = mocker.patch(
            "airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True, return_value=None
        )

        assert (await worker_with_job_and_sysinfo._get_sysinfo())["supports_task_instance_uuid"] is False
        await worker_with_job_and_sysinfo.fetch_and_run_job()

        fetch.assert_awaited_once_with(
            worker_with_job_and_sysinfo.hostname,
            worker_with_job_and_sysinfo.queues,
            worker_with_job_and_sysinfo.free_concurrency,
            worker_with_job_and_sysinfo.team_name,
            supports_task_instance_uuid=True,
        )

    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._launch_job", autospec=True)
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_no_job(
        self,
        mock_launch_job,
        mock_jobs_fetch,
        worker_with_job: EdgeWorker,
    ):
        mock_jobs_fetch.return_value = None

        await worker_with_job.fetch_and_run_job()

        mock_jobs_fetch.assert_called_once()
        assert len(worker_with_job.jobs) == 1  # no new job added
        mock_launch_job.assert_not_called()

    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._launch_job", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch.object(Job, "is_running", property(lambda _: False))
    @patch.object(Job, "is_success", property(lambda _: True))
    @pytest.mark.asyncio
    @pytest.mark.parametrize("uuid_job", [False, True])
    async def test_fetch_and_run_job_one_job(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_launch_job,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
        uuid_job,
    ):
        worker_with_job.jobs.clear()
        task_instance_id = uuid4() if uuid_job else None
        edge_job = EdgeJobFetched(
            task_instance_id=task_instance_id,
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.side_effect = [edge_job, None]
        mock_launch_job.return_value = Job(edge_job, _MockProcess(), tmp_path / "mock.log")
        worker_with_job.concurrency = 1  # only one job at a time
        assert worker_with_job.free_concurrency == 1

        await worker_with_job.fetch_and_run_job()
        await worker_with_job._flush_job_reports()
        worker_with_job._collect_completed_jobs()
        await worker_with_job._flush_job_reports()

        mock_jobs_fetch.assert_called_once()
        fetch_args = mock_jobs_fetch.call_args
        assert fetch_args.args[3] is None  # team_name should be None
        mock_launch_job.assert_called_once_with(
            mock.ANY, edge_job, edge_job.command, Path(worker_with_job.base_log_folder, "mock.log")
        )
        assert mock_jobs_set_state.call_args_list == [
            call(edge_job.key, TaskInstanceState.RUNNING, task_instance_id=task_instance_id),
            call(edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=task_instance_id),
        ]
        mock_push_log_chunks.assert_called_once()
        assert not worker_with_job.jobs
        mock_logs_push.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="TestConnection workload requires Airflow 3.3+")
    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._launch_job", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch.object(Job, "is_running", property(lambda _: False))
    @patch.object(Job, "is_success", property(lambda _: True))
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_test_connection_has_no_log_path(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_launch_job,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        connection_test_id = str(MOCK_TEST_CONNECTION_COMMAND["connection_test_id"])
        edge_job = EdgeJobFetched(
            dag_id=TEST_CONNECTION_TAG,
            task_id=connection_test_id,
            run_id=f"{TEST_CONNECTION_TAG}-{connection_test_id}",
            map_index=-1,
            try_number=0,
            concurrency_slots=1,
            command=MOCK_TEST_CONNECTION_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.side_effect = [edge_job, None]
        mock_launch_job.return_value = Job(edge_job, _MockProcess(), tmp_path / "mock.log")
        worker_with_job.concurrency = 1

        await worker_with_job.fetch_and_run_job()
        await worker_with_job._flush_job_reports()
        worker_with_job._collect_completed_jobs()
        await worker_with_job._flush_job_reports()

        assert isinstance(edge_job.command, ConnectionTestWorkload)
        mock_launch_job.assert_called_once_with(
            worker_with_job,
            edge_job,
            edge_job.command,
            Path(worker_with_job.base_log_folder, f"{TEST_CONNECTION_TAG}/{connection_test_id}.log"),
        )
        assert mock_jobs_set_state.call_args_list == [
            call(edge_job.key, TaskInstanceState.RUNNING, task_instance_id=None),
            call(edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=None),
        ]
        mock_logs_push.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="TestConnection workload requires Airflow 3.3+")
    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._launch_job", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch.object(Job, "is_running", property(lambda _: False))
    @patch.object(Job, "is_success", property(lambda _: False))
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_test_connection_failure_does_not_push_logs(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_launch_job,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        connection_test_id = str(MOCK_TEST_CONNECTION_COMMAND["connection_test_id"])
        edge_job = EdgeJobFetched(
            dag_id=TEST_CONNECTION_TAG,
            task_id=connection_test_id,
            run_id=f"{TEST_CONNECTION_TAG}-{connection_test_id}",
            map_index=-1,
            try_number=0,
            concurrency_slots=1,
            command=MOCK_TEST_CONNECTION_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.side_effect = [edge_job, None]
        mock_launch_job.return_value = Job(edge_job, _MockProcess(returncode=1), tmp_path / "mock.log")
        worker_with_job.concurrency = 1

        await worker_with_job.fetch_and_run_job()
        await worker_with_job._flush_job_reports()
        worker_with_job._collect_completed_jobs()
        await worker_with_job._flush_job_reports()

        mock_logs_push.assert_not_called()
        assert mock_jobs_set_state.call_args_list[-1] == call(
            edge_job.key, TaskInstanceState.FAILED, task_instance_id=None
        )

    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_fork_failure_pushes_error_to_logs(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        task_instance_id = uuid4()
        edge_job = EdgeJobFetched(
            task_instance_id=task_instance_id,
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.return_value = edge_job
        worker_with_job.concurrency = 1
        process = _MockProcess(returncode=1)
        error_file_path = tmp_path / "fork-error.log"
        error_file_path.write_text(
            "Traceback (most recent call last):\n  ...\nRuntimeError: supervisor crashed\n"
        )
        launched_job = Job(edge_job, process, tmp_path / "mock.log", stderr_file_path=error_file_path)

        with patch.object(worker_with_job, "_launch_job", return_value=launched_job, autospec=True):
            await worker_with_job.fetch_and_run_job()
            await worker_with_job._flush_job_reports()
            worker_with_job._collect_completed_jobs()
            await worker_with_job._flush_job_reports()

        mock_jobs_fetch.assert_called_once()
        mock_push_log_chunks.assert_called_once()
        mock_jobs_set_state.assert_called_with(
            edge_job.key, TaskInstanceState.FAILED, task_instance_id=task_instance_id
        )
        log_chunk_data = mock_logs_push.call_args.kwargs["log_chunk_data"]
        assert "Task fork exited with code 1" in log_chunk_data
        assert "RuntimeError: supervisor crashed" in log_chunk_data
        assert not error_file_path.exists()

    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._launch_job", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch.object(Job, "is_running", property(lambda _: False))
    @patch.object(Job, "is_success", property(lambda _: False))
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_one_job_fail(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_launch_job,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        edge_job = EdgeJobFetched(
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.side_effect = [edge_job, None]
        mock_launch_job.return_value = Job(edge_job, _MockProcess(), tmp_path / "mock.log")
        worker_with_job.concurrency = 1  # only one job at a time
        assert worker_with_job.free_concurrency == 1

        await worker_with_job.fetch_and_run_job()
        await worker_with_job._flush_job_reports()
        worker_with_job._collect_completed_jobs()
        await worker_with_job._flush_job_reports()

        mock_jobs_fetch.assert_called_once()
        mock_launch_job.assert_called_once_with(
            mock.ANY, edge_job, edge_job.command, Path(worker_with_job.base_log_folder, "mock.log")
        )
        assert mock_jobs_set_state.call_count == 2
        mock_push_log_chunks.assert_called_once()
        assert not worker_with_job.jobs
        mock_logs_push.assert_called_once()

    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker._push_logs_in_chunks", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_subprocess_failure_pushes_stderr_to_logs(
        self,
        mock_logs_push,
        mock_push_log_chunks,
        mock_jobs_set_state,
        mock_jobs_fetch,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        edge_job = EdgeJobFetched(
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.return_value = edge_job
        worker_with_job.concurrency = 1
        process = _MockPopen(returncode=1, pid=5678)
        stderr_file_path = tmp_path / "subprocess-stderr.log"
        stderr_file_path.write_text("ModuleNotFoundError: No module named 'common'\n")
        launched_job = Job(edge_job, process, tmp_path / "mock.log", stderr_file_path=stderr_file_path)

        with patch.object(worker_with_job, "_launch_job", return_value=launched_job, autospec=True):
            await worker_with_job.fetch_and_run_job()
            await worker_with_job._flush_job_reports()
            worker_with_job._collect_completed_jobs()
            await worker_with_job._flush_job_reports()

        mock_jobs_fetch.assert_called_once()
        mock_push_log_chunks.assert_called_once()
        assert mock_jobs_set_state.call_args_list[-1].args[1] == TaskInstanceState.FAILED
        log_chunk_data = mock_logs_push.call_args.kwargs["log_chunk_data"]
        assert "Task subprocess exited with code 1" in log_chunk_data
        assert "ModuleNotFoundError: No module named 'common'" in log_chunk_data
        assert not stderr_file_path.exists()

    @patch(
        "airflow.providers.edge3.cli.worker.jobs_set_state",
        autospec=True,
        side_effect=ClientConnectionError("set state failed"),
    )
    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_retains_live_process_when_mark_running_fails(
        self,
        mock_jobs_fetch,
        mock_jobs_set_state,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        worker_with_job.concurrency = 1
        edge_job = EdgeJobFetched(
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.return_value = edge_job
        stderr_file_path = tmp_path / "cleanup-marker.log"
        stderr_file_path.write_text("cleanup me")
        process = _MockProcess(returncode=None, is_alive=True)
        launched_job = Job(
            edge_job,
            process,
            tmp_path / "mock.log",
            stderr_file_path=stderr_file_path,
        )

        with patch.object(worker_with_job, "_launch_job", autospec=True, return_value=launched_job):
            await worker_with_job.fetch_and_run_job()
        await worker_with_job._flush_job_reports()

        assert launched_job in worker_with_job.jobs
        assert launched_job.is_running
        assert worker_with_job.free_concurrency == 0
        assert stderr_file_path.exists()
        assert len(worker_with_job.pending_job_reports) == 1

        process._is_alive = False
        process.generated_returncode = 0
        worker_with_job._collect_completed_jobs()
        assert not worker_with_job.jobs
        assert worker_with_job.free_concurrency == 1
        assert not stderr_file_path.exists()
        report = next(iter(worker_with_job.pending_job_reports.values()))
        assert report.state == TaskInstanceState.SUCCESS

        mock_jobs_set_state.side_effect = None
        await worker_with_job._flush_job_reports()
        assert not worker_with_job.pending_job_reports
        mock_jobs_set_state.assert_awaited_with(
            edge_job.key, TaskInstanceState.SUCCESS, task_instance_id=edge_job.task_instance_id
        )

    @pytest.mark.parametrize(
        ("returncode", "workload_file_kept"),
        [pytest.param(None, True, id="running"), pytest.param(0, False, id="ended")],
    )
    def test_job_cleanup_keeps_workload_file_while_process_runs(
        self, returncode: int | None, workload_file_kept: bool, tmp_path: Path, worker_with_job: EdgeWorker
    ):
        stderr_file_path = tmp_path / "stderr.log"
        stderr_file_path.write_text("stderr")
        workload_file_path = tmp_path / "workload.json"
        workload_file_path.write_text("{}")
        job = Job(
            worker_with_job.jobs[0].edge_job,
            _MockPopen(returncode=returncode),
            tmp_path / "mock.log",
            stderr_file_path=stderr_file_path,
            workload_file_path=workload_file_path,
        )

        job.cleanup()

        assert not stderr_file_path.exists()
        assert workload_file_path.exists() is workload_file_kept

    @pytest.mark.parametrize(
        ("returncode", "expected_state", "expected_pushes"),
        [
            pytest.param(0, TaskInstanceState.SUCCESS, 1, id="success"),
            pytest.param(1, TaskInstanceState.FAILED, 2, id="failure"),
        ],
    )
    @patch("airflow.providers.edge3.cli.worker.jobs_fetch", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.jobs_set_state", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_fetch_and_run_job_reports_state_when_log_push_fails(
        self,
        mock_logs_push,
        mock_jobs_set_state,
        mock_jobs_fetch,
        returncode: int,
        expected_state: TaskInstanceState,
        expected_pushes: int,
        tmp_path: Path,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.jobs.clear()
        mock_logs_push.side_effect = ClientResponseError(
            request_info=RequestInfo(url=URL("mock.com"), method="POST", headers=None),  # type:ignore[arg-type]
            message="Internal Server Error",
            status=500,
            history=(),
        )
        edge_job = EdgeJobFetched(
            dag_id="test",
            task_id="test",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        )
        mock_jobs_fetch.return_value = edge_job
        worker_with_job.concurrency = 1
        worker_with_job.push_logs = True
        logfile = tmp_path / "mock.log"
        logfile.write_text("some log content")
        launched_job = Job(edge_job, _MockProcess(returncode=returncode), logfile)

        with patch.object(worker_with_job, "_launch_job", return_value=launched_job, autospec=True):
            await worker_with_job.fetch_and_run_job()
            await worker_with_job._flush_job_reports()
            worker_with_job._collect_completed_jobs()
            await worker_with_job._flush_job_reports()

        assert mock_logs_push.call_count == expected_pushes
        assert mock_jobs_set_state.call_args_list == [
            call(edge_job.key, TaskInstanceState.RUNNING, task_instance_id=None),
            call(edge_job.key, expected_state, task_instance_id=None),
        ]
        assert launched_job not in worker_with_job.jobs

    @time_machine.travel(datetime.now(), tick=False)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_push_logs_in_chunks(self, mock_logs_push, worker_with_job: EdgeWorker):
        job = worker_with_job.jobs[0]
        job.edge_job.task_instance_id = uuid4()
        await anyio.Path(job.logfile).write_text("some log content")
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job._push_logs_in_chunks(job)

        assert len(worker_with_job.jobs) == 1
        mock_logs_push.assert_called_once_with(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="some log content",
            task_instance_id=job.edge_job.task_instance_id,
        )

    @time_machine.travel(datetime.now(), tick=False)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_check_running_jobs_log_push_increment(self, mock_logs_push, worker_with_job: EdgeWorker):
        job = worker_with_job.jobs[0]
        aio_logfile = anyio.Path(job.logfile)
        await aio_logfile.write_text("hello ")
        job.logsize = (await aio_logfile.stat()).st_size
        await aio_logfile.write_text("hello world")
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job._push_logs_in_chunks(job)
        assert len(worker_with_job.jobs) == 1
        mock_logs_push.assert_called_once_with(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="world",
            task_instance_id=job.edge_job.task_instance_id,
        )

    @time_machine.travel(datetime.now(), tick=False)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @pytest.mark.asyncio
    async def test_check_running_jobs_log_push_chunks(self, mock_logs_push, worker_with_job: EdgeWorker):
        worker_with_job.push_log_chunk_size = 4

        job = worker_with_job.jobs[0]
        job.logfile.write_bytes("log1log2ülog3".encode("latin-1"))

        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job._push_logs_in_chunks(job)
        assert len(worker_with_job.jobs) == 1
        calls = mock_logs_push.call_args_list
        assert len(calls) == 4
        assert calls[0] == call(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="log1",
            task_instance_id=job.edge_job.task_instance_id,
        )
        assert calls[1] == call(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="log2",
            task_instance_id=job.edge_job.task_instance_id,
        )
        assert calls[2] == call(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="\\xfclog",
            task_instance_id=job.edge_job.task_instance_id,
        )
        assert calls[3] == call(
            task=job.edge_job.key,
            log_chunk_time=timezone.utcnow(),
            log_chunk_data="3",
            task_instance_id=job.edge_job.task_instance_id,
        )

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(ClientConnectionError("unavailable"), id="connection"),
            pytest.param(ClientOSError(111, "refused"), id="connection-os-error"),
            pytest.param(
                ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=503), id="unavailable"
            ),
        ],
    )
    async def test_log_push_resumes_from_unacknowledged_chunk(self, worker_with_job, mocker, error):
        job = worker_with_job.jobs[0]
        job.logfile.write_text("aaaabbbbcccc")
        worker_with_job.push_logs = True
        worker_with_job.push_log_chunk_size = 4
        logs = mocker.patch(
            "airflow.providers.edge3.cli.worker.logs_push",
            autospec=True,
            side_effect=[None, error, None, None],
        )
        assert not await worker_with_job._push_logs_in_chunks(job)
        assert job.logsize == 4
        assert await worker_with_job._push_logs_in_chunks(job)
        sent = [args.kwargs["log_chunk_data"] for args in logs.await_args_list]
        assert sent == ["aaaa", "bbbb", "bbbb", "cccc"]

    async def test_log_push_deadline_keeps_unacknowledged_logs(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.logfile.write_text("some log content")
        worker_with_job.push_logs = True
        worker_with_job.api_operation_timeout = 60
        entered = Event()
        deadlines: list[Timeout] = []

        def record_timeout(delay):
            deadlines.append(timeout(delay))
            return deadlines[-1]

        async def blocked_request(*args, **kwargs):
            entered.set()
            # Expire only now: reading the log file goes through threads and can outlast a short timeout.
            deadlines[-1].reschedule(get_running_loop().time())
            await Event().wait()

        upload_timeout = mocker.patch(
            "airflow.providers.edge3.cli.worker.timeout", autospec=True, side_effect=record_timeout
        )
        mocker.patch(
            "airflow.providers.edge3.cli.worker.logs_push", autospec=True, side_effect=blocked_request
        )
        await wait_for(worker_with_job._push_job_logs(job), timeout=5)
        upload_timeout.assert_called_once_with(60)
        assert entered.is_set()
        assert job.logsize == 0

    async def test_log_push_skips_rejected_chunk(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.logfile.write_text("aaaabbbb")
        worker_with_job.push_logs = True
        worker_with_job.push_log_chunk_size = 4
        error = ClientResponseError(mock.MagicMock(spec=RequestInfo), (), status=413)
        logs = mocker.patch(
            "airflow.providers.edge3.cli.worker.logs_push", autospec=True, side_effect=[error, None]
        )
        assert await worker_with_job._push_logs_in_chunks(job)
        assert [args.kwargs["log_chunk_data"] for args in logs.await_args_list] == ["aaaa", "bbbb"]
        assert job.logsize == 8

    async def test_log_chunks_are_limited_in_bytes_and_keep_characters_intact(self, worker_with_job, mocker):
        job = worker_with_job.jobs[0]
        job.logfile.write_text("abcüde€fg😀", encoding="utf-8")
        worker_with_job.push_logs = True
        worker_with_job.push_log_chunk_size = 4
        logs = mocker.patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
        await worker_with_job._push_logs_in_chunks(job)
        sent = [args.kwargs["log_chunk_data"] for args in logs.await_args_list]
        assert sent == ["abc", "üde", "€f", "g", "😀"]

    @patch("airflow.providers.edge3.cli.worker.logger", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.aio_open", side_effect=FileNotFoundError, autospec=True)
    @pytest.mark.asyncio
    async def test_push_logs_in_chunks_swallow_file_not_found_during_read(
        self,
        _mock_aio_open,
        mock_logs_push,
        mock_logger,
        worker_with_job: EdgeWorker,
    ):
        job = worker_with_job.jobs[0]
        await anyio.Path(job.logfile).write_text("some log content")
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job._push_logs_in_chunks(job)

        mock_logs_push.assert_not_called()
        mock_logger.exception.assert_called_once()

    @pytest.mark.parametrize(
        ("drain", "maintenance_mode", "jobs", "expected_state"),
        [
            pytest.param(False, False, False, EdgeWorkerState.IDLE, id="idle"),
            pytest.param(False, False, True, EdgeWorkerState.RUNNING, id="running_jobs"),
            pytest.param(False, True, False, EdgeWorkerState.MAINTENANCE_MODE, id="maintenance_no_job"),
            pytest.param(
                False, True, True, EdgeWorkerState.MAINTENANCE_PENDING, id="maintenance_running_jobs"
            ),
            pytest.param(True, False, False, EdgeWorkerState.OFFLINE, id="shut_down"),
            pytest.param(True, False, True, EdgeWorkerState.TERMINATING, id="terminating"),
            pytest.param(True, True, False, EdgeWorkerState.OFFLINE_MAINTENANCE, id="offline_maintenance"),
            pytest.param(True, True, True, EdgeWorkerState.TERMINATING, id="maintenance_shut_down"),
        ],
    )
    @patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
    async def test_heartbeat(
        self, mock_set_state, drain, maintenance_mode, jobs, expected_state, worker_with_job: EdgeWorker
    ):
        if not jobs:
            worker_with_job.jobs = []
        worker_with_job.drain = drain
        worker_with_job.maintenance_mode = maintenance_mode
        mock_set_state.return_value = WorkerSetStateReturn(
            state=EdgeWorkerState.RUNNING, queues=["queue1", "queue2"]
        )
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job.heartbeat()
        assert mock_set_state.call_args.args[1] == expected_state
        assert mock_set_state.call_args.kwargs.get("team_name") is None
        queue_list = worker_with_job.queues or []
        assert len(queue_list) == 2
        assert "queue1" in (queue_list)
        assert "queue2" in (queue_list)

    @patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
    async def test_heartbeat_adopts_remote_concurrency(self, mock_set_state, worker_with_job: EdgeWorker):
        worker_with_job.jobs = []
        worker_with_job.drain = False
        worker_with_job.maintenance_mode = False
        mock_set_state.return_value = WorkerSetStateReturn(
            state=EdgeWorkerState.IDLE, queues=None, concurrency=32
        )
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job.heartbeat()
        assert worker_with_job.concurrency == 32

    @patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
    async def test_heartbeat_no_concurrency_override_keeps_startup_value(
        self, mock_set_state, worker_with_job: EdgeWorker
    ):
        worker_with_job.jobs = []
        worker_with_job.drain = False
        worker_with_job.maintenance_mode = False
        original_concurrency = worker_with_job.concurrency
        mock_set_state.return_value = WorkerSetStateReturn(
            state=EdgeWorkerState.IDLE, queues=None, concurrency=None
        )
        with conf_vars({("edge", "api_url"): "https://invalid-api-test-endpoint"}):
            await worker_with_job.heartbeat()
        assert worker_with_job.concurrency == original_concurrency

    @patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
    async def test_version_mismatch(self, mock_set_state, worker_with_job):
        mock_set_state.side_effect = EdgeWorkerVersionException("")
        await worker_with_job.heartbeat()
        assert worker_with_job.drain

    @patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.time.monotonic", autospec=True)
    async def test_enforce_drain_timeout_disabled(
        self, mock_monotonic, mock_kill, worker_with_job: EdgeWorker
    ):
        worker_with_job.drain_timeout_sec = 0
        worker_with_job.drain = True
        worker_with_job.drain_started_at = 0.0
        mock_monotonic.return_value = 9999.0
        assert await worker_with_job._enforce_drain_timeout() is False
        mock_kill.assert_not_called()

    @patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.time.monotonic", autospec=True)
    async def test_enforce_drain_timeout_within_deadline(
        self, mock_monotonic, mock_kill, worker_with_job: EdgeWorker
    ):
        worker_with_job.drain_timeout_sec = 60
        worker_with_job.drain = True
        worker_with_job.drain_started_at = 100.0
        worker_with_job.jobs[0].process = mock.MagicMock(spec=Process, pid=4242)
        mock_monotonic.return_value = 120.0  # 20s < 60s
        assert await worker_with_job._enforce_drain_timeout() is False
        mock_kill.assert_not_called()

    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.time.monotonic", autospec=True)
    async def test_enforce_drain_timeout_sigterm_on_deadline(
        self, mock_monotonic, mock_kill, mock_logs_push, worker_with_job: EdgeWorker
    ):
        worker_with_job.drain_timeout_sec = 60
        worker_with_job.drain_kill_grace_sec = 30
        worker_with_job.drain = True
        worker_with_job.drain_started_at = 100.0
        worker_with_job.jobs[0].process = mock.MagicMock(spec=Process, pid=4242)
        mock_monotonic.return_value = 170.0  # 70s >= 60s, first trigger
        assert await worker_with_job._enforce_drain_timeout() is False
        mock_kill.assert_called_once_with(4242, signal.SIGTERM)
        assert worker_with_job.drain_timed_out is True
        assert worker_with_job.drain_kill_deadline == 200.0
        await gather(*worker_with_job.background_tasks)
        mock_logs_push.assert_called_once()
        assert "SIGTERM" in mock_logs_push.call_args.kwargs["log_chunk_data"]

    @patch("airflow.providers.edge3.cli.worker.logs_push", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.os.kill", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.time.monotonic", autospec=True)
    async def test_enforce_drain_timeout_sigkill_after_grace(
        self, mock_monotonic, mock_kill, mock_logs_push, worker_with_job: EdgeWorker
    ):
        worker_with_job.drain_timeout_sec = 60
        worker_with_job.drain_kill_grace_sec = 30
        worker_with_job.drain = True
        worker_with_job.drain_started_at = 100.0
        worker_with_job.drain_timed_out = True
        worker_with_job.drain_kill_deadline = 200.0
        worker_with_job.jobs[0].process = mock.MagicMock(spec=Process, pid=4242)
        mock_monotonic.return_value = 210.0  # past kill deadline
        assert await worker_with_job._enforce_drain_timeout() is True
        mock_kill.assert_called_once_with(4242, signal.SIGKILL)
        await gather(*worker_with_job.background_tasks)
        mock_logs_push.assert_called_once()
        assert "SIGKILL" in mock_logs_push.call_args.kwargs["log_chunk_data"]

    @pytest.mark.parametrize(
        "http_error",
        [
            pytest.param(404, id="HTTP 404 Not Found"),
            pytest.param(405, id="HTTP 405 Method Not Allowed"),
        ],
    )
    @patch("airflow.providers.edge3.cli.worker.worker_register", autospec=True)
    async def test_start_missing_apiserver(
        self, mock_register_worker, http_error, worker_with_job: EdgeWorker
    ):
        mock_register_worker.side_effect = ClientResponseError(
            request_info=RequestInfo(url=URL("mock.com"), method="GET", headers=None),  # type:ignore[arg-type]
            message=f"Something with {http_error}: Means API is not active",
            status=http_error,
            history=(),
        )
        with pytest.raises(SystemExit, match=r"API endpoint is not ready"):
            await worker_with_job.start()

    @patch("airflow.providers.edge3.cli.worker.worker_register", autospec=True)
    async def test_registration_is_not_limited_by_operation_timeout(
        self, mock_register_worker, worker_with_job: EdgeWorker, mocker
    ):
        async def register_slowly(*args, **kwargs):
            await sleep(0.05)
            return WorkerRegistrationReturn(last_update=timezone.utcnow())

        mock_register_worker.side_effect = register_slowly
        worker_with_job.api_operation_timeout = 0.01
        loop = mocker.patch.object(worker_with_job, "loop", autospec=True)
        mocker.patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
        await worker_with_job.start()
        loop.assert_awaited_once()

    @patch("airflow.providers.edge3.cli.worker.worker_register", autospec=True)
    async def test_start_server_error(self, mock_register_worker, worker_with_job: EdgeWorker):
        mock_register_worker.side_effect = ClientResponseError(
            request_info=RequestInfo(url=URL("mock.com"), method="GET", headers=None),  # type:ignore[arg-type]
            message="Something other error not FourhundretFour",
            status=500,
            history=(),
        )
        with pytest.raises(SystemExit, match=r"Something other"):
            await worker_with_job.start()

    @patch("airflow.providers.edge3.cli.worker.worker_register", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.EdgeWorker.loop", autospec=True)
    @patch("airflow.providers.edge3.cli.worker.worker_set_state", autospec=True)
    async def test_start_and_run_one(
        self, mock_set_state, mock_loop, mock_register, worker_with_job: EdgeWorker
    ):
        def stop_running(_):
            worker_with_job.drain = True
            worker_with_job.jobs = []

        mock_loop.side_effect = stop_running
        mock_register.side_effect = [WorkerRegistrationReturn(last_update=datetime.now())]

        await worker_with_job.start()

        mock_register.assert_called_once()
        register_args = mock_register.call_args.args
        assert register_args[4] is None  # team_name should be None
        mock_loop.assert_called_once()
        assert mock_set_state.call_count == 1

    @pytest.mark.parametrize(
        ("automatic_maintenance_on", "sysinfo_status", "expected_maintenance_mode"),
        [
            pytest.param("Warning", logging.INFO, False, id="Warning 20"),
            pytest.param("Warning", logging.WARNING, True, id="Warning 30"),
            pytest.param("Warning", logging.ERROR, True, id="Warning 40"),
            pytest.param("Error", logging.INFO, False, id="Error 20"),
            pytest.param("Error", logging.WARNING, False, id="Error 30"),
            pytest.param("Error", logging.ERROR, True, id="Error 40"),
            pytest.param("Gargelfu", logging.ERROR, False, id="Gargelfu 40"),
            pytest.param("Off", logging.ERROR, False, id="Off 40"),
            pytest.param(None, logging.ERROR, False, id="None 40"),
        ],
    )
    def test_adjust_maintenance_mode_based_on_sysinfo_on(
        self,
        automatic_maintenance_on: str,
        sysinfo_status: int,
        expected_maintenance_mode: bool,
        worker_with_job: EdgeWorker,
    ):
        worker_with_job.maintenance_mode = False
        worker_with_job.automatic_maintenance_on = (automatic_maintenance_on or "off").lower()
        worker_with_job._adjust_maintenance_mode_based_on_sysinfo({"status": sysinfo_status})
        assert worker_with_job.maintenance_mode is expected_maintenance_mode

    @pytest.mark.parametrize(
        ("automatic_maintenance_exit", "sysinfo_status", "expected_maintenance_mode"),
        [
            pytest.param("Info", logging.INFO, False, id="Info 20"),
            pytest.param("Info", logging.WARNING, True, id="Info 30"),
            pytest.param("Info", logging.ERROR, True, id="Info 40"),
            pytest.param("Warning", logging.INFO, False, id="Warning 20"),
            pytest.param("Warning", logging.WARNING, False, id="Warning 30"),
            pytest.param("Warning", logging.ERROR, True, id="Warning 40"),
            pytest.param("Gargelfu", logging.ERROR, True, id="Gargelfu 40"),
            pytest.param("Off", logging.ERROR, True, id="Off 40"),
            pytest.param(None, logging.ERROR, True, id="None 40"),
        ],
    )
    def test_adjust_maintenance_mode_based_on_sysinfo_exit(
        self,
        automatic_maintenance_exit: str,
        sysinfo_status: int,
        expected_maintenance_mode: bool,
        worker_with_job: EdgeWorker,
    ):
        # Set initial error status
        worker_with_job.automatic_maintenance_on = "warning"
        worker_with_job._adjust_maintenance_mode_based_on_sysinfo({"status": logging.ERROR})
        assert worker_with_job.maintenance_mode is True

        worker_with_job.automatic_maintenance_exit = (automatic_maintenance_exit or "off").lower()
        worker_with_job._adjust_maintenance_mode_based_on_sysinfo({"status": sysinfo_status})
        assert worker_with_job.maintenance_mode is expected_maintenance_mode

    def test_adjust_maintenance_mode_based_on_sysinfo_no_exit(self, worker_with_job: EdgeWorker):
        """Ensure maintenance is not automatically exited if made manually on, even if sysinfo status improves."""
        # Set initial error status
        worker_with_job.automatic_maintenance_exit = "warning"
        worker_with_job.maintenance_mode = True  # simulate manual maintenance mode activation
        worker_with_job.maintenance_comments = "Manually set for testing"

        worker_with_job._adjust_maintenance_mode_based_on_sysinfo({"status": logging.INFO})
        assert worker_with_job.maintenance_mode is True
        assert worker_with_job.maintenance_comments == "Manually set for testing"

    @pytest.mark.asyncio
    async def test_get_sysinfo(self, worker_with_job: EdgeWorker):
        concurrency = 8
        worker_with_job.concurrency = concurrency
        sysinfo = await worker_with_job._get_sysinfo()
        assert "airflow_version" in sysinfo
        assert "edge_provider_version" in sysinfo
        assert "python_version" in sysinfo
        assert "concurrency" in sysinfo
        assert "worker_start_time" in sysinfo
        assert sysinfo["worker_start_time"] == worker_with_job.worker_start_time
        assert sysinfo["status"] == logging.INFO
        assert "status_text" not in sysinfo  # is only defined if extended sysinfo provides this field
        assert sysinfo["concurrency"] == concurrency
        assert "supports_task_instance_uuid" not in sysinfo

    @pytest.mark.asyncio
    async def test_get_sysinfo_version_mismatch(self, worker_with_job: EdgeWorker):
        worker_with_job.versions_match = False  # Simulate version mismatch to verify sysinfo
        sysinfo = await worker_with_job._get_sysinfo()
        assert "airflow_version" in sysinfo
        assert "edge_provider_version" in sysinfo
        assert "python_version" in sysinfo
        assert "concurrency" in sysinfo
        assert "worker_start_time" in sysinfo
        assert sysinfo["worker_start_time"] == worker_with_job.worker_start_time
        assert sysinfo["status"] == logging.WARNING
        assert "status_text" in sysinfo

    @pytest.mark.asyncio
    async def test_get_sysinfo_extended(self, worker_with_job_and_sysinfo: EdgeWorker):
        concurrency = 42
        worker_with_job_and_sysinfo.concurrency = concurrency
        sysinfo = await worker_with_job_and_sysinfo._get_sysinfo()
        assert "airflow_version" in sysinfo
        assert "edge_provider_version" in sysinfo
        assert "python_version" in sysinfo
        assert "concurrency" in sysinfo
        assert "worker_start_time" in sysinfo
        assert sysinfo["worker_start_time"] == worker_with_job_and_sysinfo.worker_start_time
        assert "status" in sysinfo
        assert "status_text" in sysinfo
        assert "disk_free_gb" in sysinfo
        assert sysinfo["concurrency"] == concurrency

    @pytest.mark.db_test
    def test_list_edge_workers(self, mock_edgeworker: EdgeWorkerModel):
        mock_edgeworker.sysinfo = {"concurrency": 8, "free_concurrency": 3}
        args = self.parser.parse_args(["edge", "list-workers", "--output", "json"])
        with contextlib.redirect_stdout(StringIO()) as temp_stdout:
            with (
                patch("airflow.providers.edge3.cli.edge_command._check_valid_db_connection", autospec=True),
                patch(
                    "airflow.providers.edge3.models.edge_worker.get_registered_edge_hosts",
                    return_value=[mock_edgeworker],
                    autospec=True,
                ),
            ):
                edge_command.list_edge_workers(args)
                out = temp_stdout.getvalue()
                edge_workers = json.loads(out)
        for key in [
            "worker_name",
            "state",
            "queues",
            "jobs_active",
            "concurrency",
            "free_concurrency",
            "maintenance_comment",
        ]:
            assert key in edge_workers[0]
        assert any("test_edge_worker" in h["worker_name"] for h in edge_workers)
        # print_as stringifies scalars for json output
        assert edge_workers[0]["concurrency"] == "8"
        assert edge_workers[0]["free_concurrency"] == "3"

    @pytest.mark.db_test
    def test_list_edge_workers_passes_name_pattern(self, mock_edgeworker: EdgeWorkerModel):
        args = self.parser.parse_args(
            ["edge", "list-workers", "--output", "json", "--worker-name-pattern", "prod-*"]
        )
        with contextlib.redirect_stdout(StringIO()):
            with (
                patch("airflow.providers.edge3.cli.edge_command._check_valid_db_connection", autospec=True),
                patch(
                    "airflow.providers.edge3.models.edge_worker.get_registered_edge_hosts",
                    return_value=[mock_edgeworker],
                    autospec=True,
                ) as mock_get_hosts,
            ):
                edge_command.list_edge_workers(args)
        mock_get_hosts.assert_called_once_with(states=None, worker_name_pattern="prod-*", queues=None)

    @pytest.mark.db_test
    def test_list_edge_workers_passes_queues(self, mock_edgeworker: EdgeWorkerModel):
        args = self.parser.parse_args(["edge", "list-workers", "--output", "json", "--queues", "gpu,default"])
        with contextlib.redirect_stdout(StringIO()):
            with (
                patch("airflow.providers.edge3.cli.edge_command._check_valid_db_connection", autospec=True),
                patch(
                    "airflow.providers.edge3.models.edge_worker.get_registered_edge_hosts",
                    return_value=[mock_edgeworker],
                    autospec=True,
                ) as mock_get_hosts,
            ):
                edge_command.list_edge_workers(args)
        mock_get_hosts.assert_called_once_with(
            states=None, worker_name_pattern=None, queues=["gpu", "default"]
        )


class TestSignalHandling:
    """Regression tests for the SIGTERM-storm fix (Bug B)."""

    # Override the module-level ``pytestmark = [pytest.mark.asyncio]`` — these
    # tests are intentionally synchronous.
    pytestmark: list = []

    @staticmethod
    def _make_workload():
        # Pydantic coerces MOCK_COMMAND (dict) into a real ExecuteTask via
        # EdgeJobFetched's field validator, giving us a workload with
        # attribute access (``.ti.dag_id`` etc.) that the code path needs.
        return EdgeJobFetched(
            dag_id="test",
            task_id="test1",
            run_id="test",
            map_index=-1,
            try_number=1,
            concurrency_slots=1,
            command=MOCK_COMMAND,  # type: ignore[arg-type]
        ).command

    @staticmethod
    def _make_job(tmp_path: Path) -> Job:
        logfile = tmp_path / "job.log"
        logfile.touch()
        proc = mock.Mock(spec=Process, pid=12345)
        return Job(
            edge_job=EdgeJobFetched(
                dag_id="test",
                task_id="test1",
                run_id="test",
                map_index=-1,
                try_number=1,
                concurrency_slots=1,
                command=MOCK_COMMAND,  # type: ignore[arg-type]
            ),
            process=proc,
            logfile=logfile,
            logsize=0,
        )

    @pytest.fixture
    def worker_with_one_job(self, tmp_path: Path):
        worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
        worker.jobs = [self._make_job(tmp_path)]
        try:
            yield worker
        finally:
            worker.jobs = []

    def test_reset_parent_signal_state_clears_all_handlers(self):
        from airflow.providers.edge3.cli.worker import _reset_parent_signal_state

        original = {
            signal.SIGTERM: signal.getsignal(signal.SIGTERM),
            signal.SIGINT: signal.getsignal(signal.SIGINT),
            SIG_STATUS: signal.getsignal(SIG_STATUS),
        }
        sentinel = lambda *_: None
        signal.signal(signal.SIGTERM, sentinel)
        signal.signal(signal.SIGINT, sentinel)
        signal.signal(SIG_STATUS, sentinel)
        try:
            _reset_parent_signal_state()
            assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL
            assert signal.getsignal(signal.SIGINT) is signal.SIG_DFL
            assert signal.getsignal(SIG_STATUS) is signal.SIG_DFL
            assert signal.set_wakeup_fd(-1) == -1
        finally:
            for sig, prev in original.items():
                signal.signal(sig, prev)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="Test is for Airflow >= 3.3.0 where BaseExecutor.run_workload is used"
    )
    def test_run_job_via_supervisor_resets_signals_before_supervise(self, tmp_path):
        """Reset must run first: before ``os.setpgrp`` and before ``supervise``."""
        worker = EdgeWorker(str(tmp_path / "mock.pid"), "mock", None, 8)
        worker.__dict__["_execution_api_server_url"] = "https://mock-server/execution"
        order = []
        with (
            mock.patch(
                "airflow.providers.edge3.cli.worker._reset_parent_signal_state",
                side_effect=lambda: order.append("reset"),
                autospec=True,
            ),
            mock.patch("os.setpgrp", side_effect=lambda: order.append("setpgrp"), autospec=True),
            mock.patch(
                "airflow.executors.base_executor.BaseExecutor.run_workload",
                side_effect=lambda **_: (order.append("supervise"), 0)[1],
                autospec=True,
            ),
        ):
            with pytest.raises(SystemExit) as exc_info:
                worker._run_job_via_supervisor(
                    workload=self._make_workload(),
                    error_file_path=tmp_path / "fork-error.log",
                )
        assert exc_info.value.code == 0
        assert order == ["reset", "setpgrp", "supervise"]

    def test_shutdown_handler_is_idempotent(self, worker_with_one_job):
        with mock.patch("os.kill", autospec=True) as m_kill:
            worker_with_one_job.shutdown_handler()
            worker_with_one_job.shutdown_handler()
            worker_with_one_job.shutdown_handler()
        assert m_kill.call_count == 1
        assert worker_with_one_job.drain is True

    def test_shutdown_handler_does_not_call_setpgid(self, worker_with_one_job):
        with mock.patch("os.setpgid", autospec=True) as m_setpgid, mock.patch("os.kill", autospec=True):
            worker_with_one_job.shutdown_handler()
        m_setpgid.assert_not_called()

    def test_shutdown_handler_tolerates_dead_child(self, worker_with_one_job):
        with mock.patch("os.kill", side_effect=ProcessLookupError, autospec=True):
            worker_with_one_job.shutdown_handler()
        assert worker_with_one_job.drain is True


class TestEdgeJobFetchedSerialization:
    """Test that EdgeJobFetched serializes and deserializes with both ExecuteTask and ExecuteCallback."""

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The tests should be skipped for Airflow < 3.3")
    def test_serialize_with_execute_callback(self):
        fetched = EdgeJobFetched(
            dag_id=EXECUTE_CALLBACK_TAG,
            task_id="12345678-1234-5678-1234-567812345678",
            run_id=f"{EXECUTE_CALLBACK_TAG}-12345678-1234-5678-1234-567812345678",
            map_index=-1,
            try_number=0,
            concurrency_slots=1,
            command=MOCK_CALLBACK_COMMAND,  # type: ignore[arg-type]
        )
        serialized = fetched.model_dump_json()
        deserialized = EdgeJobFetched(**json.loads(serialized))

        assert deserialized.dag_id == EXECUTE_CALLBACK_TAG
        assert deserialized.command.type == EXECUTE_CALLBACK_TAG
        assert isinstance(deserialized.command, ExecuteCallback)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="TestConnection workload requires Airflow 3.3+")
    def test_serialize_with_test_connection(self):
        connection_test_id = MOCK_TEST_CONNECTION_COMMAND["connection_test_id"]
        fetched = EdgeJobFetched(
            dag_id=TEST_CONNECTION_TAG,
            task_id=connection_test_id,
            run_id=f"{TEST_CONNECTION_TAG}-{connection_test_id}",
            map_index=-1,
            try_number=0,
            concurrency_slots=1,
            command=MOCK_TEST_CONNECTION_COMMAND,  # type: ignore[arg-type]
        )
        serialized = fetched.model_dump_json()
        deserialized = EdgeJobFetched(**json.loads(serialized))

        assert deserialized.dag_id == TEST_CONNECTION_TAG
        assert deserialized.command.type == TEST_CONNECTION_TAG
        assert isinstance(deserialized.command, ConnectionTestWorkload)
