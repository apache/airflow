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

import inspect
import json
import logging
import os
import re
import selectors
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime
from operator import attrgetter
from random import randint
from textwrap import dedent
from time import sleep
from typing import TYPE_CHECKING, Any, get_args, get_type_hints
from unittest import mock
from unittest.mock import MagicMock, patch
from uuid import UUID

import httpx2
import msgspec
import psutil
import pytest
import structlog
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import get_current_span
from pytest_unordered import unordered
from structlog.typing import FilteringBoundLogger
from task_sdk import FAKE_BUNDLE, make_client
from task_sdk.execution_time import exec_probe_target
from uuid6 import uuid7

from airflow.executors.workloads import BundleInfo
from airflow.sdk import DAG, BaseOperator, task_group, timezone
from airflow.sdk._shared.secrets_masker import mask_secret
from airflow.sdk.api import client as sdk_client
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import (
    API_VERSION,
    AssetEventResponse,
    AssetProfile,
    AssetResponse,
    ConnectionResponse,
    DagRun,
    DagRunState,
    DagRunType,
    ExternalClearTargetPayload,
    HITLUser,
    LoopDecisionPayload,
    PreviousTIResponse,
    TaskInstance,
    TaskInstanceState,
    TIRunContext,
    VariableResponse,
)
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType, TaskAlreadyRunningError
from airflow.sdk.execution_time import supervisor, task_runner
from airflow.sdk.execution_time.comms import (
    AssetEventsResult,
    AssetResult,
    AssetsByAliasResult,
    AssetStateStoreResult,
    AwaitInputTask,
    ClearAssetStateStoreByName,
    ClearAssetStateStoreByUri,
    ClearTaskStateStore,
    CommsDecoder,
    ConnectionResult,
    CreateHITLDetailPayload,
    DagResult,
    DagRunResult,
    DagRunStateResult,
    DeferTask,
    DeleteAssetStateStoreByName,
    DeleteAssetStateStoreByUri,
    DeleteTaskStateStore,
    DeleteVariable,
    DeleteXCom,
    DRCount,
    ErrorResponse,
    GetAssetByName,
    GetAssetByUri,
    GetAssetEventByAsset,
    GetAssetEventByAssetAlias,
    GetAssetsByAlias,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetConnection,
    GetDag,
    GetDagRun,
    GetDagRunState,
    GetDRCount,
    GetHITLDetailResponse,
    GetPreviousDagRun,
    GetPreviousTI,
    GetPrevSuccessfulDagRun,
    GetTaskBreadcrumbs,
    GetTaskRescheduleStartDate,
    GetTaskStates,
    GetTaskStateStore,
    GetTICount,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    HITLDetailRequestResult,
    HITLDetailResponseResult,
    InactiveAssetsResult,
    MaskSecret,
    OKResponse,
    PreviousDagRunResult,
    PreviousTIResult,
    PrevSuccessfulDagRunResult,
    PutVariable,
    RescheduleTask,
    ResendLoggingFD,
    ResolveArgBindings,
    RetryTask,
    SentFDs,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetExecutionTimeout,
    SetRenderedFields,
    SetRenderedMapIndex,
    SetTaskStateStore,
    SetXCom,
    SkipDownstreamTasks,
    StartupDetails,
    SucceedTask,
    TaskBreadcrumbsResult,
    TaskRescheduleStartDate,
    TaskState,
    TaskStatesResult,
    TaskStateStoreResult,
    TICount,
    ToSupervisor,
    TriggerDagRun,
    UpdateDagRunNote,
    UpdateHITLDetail,
    ValidateInletsAndOutlets,
    VariableKeysResult,
    VariableResult,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
    _RequestFrame,
    _ResponseFrame,
)
from airflow.sdk.execution_time.coordinator import BaseCoordinator, TaskLaunchError
from airflow.sdk.execution_time.supervisor import (
    _IN_PROCESS_RESPONSE_SINK,
    SERVER_TERMINATED,
    ActivitySubprocess,
    InProcessSupervisorComms,
    InProcessTestSupervisor,
    ProcessTracker,
    WatchedSubprocess,
    _make_process_nondumpable,
    _remote_logging_conn,
    forward_to_log,
    in_process_api_server,
    make_buffered_socket_reader,
    process_log_messages_from_subprocess,
    set_supervisor_comms,
    supervise_task,
)
from airflow.sdk.execution_time.task_runner import run

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.xcom_backends import SerializeValueOnlyXCom

if TYPE_CHECKING:
    from collections.abc import Callable

    import kgb

    from airflow.sdk.definitions.context import Context

log = logging.getLogger(__name__)
TI_ID = uuid7()


def lineno():
    """Returns the current line number in our program."""
    return inspect.currentframe().f_back.f_lineno


def local_dag_bundle_cfg(path, name="my-bundle"):
    return {
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
            [
                {
                    "name": name,
                    "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                    "kwargs": {"path": str(path), "refresh_interval": 1},
                }
            ]
        )
    }


@pytest.fixture
def client_with_ti_start(make_ti_context):
    client = MagicMock(spec=sdk_client.Client)
    client.task_instances.start.return_value = make_ti_context()
    return client


@pytest.mark.usefixtures("disable_capturing")
class TestSupervisor:
    @pytest.mark.parametrize(
        ("server", "dry_run", "expectation"),
        [
            ("/execution/", False, pytest.raises(ValueError, match="Invalid execution API server URL")),
            ("", False, pytest.raises(ValueError, match="Invalid execution API server URL")),
            ("http://localhost:8080", True, pytest.raises(ValueError, match="Can only specify one of")),
            (None, True, nullcontext()),
            ("http://localhost:8080/execution/", False, nullcontext()),
            ("https://localhost:8080/execution/", False, nullcontext()),
        ],
    )
    def test_supervise(
        self,
        server,
        dry_run,
        expectation,
        test_dags_dir,
        client_with_ti_start,
    ):
        """
        Test that the supervisor validates server URL and dry_run parameter combinations correctly.
        """
        ti = TaskInstance(
            id=uuid7(),
            task_id="async",
            dag_id="super_basic_deferred_run",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )

        bundle_info = BundleInfo(name="my-bundle", version=None)

        kw = {
            "ti": ti,
            "dag_rel_path": "super_basic_deferred_run.py",
            "token": "",
            "bundle_info": bundle_info,
            "dry_run": dry_run,
            "server": server,
        }
        if isinstance(expectation, nullcontext):
            kw["client"] = client_with_ti_start

        with patch.dict(os.environ, local_dag_bundle_cfg(test_dags_dir, bundle_info.name)):
            with expectation:
                supervise_task(**kw)

    def test_supervise_task_logs_config_hint_on_connection_error(self, mocker, tmp_path):
        """Test that a connection failure reaching the Execution API is surfaced in the task
        log, naming the responsible config, and still propagates."""
        ti = TaskInstance(
            id=uuid7(),
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )
        server = "http://nonexistent-api-server:8080/execution/"
        coordinator = mocker.Mock(spec=BaseCoordinator)
        coordinator.execute_task.side_effect = httpx2.ConnectError("Name or service not known")
        mocker.patch(
            "airflow.sdk.execution_time.supervisor.get_coordinator_manager", autospec=True
        ).return_value.for_queue.return_value = coordinator

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}), pytest.raises(httpx2.ConnectError):
            supervise_task(
                ti=ti,
                dag_rel_path="c.py",
                token="",
                server=server,
                client=mocker.Mock(spec=sdk_client.Client),
                bundle_info=BundleInfo(name="my-bundle", version=None),
                log_path="attempt=1.log",
            )

        entries = [json.loads(line) for line in (tmp_path / "attempt=1.log").read_text().splitlines()]
        assert [(e["level"], e["event"]) for e in entries] == [("info", "::endgroup::"), ("error", mock.ANY)]
        assert "execution_api_server_url" in entries[1]["event"]
        assert "base_url" in entries[1]["event"]
        assert entries[1]["server"] == server


def _response_error(status: int, detail: dict[str, Any]) -> ServerResponseError:
    error = ServerResponseError.from_response(
        httpx2.Response(status, json={"detail": detail}, request=httpx2.Request("PATCH", "http://server/x"))
    )
    assert error is not None
    return error


class TestSuperviseTaskLaunchError:
    """A task whose runtime cannot be launched fails its try in the supervisor, with the reason."""

    LAUNCH_EVENT = "Cannot launch the task's runtime"

    @pytest.fixture
    def ti(self):
        return TaskInstance(
            id=uuid7(),
            task_id="extract",
            dag_id="etl",
            run_id="r",
            try_number=1,
            dag_version_id=uuid7(),
            queue="java",
        )

    @pytest.fixture
    def client(self, make_ti_context):
        client = MagicMock(spec=sdk_client.Client)
        client.task_instances.start.return_value = make_ti_context(should_retry=False)
        return client

    @pytest.fixture
    def upload_to_remote(self):
        with patch("airflow.sdk.log.upload_to_remote", autospec=True) as mock_upload:
            yield mock_upload

    def _supervise(
        self, client, ti, error: BaseException | Callable[..., Any], *, log_path: str | None = None
    ) -> int:
        coordinator = MagicMock(spec=BaseCoordinator)
        coordinator.execute_task.side_effect = error
        with patch.object(supervisor, "get_coordinator_manager", autospec=True) as mock_manager:
            mock_manager.return_value.for_queue.return_value = coordinator
            return supervise_task(
                ti=ti,
                bundle_info=BundleInfo(name="dags", version="v1"),
                dag_rel_path="etl.jar",
                token="",
                client=client,
                log_path=log_path,
            )

    def _read_task_log(self, tmp_path, log_path: str) -> list[dict[str, Any]]:
        return [json.loads(line) for line in (tmp_path / log_path).read_text().splitlines() if line]

    def test_fails_the_try_with_the_reason(self, client, ti, upload_to_remote):
        exit_code = self._supervise(client, ti, TaskLaunchError("no jar for 'extract'"))

        assert exit_code == 1
        client.task_instances.start.assert_called_once_with(ti.id, os.getpid(), mock.ANY)
        client.task_instances.finish.assert_called_once_with(
            id=ti.id,
            state=TaskInstanceState.FAILED,
            when=mock.ANY,
            rendered_map_index=None,
            retry_reason="no jar for 'extract'",
        )
        client.task_instances.retry.assert_not_called()

    def test_retries_the_try_when_the_task_has_retries_left(
        self, client, ti, make_ti_context, upload_to_remote
    ):
        client.task_instances.start.return_value = make_ti_context(should_retry=True, max_tries=2)

        exit_code = self._supervise(client, ti, TaskLaunchError("no jar for 'extract'"))

        assert exit_code == 1
        client.task_instances.retry.assert_called_once_with(
            ti.id, end_date=mock.ANY, rendered_map_index=None, retry_reason="no jar for 'extract'"
        )
        client.task_instances.finish.assert_not_called()

    def test_fails_the_try_of_an_error_that_is_not_retryable_even_with_retries_left(
        self, client, ti, make_ti_context, upload_to_remote
    ):
        client.task_instances.start.return_value = make_ti_context(should_retry=True, max_tries=2)

        exit_code = self._supervise(client, ti, TaskLaunchError("wrong coordinator", retryable=False))

        assert exit_code == 1
        client.task_instances.finish.assert_called_once_with(
            id=ti.id,
            state=TaskInstanceState.FAILED,
            when=mock.ANY,
            rendered_map_index=None,
            retry_reason="wrong coordinator",
        )
        client.task_instances.retry.assert_not_called()

    def test_writes_the_reason_to_the_task_log(self, client, ti, tmp_path, upload_to_remote):
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._supervise(client, ti, TaskLaunchError("no jar for 'extract'"), log_path="etl/extract.log")

        entries = self._read_task_log(tmp_path, "etl/extract.log")
        assert [(e["level"], e["event"], e["reason"]) for e in entries if "reason" in e] == [
            ("error", self.LAUNCH_EVENT, "no jar for 'extract'")
        ]

    def test_logs_the_cause_of_the_error(self, client, ti, tmp_path, upload_to_remote):
        try:
            try:
                raise OSError("disk gone")
            except OSError as cause:
                raise TaskLaunchError("cannot read the bundle") from cause
        except TaskLaunchError as e:
            error = e

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._supervise(client, ti, error, log_path="etl/extract.log")

        (entry,) = [e for e in self._read_task_log(tmp_path, "etl/extract.log") if "reason" in e]
        assert "disk gone" in json.dumps(entry["exception"])

    def test_truncates_the_reason_for_the_server_but_not_the_log(
        self, client, ti, tmp_path, upload_to_remote
    ):
        reason = "x" * 700

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._supervise(client, ti, TaskLaunchError(reason), log_path="etl/extract.log")

        assert client.task_instances.finish.call_args.kwargs["retry_reason"] == "x" * 500
        (entry,) = [e for e in self._read_task_log(tmp_path, "etl/extract.log") if "reason" in e]
        assert entry["reason"] == reason

    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("message", "expected"),
        [
            pytest.param(
                "cannot read https://user:hunter2-hunter2@git/repo",
                "cannot read https://user:***@git/repo",
                id="short",
            ),
            pytest.param("x" * 490 + "hunter2-hunter2", "x" * 490 + "***", id="across-the-cut"),
        ],
    )
    def test_redacts_a_masked_secret_in_the_reason_before_cutting_it(
        self, client, ti, tmp_path, upload_to_remote, message, expected
    ):
        def fail_with_a_secret(**kwargs):
            mask_secret("hunter2-hunter2")
            raise TaskLaunchError(message)

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._supervise(client, ti, fail_with_a_secret, log_path="etl/extract.log")

        assert client.task_instances.finish.call_args.kwargs["retry_reason"] == expected
        assert "hunter2" not in (tmp_path / "etl/extract.log").read_text()

    def test_uploads_the_task_log(self, client, ti, upload_to_remote):
        self._supervise(client, ti, TaskLaunchError("no jar"))

        upload_to_remote.assert_called_once_with(mock.ANY, ti)

    def test_uploads_the_task_log_when_reporting_the_state_fails(self, client, ti, upload_to_remote):
        client.task_instances.finish.side_effect = _response_error(500, {"reason": "boom"})

        with pytest.raises(ServerResponseError):
            self._supervise(client, ti, TaskLaunchError("no jar"))

        upload_to_remote.assert_called_once()

    def test_an_upload_failure_is_logged_and_not_raised(self, client, ti, tmp_path, upload_to_remote):
        upload_to_remote.side_effect = OSError("disk gone")

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            exit_code = self._supervise(client, ti, TaskLaunchError("no jar"), log_path="etl/extract.log")

        assert exit_code == 1
        client.task_instances.finish.assert_called_once()
        events = [e["event"] for e in self._read_task_log(tmp_path, "etl/extract.log")]
        assert "Failed to upload remote logs" in events

    @pytest.mark.parametrize(
        "should_retry", [pytest.param(False, id="finish"), pytest.param(True, id="retry")]
    )
    def test_a_conflict_on_the_state_is_logged_and_the_try_is_left_to_the_server(
        self, client, ti, make_ti_context, tmp_path, upload_to_remote, should_retry
    ):
        client.task_instances.start.return_value = make_ti_context(
            should_retry=should_retry, max_tries=2 if should_retry else 0
        )
        reported = client.task_instances.retry if should_retry else client.task_instances.finish
        reported.side_effect = _response_error(409, {"reason": "invalid_state"})

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            exit_code = self._supervise(client, ti, TaskLaunchError("no jar"), log_path="etl/extract.log")

        assert exit_code == 1
        reported.assert_called_once()
        events = [e["event"] for e in self._read_task_log(tmp_path, "etl/extract.log")]
        assert "Server rejected task outcome with a conflict. Discarding task outcome." in events
        upload_to_remote.assert_called_once()

    def test_a_cleared_task_reports_no_state_and_logs_it(self, client, ti, tmp_path, upload_to_remote):
        client.task_instances.start.side_effect = _response_error(
            409, {"reason": "invalid_state", "previous_state": "restarting"}
        )

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            exit_code = self._supervise(client, ti, TaskLaunchError("no jar"), log_path="etl/extract.log")

        assert exit_code == 1
        client.task_instances.finish.assert_not_called()
        client.task_instances.retry.assert_not_called()
        events = [e["event"] for e in self._read_task_log(tmp_path, "etl/extract.log")]
        assert "Server rejected task start because the task was cleared. Task process stopped." in events

    def test_logs_the_reason_to_the_supervisor_log(self, client, ti, captured_logs, upload_to_remote):
        self._supervise(client, ti, TaskLaunchError("no jar for 'extract'"))

        supervisor_entries = [e for e in captured_logs if e["event"] == self.LAUNCH_EVENT and "ti_id" in e]
        assert [(e["level"], e["ti_id"], e["reason"]) for e in supervisor_entries] == [
            ("warning", str(ti.id), "no jar for 'extract'")
        ]

    def test_a_task_already_running_elsewhere_propagates(self, client, ti, upload_to_remote):
        client.task_instances.start.side_effect = TaskAlreadyRunningError("already running")

        with pytest.raises(TaskAlreadyRunningError):
            self._supervise(client, ti, TaskLaunchError("no jar"))

        client.task_instances.finish.assert_not_called()

    def test_another_start_error_propagates(self, client, ti, upload_to_remote):
        client.task_instances.start.side_effect = _response_error(500, {"reason": "boom"})

        with pytest.raises(ServerResponseError):
            self._supervise(client, ti, TaskLaunchError("no jar"))

        client.task_instances.finish.assert_not_called()

    def test_other_errors_from_the_coordinator_are_not_reported_as_a_launch_failure(
        self, client, ti, upload_to_remote
    ):
        with pytest.raises(RuntimeError, match="boom"):
            self._supervise(client, ti, RuntimeError("boom"))

        client.task_instances.start.assert_not_called()


@pytest.mark.usefixtures("disable_capturing")
class TestWatchedSubprocess:
    @pytest.fixture(autouse=True)
    def disable_log_upload(self, spy_agency):
        spy_agency.spy_on(ActivitySubprocess._upload_logs, call_original=False)

    @pytest.fixture(autouse=True)
    def use_real_secrets_backends(self, monkeypatch):
        """
        Ensure that real secrets backend instances are used instead of mocks.

        This prevents Python 3.13 RuntimeWarning when hasattr checks async methods
        on mocked backends. The warning occurs because hasattr on AsyncMock creates
        unawaited coroutines.

        This fixture ensures test isolation when running in parallel with pytest-xdist,
        regardless of what other tests patch.
        """
        import importlib

        import airflow.sdk.execution_time.secrets.execution_api as execution_api_module
        from airflow.secrets.environment_variables import EnvironmentVariablesBackend

        fresh_execution_backend = importlib.reload(execution_api_module).ExecutionAPISecretsBackend

        # Ensure downstream imports see the restored class instead of any AsyncMock left by other tests
        import airflow.sdk.execution_time.secrets as secrets_package

        monkeypatch.setattr(secrets_package, "ExecutionAPISecretsBackend", fresh_execution_backend)

        monkeypatch.setattr(
            "airflow.sdk.execution_time.supervisor.ensure_secrets_backend_loaded",
            lambda: [EnvironmentVariablesBackend(), fresh_execution_backend()],
        )

    @pytest.mark.parametrize("outcome", ["abnormal", "failed", "retry", "skipped", "removed", "signal_retry"])
    def test_reports_exit_before_descendant_closes_stdout(
        self, outcome, tmp_path, monkeypatch, captured_logs, make_ti_context_dict
    ):
        """An exited task is reported while its descendant still holds stdout."""
        release = tmp_path / "release"
        fallback = tmp_path / "fallback"
        pid_file = tmp_path / "descendant-pid"
        printed = tmp_path / "printed"
        reports = []
        observed = threading.Event()
        reported = threading.Event()
        watchdog = None
        proc = None
        started = []
        expected_exit_code = {
            "abnormal": 1,
            "signal_retry": -signal.SIGKILL,
        }.get(outcome, 0)
        expected_state = {
            "abnormal": "failed",
            "failed": "failed",
            "retry": "up_for_retry",
            "signal_retry": "up_for_retry",
            "skipped": "skipped",
            "removed": "removed",
        }[outcome]
        original_register = ActivitySubprocess._register_pipe_readers

        def register(self, *args, **kwargs):
            started.append(self)
            return original_register(self, *args, **kwargs)

        monkeypatch.setattr(ActivitySubprocess, "_register_pipe_readers", register)
        original_service = ActivitySubprocess._service_subprocess
        monkeypatch.setattr(supervisor, "MIN_HEARTBEAT_INTERVAL", 0.1)
        monkeypatch.setattr(supervisor, "SOCKET_CLEANUP_TIMEOUT", 15.0)

        def subprocess_main():
            comms = CommsDecoder()
            comms._get_response()
            if outcome == "failed":
                comms.send(TaskState(state=TaskInstanceState.FAILED))
            elif outcome == "skipped":
                comms.send(TaskState(state=TaskInstanceState.SKIPPED))
            elif outcome == "removed":
                comms.send(TaskState(state=TaskInstanceState.REMOVED))
            elif outcome == "retry":
                comms.send(RetryTask(end_date=timezone.parse("2024-10-31T12:00:00Z")))
            script = """
import os, pathlib, sys, time
release, pid_file, printed = map(pathlib.Path, sys.argv[1:])
pid_file.write_text(str(os.getpid()))
deadline = time.monotonic() + 20
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
printed.touch()
print('late descendant output', flush=True)
"""
            subprocess.Popen(
                [sys.executable, "-c", script, str(release), str(pid_file), str(printed)],
                stdin=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            if outcome == "signal_retry":
                os.kill(os.getpid(), signal.SIGKILL)
            os._exit(1 if outcome == "abnormal" else 0)

        def service(self, *args, **kwargs):
            nonlocal watchdog
            result = original_service(self, *args, **kwargs)
            if self._exit_code is not None and list(self._open_sockets.values()) == ["stdout"]:
                observed.set()
                if watchdog is None:

                    def unblock_baseline():
                        if not reported.wait(3):
                            fallback.touch()
                            release.touch()

                    watchdog = threading.Thread(target=unblock_baseline)
                    watchdog.start()
            return result

        monkeypatch.setattr(ActivitySubprocess, "_service_subprocess", service)

        def handle_request(request):
            if request.url.path.endswith("/run"):
                return httpx2.Response(
                    200,
                    json={
                        **make_ti_context_dict(),
                        "should_retry": outcome == "signal_retry",
                        "max_tries": 2 if outcome == "signal_retry" else 0,
                    },
                )
            if request.url.path.endswith("/heartbeat"):
                return httpx2.Response(204)
            assert request.url.path.endswith("/state")
            reports.append(
                (
                    json.loads(request.content),
                    fallback.exists(),
                    observed.is_set(),
                    proc._exit_code,
                    printed.exists(),
                )
            )
            reported.set()
            release.touch()
            return httpx2.Response(204)

        try:
            proc = ActivitySubprocess.start(
                dag_rel_path=os.devnull,
                bundle_info=FAKE_BUNDLE,
                what=TaskInstance(
                    id=uuid7(),
                    task_id="task",
                    dag_id="dag",
                    run_id="run",
                    try_number=1,
                    dag_version_id=uuid7(),
                    queue="default",
                ),
                client=make_client(transport=httpx2.MockTransport(handle_request)),
                target=subprocess_main,
            )
            assert proc.wait() == expected_exit_code
            assert proc.wait() == expected_exit_code
            assert len(reports) == 1
            assert reports[0][0]["state"] == expected_state
            assert any(log.get("event") == "late descendant output" for log in captured_logs)
            assert not proc._open_sockets
            assert not proc.selector.get_map()
            if reports[0][1]:
                assert reports[0][2], "fallback requires stdout-only observation"
            assert not reports[0][1], "state report followed fallback release"
            assert reports[0][3] == expected_exit_code
            assert not reports[0][4], "descendant output preceded the report"
        finally:
            reported.set()
            release.touch()
            proc = proc or (started[0] if started else None)
            if proc is not None:
                if proc._exit_code is None:
                    proc.kill(signal.SIGKILL, force=True)
                    proc._check_subprocess_exit()
                proc._cleanup_open_sockets()
                proc.selector.close()
            if watchdog is not None:
                watchdog.join(timeout=5)
            if pid_file.exists():
                try:
                    descendant = psutil.Process(int(pid_file.read_text()))
                    descendant.wait(timeout=5)
                except psutil.TimeoutExpired:
                    descendant.kill()
                    descendant.wait(timeout=5)
                except psutil.NoSuchProcess:
                    pass

    def test_slow_state_report_drains_large_descendant_output(
        self, tmp_path, monkeypatch, captured_logs, make_ti_context_dict
    ):
        release = tmp_path / "release"
        pid_file = tmp_path / "pid"
        payload = "large-log-" + "x" * 32768
        reports = []
        started = []
        original_register = ActivitySubprocess._register_pipe_readers

        def register(self, *args, **kwargs):
            started.append(self)
            return original_register(self, *args, **kwargs)

        monkeypatch.setattr(ActivitySubprocess, "_register_pipe_readers", register)
        monkeypatch.setattr(supervisor, "MIN_HEARTBEAT_INTERVAL", 0.05)
        monkeypatch.setattr(supervisor, "SOCKET_CLEANUP_TIMEOUT", 0.5)

        def subprocess_main():
            CommsDecoder()._get_response()
            script = """
import os, pathlib, sys, time
release, pid_file = map(pathlib.Path, sys.argv[1:])
pid_file.write_text(str(os.getpid()))
deadline = time.monotonic() + 15
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
print('large-log-' + 'x' * 32768, flush=True)
"""
            subprocess.Popen(
                [sys.executable, "-c", script, str(release), str(pid_file)],
                stdin=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            os._exit(1)

        def handle_request(request):
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=make_ti_context_dict())
            if request.url.path.endswith("/heartbeat"):
                return httpx2.Response(204)
            assert request.url.path.endswith("/state")
            reports.append(json.loads(request.content))
            release.touch()
            sleep(1.0)  # Make this PATCH exceed the socket cleanup budget.
            return httpx2.Response(204)

        proc = None
        try:
            proc = ActivitySubprocess.start(
                dag_rel_path=os.devnull,
                bundle_info=FAKE_BUNDLE,
                what=TaskInstance(
                    id=uuid7(),
                    task_id="task",
                    dag_id="dag",
                    run_id="run",
                    try_number=1,
                    dag_version_id=uuid7(),
                    queue="default",
                ),
                client=make_client(transport=httpx2.MockTransport(handle_request)),
                target=subprocess_main,
            )
            assert proc.wait() == 1
            assert proc.wait() == 1
            assert len(reports) == 1
            assert [entry["event"] for entry in captured_logs if entry.get("event") == payload] == [payload]
        finally:
            release.touch()
            proc = proc or (started[0] if started else None)
            if proc is not None:
                if proc._exit_code is None:
                    proc.kill(signal.SIGKILL, force=True)
                    proc._check_subprocess_exit()
                proc._cleanup_open_sockets()
                proc.selector.close()
            if pid_file.exists():
                try:
                    descendant = psutil.Process(int(pid_file.read_text()))
                    descendant.wait(timeout=5)
                except psutil.TimeoutExpired:
                    descendant.kill()
                    descendant.wait(timeout=5)
                except psutil.NoSuchProcess:
                    pass

    @pytest.mark.parametrize("outcome", ["abnormal", "retry"])
    @pytest.mark.parametrize("second_status", [204, 404, 410])
    def test_state_response_loss_uses_sdk_retry_without_supervisor_replay(
        self, second_status, outcome, monkeypatch, captured_logs, make_ti_context_dict
    ):
        requests = []
        uploads = []
        monkeypatch.setattr(sdk_client.Client._request_with_retry.retry, "wait", lambda _: 0)
        monkeypatch.setattr(ActivitySubprocess, "_upload_logs", lambda self: uploads.append(self.id))

        def subprocess_main():
            comms = CommsDecoder()
            comms._get_response()
            if outcome == "retry":
                comms.send(
                    RetryTask(
                        end_date=timezone.parse("2024-10-31T12:00:00Z"),
                        retry_delay_seconds=17,
                        retry_reason="response loss",
                    )
                )
            print("transport-test-output", flush=True)
            os._exit(0 if outcome == "retry" else 1)

        def handle_request(request):
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=make_ti_context_dict())
            if request.url.path.endswith("/heartbeat"):
                return httpx2.Response(204)
            assert request.url.path.endswith("/state")
            requests.append((request.method, str(request.url), request.content))
            if len(requests) == 1:
                raise httpx2.ReadTimeout("response lost after simulated commit", request=request)
            return httpx2.Response(
                second_status, json={"detail": "archived"} if second_status != 204 else None
            )

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="task",
                dag_id="dag",
                run_id="run",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            target=subprocess_main,
        )
        try:
            if second_status != 204:
                with pytest.raises(ServerResponseError) as raised:
                    proc.wait()
                assert raised.value.response.status_code == second_status
            else:
                assert proc.wait() == (0 if outcome == "retry" else 1)
            assert proc.wait() == (0 if outcome == "retry" else 1)
            assert len(requests) == 2
            assert requests[0] == requests[1]
            if outcome == "retry":
                assert json.loads(requests[0][2])["retry_reason"] == "response loss"
            assert uploads == [proc.id]
            assert any(entry.get("event") == "transport-test-output" for entry in captured_logs)
        finally:
            if proc._exit_code is None:
                proc.kill(signal.SIGKILL, force=True)
                proc._check_subprocess_exit()
            proc._cleanup_open_sockets()
            proc.selector.close()

    def test_buffered_retry_after_exit_wins_over_inferred_failure(
        self, tmp_path, monkeypatch, make_ti_context_dict
    ):
        release = tmp_path / "exit-observed"
        pid_file = tmp_path / "helper-pid"
        reports = []
        original_service = ActivitySubprocess._service_subprocess
        monkeypatch.setattr(supervisor, "MIN_HEARTBEAT_INTERVAL", 0.05)
        monkeypatch.setattr(supervisor, "SOCKET_CLEANUP_TIMEOUT", 5.0)

        def subprocess_main():
            comms = CommsDecoder()
            comms._get_response()
            msg = RetryTask(
                end_date=timezone.parse("2024-10-31T12:00:00Z"),
                retry_delay_seconds=17,
                retry_reason="buffered retry",
            )
            frame = comms._make_frame(msg).as_bytes()
            os.write(0, frame[:1])
            pid = os.fork()
            if pid == 0:
                try:
                    os.close(1)
                    os.close(2)
                    pid_file.write_text(str(os.getpid()))
                    deadline = time.monotonic() + 10
                    while not release.exists() and time.monotonic() < deadline:
                        sleep(0.01)
                    os.write(0, frame[1:])
                    os.read(0, 4096)
                finally:
                    os._exit(0)
            os._exit(1)

        def service(self, *args, **kwargs):
            result = original_service(self, *args, **kwargs)
            if self._exit_code is not None:
                release.touch()
            return result

        monkeypatch.setattr(ActivitySubprocess, "_service_subprocess", service)

        def handle_request(request):
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=make_ti_context_dict())
            if request.url.path.endswith("/heartbeat"):
                return httpx2.Response(204)
            assert release.exists()
            reports.append(json.loads(request.content))
            return httpx2.Response(204)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="task",
                dag_id="dag",
                run_id="run",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            target=subprocess_main,
        )
        try:
            assert proc.wait() == 1
            assert proc.wait() == 1
            assert len(reports) == 1
            assert reports[0]["state"] == "up_for_retry"
            assert reports[0]["retry_delay_seconds"] == 17
            assert reports[0]["retry_reason"] == "buffered retry"
            assert reports[0]["end_date"].startswith("2024-10-31T12:00:00")
        finally:
            release.touch()
            if proc._exit_code is None:
                proc.kill(signal.SIGKILL, force=True)
                proc._check_subprocess_exit()
            proc._cleanup_open_sockets()
            proc.selector.close()
            if pid_file.exists():
                try:
                    helper = psutil.Process(int(pid_file.read_text()))
                    helper.wait(timeout=5)
                except psutil.TimeoutExpired:
                    helper.kill()
                    helper.wait(timeout=5)
                except psutil.NoSuchProcess:
                    pass

    def test_startup_exception_cleans_started_task_and_descendant(
        self, tmp_path, monkeypatch, make_ti_context_dict
    ):
        pid_file = tmp_path / "child-pid"
        captured = []
        original = ActivitySubprocess._on_child_started

        def fail_after_child_started(self, **kwargs):
            captured.append(self)
            original(self, **kwargs)
            deadline = time.monotonic() + 10
            while not pid_file.exists() and time.monotonic() < deadline:
                sleep(0.01)
            assert pid_file.exists()
            raise RuntimeError("injected startup exception")

        monkeypatch.setattr(ActivitySubprocess, "_on_child_started", fail_after_child_started)

        def subprocess_main():
            CommsDecoder()._get_response()
            script = "import os,pathlib,sys,time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(15)"
            subprocess.Popen(
                [sys.executable, "-c", script, str(pid_file)],
                stdin=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            sleep(15)

        def handle_request(request):
            assert request.url.path.endswith("/run")
            return httpx2.Response(200, json=make_ti_context_dict())

        try:
            with pytest.raises(RuntimeError, match="injected startup exception"):
                ActivitySubprocess.start(
                    dag_rel_path=os.devnull,
                    bundle_info=FAKE_BUNDLE,
                    what=TaskInstance(
                        id=uuid7(),
                        task_id="task",
                        dag_id="dag",
                        run_id="run",
                        try_number=1,
                        dag_version_id=uuid7(),
                        queue="default",
                    ),
                    client=make_client(transport=httpx2.MockTransport(handle_request)),
                    target=subprocess_main,
                )
        finally:
            if captured:
                proc = captured[0]
                proc.kill(signal.SIGKILL, force=True)
                proc._check_subprocess_exit()
                proc._cleanup_open_sockets()
                assert proc._exit_code is not None
                assert not proc._open_sockets
                assert not proc.selector.get_map()
                proc.selector.close()
            if pid_file.exists():
                try:
                    descendant = psutil.Process(int(pid_file.read_text()))
                    descendant.wait(timeout=5)
                except psutil.TimeoutExpired:
                    descendant.kill()
                    descendant.wait(timeout=5)
                except psutil.NoSuchProcess:
                    pass
        assert len(captured) == 1
        assert pid_file.exists()

    def test_reading_from_pipes(self, captured_logs, time_machine, client_with_ti_start):
        def subprocess_main():
            # This is run in the subprocess!

            # Ensure we follow the "protocol" and get the startup message before we do anything else
            CommsDecoder()._get_response()

            import logging
            import warnings

            print("I'm a short message")
            sys.stdout.write("Message ")
            print("stderr message", file=sys.stderr)
            # We need a short sleep for the main process to process things. I worry this timing will be
            # fragile, but I can't think of a better way. This lets the stdout be read (partial line) and the
            # stderr full line be read
            sleep(0.1)
            sys.stdout.write("split across two writes\n")

            logging.getLogger("airflow.foobar").error("An error message")

            warnings.warn("Warning should be appear from the correct callsite", stacklevel=1)

        line = lineno() - 2  # Line the error should be on

        instant = timezone.datetime(2024, 11, 7, 12, 34, 56, 78901)
        time_machine.move_to(instant, tick=False)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id="4d828a62-a417-4936-a7a6-2b3fabacecab",
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        rc = proc.wait()

        assert rc == 0
        assert captured_logs == unordered(
            [
                {
                    "logger": "task.stdout",
                    "event": "I'm a short message",
                    "level": "info",
                    "timestamp": "2024-11-07T12:34:56.078901Z",
                },
                {
                    "logger": "task.stderr",
                    "event": "stderr message",
                    "level": "error",
                    "timestamp": "2024-11-07T12:34:56.078901Z",
                },
                {
                    "logger": "task.stdout",
                    "event": "Message split across two writes",
                    "level": "info",
                    "timestamp": "2024-11-07T12:34:56.078901Z",
                },
                {
                    "event": "An error message",
                    "level": "error",
                    "logger": "airflow.foobar",
                    "timestamp": instant,
                    "loc": mock.ANY,
                },
                {
                    "category": "UserWarning",
                    "event": "Warning should be appear from the correct callsite",
                    "filename": __file__,
                    "level": "warning",
                    "lineno": line,
                    "logger": "py.warnings",
                    "timestamp": instant,
                },
            ]
        )

    @pytest.mark.flaky(reruns=3)
    def test_reopen_log_fd(self, captured_logs, client_with_ti_start):
        def subprocess_main():
            # This is run in the subprocess!

            # Ensure we follow the "protocol" and get the startup message before we do anything else
            comms = CommsDecoder()
            comms._get_response()

            logs = comms.send(ResendLoggingFD())
            assert isinstance(logs, SentFDs)
            logging.root.info("Log on old socket")
            with os.fdopen(logs.fds[0], "w") as fd:
                json.dump({"level": "info", "event": "Log on new socket"}, fp=fd)
                fd.write("\n")

        line = lineno() - 5  # Line the error should be on

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id="4d828a62-a417-4936-a7a6-2b3fabacecab",
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        rc = proc.wait()

        assert rc == 0
        assert captured_logs == unordered(
            [
                {
                    "event": "Log on new socket",
                    "level": "info",
                    "logger": "task",
                    "timestamp": mock.ANY,
                    # Since this is set as json, without filename or linno, we _should_ not add any.
                },
                {
                    "event": "Log on old socket",
                    "level": "info",
                    "logger": "root",
                    "timestamp": mock.ANY,
                    "loc": f"{os.path.basename(__file__)}:{line}",
                },
            ]
        )

    def test_on_kill_hook_called_when_sigkilled(
        self,
        client_with_ti_start,
        mocked_parse,
        make_ti_context,
        mock_supervisor_comms,
        create_runtime_ti,
        make_ti_context_dict,
        capfd,
    ):
        main_pid = os.getpid()
        ti_id = "4d828a62-a417-4936-a7a6-2b3fabacecab"

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/heartbeat":
                return httpx2.Response(
                    status_code=409,
                    json={
                        "detail": {
                            "reason": "not_running",
                            "message": "TI is no longer in the 'running' state. Task state might be externally set and task should terminate",
                            "current_state": "failed",
                        }
                    },
                )
            if request.url.path == f"/task-instances/{ti_id}/run":
                return httpx2.Response(200, json=make_ti_context_dict())
            return httpx2.Response(status_code=204)

        def subprocess_main():
            # Ensure we follow the "protocol" and get the startup message before we do anything
            CommsDecoder()._get_response()

            class CustomOperator(BaseOperator):
                def execute(self, context):
                    for i in range(1000):
                        print(f"Iteration {i}")
                        sleep(1)

                def on_kill(self) -> None:
                    print("On kill hook called!")

            task = CustomOperator(task_id="print-params")
            runtime_ti = create_runtime_ti(
                dag_id="c",
                task=task,
                conf={
                    "x": 3,
                    "text": "Hello World!",
                    "flag": False,
                    "a_simple_list": ["one", "two", "three", "actually one value is made per line"],
                },
            )
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

            assert os.getpid() != main_pid
            os.kill(os.getpid(), signal.SIGTERM)
            # Ensure that the signal is serviced before we finish and exit the subprocess.
            sleep(0.5)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=ti_id,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            target=subprocess_main,
        )

        proc.wait()
        captured = capfd.readouterr()
        assert "On kill hook called!" in captured.out

    def test_subprocess_sigkilled(self, client_with_ti_start):
        main_pid = os.getpid()

        def subprocess_main():
            # Ensure we follow the "protocol" and get the startup message before we do anything
            CommsDecoder()._get_response()

            assert os.getpid() != main_pid
            os.kill(os.getpid(), signal.SIGKILL)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id="4d828a62-a417-4936-a7a6-2b3fabacecab",
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        rc = proc.wait()

        assert rc == -9

    @pytest.mark.parametrize(
        "start_date",
        [
            pytest.param(None, id="start_date_is_none"),
            pytest.param(timezone.datetime(2025, 3, 28, tzinfo=timezone.utc), id="start_date_from_context"),
        ],
    )
    def test_last_chance_exception_handling(self, capfd, start_date, make_ti_context):
        def subprocess_main():
            # The real main() in task_runner catches exceptions! This is what would happen if we had a syntax
            # or import error for instance - a very early exception
            raise RuntimeError("Fake syntax error")

        mock_client = MagicMock(spec=sdk_client.Client)
        mock_client.task_instances.start.return_value = make_ti_context(start_date=start_date)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=mock_client,
            target=subprocess_main,
        )

        rc = proc.wait()

        assert rc == 126

        captured = capfd.readouterr()
        assert "Last chance exception handler" in captured.err
        assert "RuntimeError: Fake syntax error" in captured.err

    @pytest.mark.parametrize(
        "start_date",
        [
            pytest.param(timezone.datetime(2025, 3, 28, tzinfo=timezone.utc), id="start_date_from_context"),
            pytest.param(None, id="start_date_missing_in_context"),
        ],
    )
    def test_resume_start_date_from_context(self, mocker, make_ti_context, start_date, time_machine):
        """Verify that start_date from ti_context (e.g. for deferral resume) is used in the
        StartupDetails message instead of computing a new datetime.now(). This test is kept
        separate from test_last_chance_exception_handling as their purposes do not overlap.
        """
        fallback_now = timezone.datetime(2026, 1, 1, tzinfo=timezone.utc)
        time_machine.move_to(fallback_now, tick=False)

        mock_client = MagicMock(spec=sdk_client.Client)
        ti_context = make_ti_context()
        ti_context.start_date = start_date
        mock_client.task_instances.start.return_value = ti_context

        mock_send = mocker.patch.object(ActivitySubprocess, "send_msg", autospec=True)
        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=mock_client,
            target=lambda: None,
        )
        rc = proc.wait()
        assert rc == 0

        # The startup message is sent via send_msg(StartupDetails(...), request_id=0)
        startup_calls = [
            c for c in mock_send.call_args_list if len(c.args) > 1 and hasattr(c.args[1], "start_date")
        ]
        assert len(startup_calls) >= 1
        msg = startup_calls[0].args[1]
        expected_start_date = start_date or fallback_now
        assert msg.start_date == expected_start_date

    def test_regular_heartbeat(self, spy_agency: kgb.SpyAgency, monkeypatch, mocker, make_ti_context):
        """Test that the WatchedSubprocess class regularly sends heartbeat requests, up to a certain frequency"""
        import airflow.sdk.execution_time.supervisor

        monkeypatch.setattr(airflow.sdk.execution_time.supervisor, "MIN_HEARTBEAT_INTERVAL", 0.1)

        def subprocess_main():
            CommsDecoder()._get_response()

            for _ in range(5):
                print("output", flush=True)
                sleep(0.05)

        ti_id = uuid7()
        _ = mocker.patch.object(sdk_client.TaskInstanceOperations, "start", return_value=make_ti_context())

        spy = spy_agency.spy_on(sdk_client.TaskInstanceOperations.heartbeat)
        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=ti_id,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=sdk_client.Client(base_url="", dry_run=True, token=""),
            target=subprocess_main,
        )
        assert proc.wait() == 0
        assert spy.called_with(ti_id, pid=proc.pid)  # noqa: PGH005
        # The exact number we get will depend on timing behaviour, so be a little lenient
        assert 1 <= len(spy.calls) <= 4

    def test_no_heartbeat_in_overtime(self, spy_agency: kgb.SpyAgency, monkeypatch, mocker, make_ti_context):
        """Test that we don't try and send heartbeats for task that are in "overtime"."""
        import airflow.sdk.execution_time.supervisor

        monkeypatch.setattr(airflow.sdk.execution_time.supervisor, "MIN_HEARTBEAT_INTERVAL", 0.1)

        def subprocess_main():
            CommsDecoder()._get_response()

            for _ in range(5):
                print("output", flush=True)
                sleep(0.05)

        ti_id = uuid7()
        _ = mocker.patch.object(sdk_client.TaskInstanceOperations, "start", return_value=make_ti_context())

        @spy_agency.spy_for(ActivitySubprocess._on_child_started)
        def _on_child_started(self, *args, **kwargs):
            # Set it up so we are in overtime straight away
            self._terminal_state = TaskInstanceState.SUCCESS
            ActivitySubprocess._on_child_started.call_original(self, *args, **kwargs)

        heartbeat_spy = spy_agency.spy_on(sdk_client.TaskInstanceOperations.heartbeat)
        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=ti_id,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=sdk_client.Client(base_url="", dry_run=True, token=""),
            target=subprocess_main,
        )
        assert proc.wait() == 0
        spy_agency.assert_spy_not_called(heartbeat_spy)

    @pytest.mark.parametrize("log_to_file", [False, True])
    def test_run_simple_dag(
        self, test_dags_dir, captured_logs, time_machine, mocker, client_with_ti_start, tmp_path, log_to_file
    ):
        """Test running a simple DAG in a subprocess and capturing the output."""

        instant = timezone.datetime(2024, 11, 7, 12, 34, 56, 78901)
        time_machine.move_to(instant, tick=False)

        dagfile_path = test_dags_dir
        ti = TaskInstance(
            id=uuid7(),
            task_id="hello",
            dag_id="super_basic_run",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )

        bundle_info = BundleInfo(name="my-bundle", version=None)
        with patch.dict(os.environ, local_dag_bundle_cfg(test_dags_dir, bundle_info.name)):
            exit_code = supervise_task(
                ti=ti,
                dag_rel_path=dagfile_path,
                token="",
                server="",
                dry_run=True,
                client=client_with_ti_start,
                bundle_info=bundle_info,
                log_path=str(tmp_path / "task.log") if log_to_file else None,
            )
            assert exit_code == 0, captured_logs

        if log_to_file:
            records = [json.loads(line) for line in (tmp_path / "task.log").read_text().splitlines()]
            greeting = next(record for record in records if record.get("event") == "Hello World hello!")
            assert greeting["ti_id"] == str(ti.id)
            return

        # We should have a log from the task!
        assert {
            "logger": "task.stdout",
            "event": "Hello World hello!",
            "level": "info",
            "timestamp": "2024-11-07T12:34:56.078901Z",
        } in captured_logs

    def test_supervise_handles_deferred_task(
        self, test_dags_dir, captured_logs, time_machine, mocker, make_ti_context
    ):
        """
        Test that the supervisor handles a deferred task correctly.

        This includes ensuring the task starts and executes successfully, and that the task is deferred (via
        the API client) with the expected parameters.
        """
        instant = timezone.datetime(2024, 11, 7, 12, 34, 56, 0)

        ti = TaskInstance(
            id=uuid7(),
            task_id="async",
            dag_id="super_basic_deferred_run",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )

        # Create a mock client to assert calls to the client
        # We assume the implementation of the client is correct and only need to check the calls
        mock_client = mocker.Mock(spec=sdk_client.Client)
        mock_client.task_instances.start.return_value = make_ti_context()

        time_machine.move_to(instant, tick=False)
        current = 1_000_000.0

        def mock_monotonic():
            return current

        bundle_info = BundleInfo(name="my-bundle", version=None)
        with (
            patch.dict(os.environ, local_dag_bundle_cfg(test_dags_dir, bundle_info.name)),
            patch("airflow.sdk.execution_time.supervisor.time.monotonic", side_effect=mock_monotonic),
        ):
            exit_code = supervise_task(
                ti=ti,
                dag_rel_path="super_basic_deferred_run.py",
                token="",
                client=mock_client,
                bundle_info=bundle_info,
            )
        assert exit_code == 0, captured_logs

        # Validate calls to the client
        mock_client.task_instances.start.assert_called_once_with(ti.id, mocker.ANY, mocker.ANY)
        mock_client.task_instances.heartbeat.assert_called_once_with(ti.id, pid=mocker.ANY)
        mock_client.task_instances.defer.assert_called_once_with(
            ti.id,
            # Since the message as serialized in the client upon sending, we expect it to be already encoded
            DeferTask(
                classpath="airflow.providers.standard.triggers.temporal.DateTimeTrigger",
                next_method="execute_complete",
                trigger_kwargs={
                    "moment": {
                        "__classname__": "pendulum.datetime.DateTime",
                        "__version__": 2,
                        "__data__": {
                            "timestamp": 1730982899.0,
                            "tz": {
                                "__classname__": "builtins.tuple",
                                "__version__": 1,
                                "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                            },
                        },
                    },
                    "end_from_trigger": False,
                },
                trigger_timeout=None,
                next_kwargs={},
            ),
        )

        # We are asserting the log messages here to ensure the task ran successfully
        # and mainly to get the final state of the task matches one in the DB.
        assert {
            "exit_code": 0,
            "duration": 0.0,
            "final_state": "deferred",
            "event": "Workload finished",
            "workload_type": "ExecuteTask",
            "workload_id": str(ti.id),
            "timestamp": mocker.ANY,
            "level": "info",
            "logger": "supervisor",
            "loc": mocker.ANY,
        } in captured_logs

    @pytest.mark.parametrize("captured_logs", [logging.ERROR], indirect=True, ids=["log_level=error"])
    def test_state_conflict_on_heartbeat(self, captured_logs, monkeypatch, mocker, make_ti_context_dict):
        """
        Test that ensures that the Supervisor does not cause the task to fail if the Task Instance is no longer
        in the running state. Instead, it logs the error and terminates the task process if it
        might be running in a different state or has already completed -- or running on a different worker.

        Also verifies that the supervisor does not try to send the finish request (update_state) to the API server.
        """
        import airflow.sdk.execution_time.supervisor

        # Heartbeat every time around the loop
        monkeypatch.setattr(airflow.sdk.execution_time.supervisor, "MIN_HEARTBEAT_INTERVAL", 0.0)

        def subprocess_main():
            CommsDecoder()._get_response()
            sleep(5)
            # Shouldn't get here
            exit(5)

        ti_id = uuid7()

        # Track the number of requests to simulate mixed responses
        request_count = {"count": 0}

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/heartbeat":
                request_count["count"] += 1
                if request_count["count"] == 1:
                    # First request succeeds
                    return httpx2.Response(status_code=204)
                # Second request returns a conflict status code
                return httpx2.Response(
                    409,
                    json={
                        "reason": "not_running",
                        "message": "TI is no longer in the 'running' state. Task state might be externally set and task should terminate",
                        "current_state": "success",
                    },
                )
            if request.url.path == f"/task-instances/{ti_id}/run":
                return httpx2.Response(200, json=make_ti_context_dict())
            if request.url.path == f"/task-instances/{ti_id}/state":
                assert proc._process.wait(timeout=0) == -signal.SIGTERM
                payload = json.loads(request.content)
                assert payload["state"] == "server_terminated"
                assert payload["hostname"] == sdk_client.get_hostname()
                assert payload["pid"] == proc.pid
                request_count["stopped"] = request_count.get("stopped", 0) + 1
            # Return a 204 for all other requests
            return httpx2.Response(status_code=204)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            what=TaskInstance(
                id=ti_id,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            target=subprocess_main,
            bundle_info=FAKE_BUNDLE,
        )

        # Wait for the subprocess to finish -- it should have been terminated with SIGTERM
        assert proc.wait() == -signal.SIGTERM
        assert proc._exit_code == -signal.SIGTERM
        assert proc.final_state == "server_terminated"

        assert request_count["count"] == 2
        assert request_count["stopped"] == 1
        # Verify the error was logged
        assert captured_logs == [
            {
                "detail": {
                    "reason": "not_running",
                    "message": "TI is no longer in the 'running' state. Task state might be externally set and task should terminate",
                    "current_state": "success",
                },
                "event": "Server indicated the task shouldn't be running anymore",
                "level": "error",
                "status_code": 409,
                "logger": "supervisor",
                "timestamp": mocker.ANY,
                "ti_id": ti_id,
                "loc": mocker.ANY,
            },
            {
                "detail": {
                    "current_state": "success",
                    "message": "TI is no longer in the 'running' state. Task state might be externally set and task should terminate",
                    "reason": "not_running",
                },
                "event": "Server indicated the task shouldn't be running anymore. Terminating process",
                "level": "error",
                "logger": "task",
                "timestamp": mocker.ANY,
                "loc": mocker.ANY,
            },
            {
                "event": "Task killed!",
                "level": "error",
                "logger": "task",
                "timestamp": mocker.ANY,
                "loc": mocker.ANY,
            },
        ]

    @pytest.mark.parametrize(
        "msg",
        [
            SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
            TaskState(state=TaskInstanceState.FAILED),
            TaskState(state=TaskInstanceState.SKIPPED),
            RetryTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
            DeferTask(next_method="execute_complete", classpath="test.Trigger", trigger_kwargs={}),
            RescheduleTask(
                end_date=timezone.parse("2024-10-31T12:00:00Z"),
                reschedule_date=timezone.parse("2024-10-31T12:01:00Z"),
            ),
            AwaitInputTask(next_method="execute_complete"),
        ],
        ids=["success", "failure", "skipped", "retry", "defer", "reschedule", "await_input"],
    )
    @pytest.mark.parametrize(
        "detail",
        [
            {"reason": "invalid_state", "previous_state": "restarting"},
            {"reason": "invalid_state", "previous_state": "success"},
            {"reason": "running_elsewhere", "previous_state": "restarting"},
            "conflict",
        ],
        ids=["restarting", "success", "running_elsewhere", "unstructured"],
    )
    def test_conflicting_report_acknowledges_after_finalization(
        self, msg, detail, tmp_path, mocker, make_ti_context_dict
    ):
        """A rejected outcome must wait for finalization before acknowledging termination to the server."""
        finalized = tmp_path / "finalized"
        reports = []
        mocker.patch.object(supervisor, "MIN_HEARTBEAT_INTERVAL", 0.1)
        upload_logs = mocker.patch.object(ActivitySubprocess, "_upload_logs", autospec=True)

        def subprocess_main():
            comms = CommsDecoder()
            comms._get_response()
            comms.send(msg)
            finalized.touch()

        def handle_request(request):
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=make_ti_context_dict())
            if request.url.path.endswith("/heartbeat"):
                return httpx2.Response(204)
            assert request.url.path.endswith("/state")
            payload = json.loads(request.content)
            reports.append(payload["state"])
            if payload["state"] != SERVER_TERMINATED:
                return httpx2.Response(409, json={"detail": detail})
            assert proc._process.wait(timeout=0) == 0
            assert finalized.exists()
            assert payload["hostname"] == sdk_client.get_hostname()
            assert payload["pid"] == proc.pid
            return httpx2.Response(204)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            what=TaskInstance(
                id=uuid7(),
                task_id="task",
                dag_id="dag",
                run_id="run",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            target=subprocess_main,
            bundle_info=FAKE_BUNDLE,
        )

        assert proc.wait() == 0
        assert proc.final_state == SERVER_TERMINATED
        assert proc._pending_terminal_state_msg is None
        assert reports == [msg.state, SERVER_TERMINATED]
        assert proc.wait() == 0
        assert reports == [msg.state, SERVER_TERMINATED]
        upload_logs.assert_called_once_with(proc)

    def test_a_listener_that_hangs_after_a_park_is_stopped_and_the_task_stays_parked(
        self, test_dags_dir, mocker, monkeypatch, tmp_path, make_ti_context, captured_logs
    ):
        """A parked task's process gets the overtime limit; stopping it neither fails the task nor runs on_kill()."""
        on_kill_marker = tmp_path / "on_kill_ran"
        monkeypatch.setenv("ON_KILL_MARKER", str(on_kill_marker))
        mocker.patch.object(supervisor, "MIN_HEARTBEAT_INTERVAL", 0.1)
        mocker.patch.object(supervisor, "TASK_OVERTIME_THRESHOLD", 0.3)
        ti = TaskInstance(
            id=uuid7(),
            task_id="park",
            dag_id="awaiting_input_hanging_listener",
            run_id="r",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )
        mock_client = mocker.Mock(spec=sdk_client.Client)
        mock_client.task_instances.start.return_value = make_ti_context()
        bundle_info = BundleInfo(name="my-bundle", version=None)

        with patch.dict(os.environ, local_dag_bundle_cfg(test_dags_dir, bundle_info.name)):
            exit_code = supervise_task(
                ti=ti,
                dag_rel_path="awaiting_input_hanging_listener.py",
                token="",
                client=mock_client,
                bundle_info=bundle_info,
            )

        # The listener in the Dag file sleeps for 30 seconds; the supervisor ends the process.
        (finished,) = [entry for entry in captured_logs if entry["event"] == "Workload finished"]
        assert finished["exit_code"] == -signal.SIGKILL
        mock_client.task_instances.await_input.assert_called_once()
        # The park the server accepted stands: nothing reports the stopped process as a failure,
        # to the server or through the exit code an executor reads.
        mock_client.task_instances.finish.assert_not_called()
        assert exit_code == 0
        assert not on_kill_marker.exists()

    @pytest.mark.parametrize("ack_status", [204, 404, 409])
    def test_restarting_start_reports_stop_after_reaping(self, mocker, ack_status, captured_logs):
        ti_id = uuid7()
        start = mocker.spy(ActivitySubprocess, "start")
        requests = []

        def handle_request(request):
            requests.append(request.url.path)
            if request.url.path.endswith("/run"):
                return httpx2.Response(
                    409,
                    json={
                        "detail": {
                            "reason": "invalid_state",
                            "previous_state": "restarting",
                        }
                    },
                )
            assert request.url.path.endswith("/state")
            proc = start.spy_return
            assert proc._process.wait(timeout=0) == -signal.SIGKILL
            payload = json.loads(request.content)
            assert payload["state"] == SERVER_TERMINATED
            assert payload["hostname"] == sdk_client.get_hostname()
            assert payload["pid"] == proc.pid
            if ack_status == 404:
                return httpx2.Response(
                    404, json={"detail": {"reason": "not_found", "message": "Task Instance not found"}}
                )
            if ack_status == 409:
                return httpx2.Response(409, json={"detail": {"reason": "running_elsewhere"}})
            return httpx2.Response(ack_status)

        exit_code = supervise_task(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            token="",
            ti=TaskInstance(
                id=ti_id,
                task_id="task",
                dag_id="dag",
                run_id="run",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
        )
        assert exit_code == -signal.SIGKILL
        assert requests == [f"/task-instances/{ti_id}/run", f"/task-instances/{ti_id}/state"]
        assert start.spy_return.wait() == -signal.SIGKILL
        assert len(requests) == 2
        assert {
            "logger": "task",
            "level": "info",
            "event": "Server rejected task start because the task was cleared. Task process stopped.",
            "timestamp": mocker.ANY,
            "loc": mocker.ANY,
        } in captured_logs

    def test_start_raises_task_already_running_and_kills_subprocess(self):
        """Test that ActivitySubprocess.start() raises TaskAlreadyRunningError and kills the child
        when the API returns 409 with previous_state='running'."""
        ti_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/run":
                return httpx2.Response(
                    409,
                    json={
                        "detail": {
                            "reason": "invalid_state",
                            "message": "TI was not in a state where it could be marked as running",
                            "previous_state": "running",
                        }
                    },
                )
            return httpx2.Response(status_code=204)

        def subprocess_main():
            # Ensure we follow the "protocol" and get the startup message before we do anything
            CommsDecoder()._get_response()

        with pytest.raises(TaskAlreadyRunningError, match="already running"):
            ActivitySubprocess.start(
                dag_rel_path=os.devnull,
                bundle_info=FAKE_BUNDLE,
                what=TaskInstance(
                    id=ti_id,
                    task_id="b",
                    dag_id="c",
                    run_id="d",
                    try_number=1,
                    dag_version_id=uuid7(),
                    queue="default",
                ),
                client=make_client(transport=httpx2.MockTransport(handle_request)),
                target=subprocess_main,
            )

    def test_prepare_ti_context_leaves_listed_xcoms_to_python_task_runner(self, make_ti_context):
        """
        For Python tasks, the supervisor leaves the listed XComs to the Python task runner.

        The task runner deletes them with XCom.delete, a call that also purges them from the XCom backend.
        """
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append((request.method, request.url.path))
            return httpx2.Response(200, json={})

        proc = ActivitySubprocess(
            process_log=MagicMock(spec=FilteringBoundLogger),
            id=TI_ID,
            pid=12345,
            stdin=MagicMock(spec=socket.socket),
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            process=MagicMock(spec=psutil.Process),
        )
        ti_context = make_ti_context().model_copy(update={"xcom_keys_to_clear": ["return_value"]})
        ti = TaskInstance(
            id=TI_ID,
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        )

        try:
            prepared = proc._prepare_ti_context(ti, ti_context)
        finally:
            proc.selector.close()
        assert requests == []
        assert prepared is not None
        assert prepared.xcom_keys_to_clear == ["return_value"]

    def test_python_task_process_gets_the_listed_xcom_keys(self, mocker, make_ti_context):
        mock_client = MagicMock(spec=sdk_client.Client)
        mock_client.task_instances.start.return_value = make_ti_context().model_copy(
            update={"xcom_keys_to_clear": ["return_value"]}
        )
        mock_send = mocker.patch.object(ActivitySubprocess, "send_msg", autospec=True)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=mock_client,
            target=lambda: None,
        )
        assert proc.wait() == 0

        (startup,) = [c.args[1] for c in mock_send.call_args_list if isinstance(c.args[1], StartupDetails)]
        assert startup.ti_context.xcom_keys_to_clear == ["return_value"]
        mock_client.xcoms.delete.assert_not_called()

    @pytest.mark.parametrize("captured_logs", [logging.WARNING], indirect=True)
    def test_heartbeat_failures_handling(self, monkeypatch, mocker, captured_logs, time_machine):
        """
        Test that ensures the WatchedSubprocess kills the process after
        MAX_FAILED_HEARTBEATS are exceeded.
        """
        max_failed_heartbeats = 3
        min_heartbeat_interval = 5
        monkeypatch.setattr(
            "airflow.sdk.execution_time.supervisor.MAX_FAILED_HEARTBEATS", max_failed_heartbeats
        )
        monkeypatch.setattr(
            "airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", min_heartbeat_interval
        )

        mock_process = mocker.Mock()
        mock_process.pid = 12345

        # Mock the client heartbeat method to raise an exception
        mock_client_heartbeat = mocker.Mock(side_effect=Exception("Simulated heartbeat failure"))
        client = mocker.Mock()
        client.task_instances.heartbeat = mock_client_heartbeat

        # Patch the kill method at the class level so we can assert it was called with the correct signal
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")

        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=mock_process.pid,
            stdin=mocker.MagicMock(),
            client=client,
            process=mock_process,
        )
        current = min_heartbeat_interval

        def mock_monotonic():
            return current

        with patch(
            "airflow.sdk.execution_time.supervisor.time.monotonic",
            side_effect=mock_monotonic,
        ):
            time_now = timezone.datetime(2024, 11, 28, 12, 0, 0)
            time_machine.move_to(time_now, tick=False)

            # Simulate sending heartbeats and ensure the process gets killed after max retries
            for i in range(1, max_failed_heartbeats):
                proc._send_heartbeat_if_needed()
                assert proc.failed_heartbeats == i  # Increment happens after failure
                mock_client_heartbeat.assert_called_with(TI_ID, pid=mock_process.pid)

                # Ensure the retry log is present
                expected_log = {
                    "event": "Failed to send heartbeat. Will be retried",
                    "failed_heartbeats": i,
                    "ti_id": TI_ID,
                    "max_retries": max_failed_heartbeats,
                    "level": "warning",
                    "logger": "supervisor",
                    "timestamp": mocker.ANY,
                    "exc_info": mocker.ANY,
                    "loc": mocker.ANY,
                }

                assert expected_log in captured_logs

                # Advance time by `min_heartbeat_interval` to allow the next heartbeat
                # time_machine.shift(min_heartbeat_interval)
                current += min_heartbeat_interval

        # On the final failure, the process should be killed
        proc._send_heartbeat_if_needed()

        assert proc.failed_heartbeats == max_failed_heartbeats
        mock_kill.assert_called_once_with(signal.SIGTERM, force=True)
        mock_client_heartbeat.assert_called_with(TI_ID, pid=mock_process.pid)
        assert {
            "event": "Too many failed heartbeats; terminating process",
            "level": "error",
            "failed_heartbeats": max_failed_heartbeats,
            "logger": "supervisor",
            "timestamp": mocker.ANY,
            "loc": mocker.ANY,
        } in captured_logs

    @pytest.mark.parametrize(
        ("terminal_state", "task_end_time_monotonic", "overtime_threshold", "expected_kill"),
        [
            pytest.param(
                None,
                15.0,
                10,
                False,
                id="no_terminal_state",
            ),
            pytest.param(None, None, 10, False, id="execution_still_running"),
            pytest.param(None, 9.0, 10, True, id="finalization_without_reported_state"),
            pytest.param(None, 0.0, 10, True, id="finalization_started_at_zero"),
            pytest.param(TaskInstanceState.SUCCESS, 15.0, 10, False, id="below_threshold"),
            pytest.param(TaskInstanceState.SUCCESS, 9.0, 10, True, id="above_threshold"),
            pytest.param(TaskInstanceState.FAILED, 9.0, 10, True, id="above_threshold_failed_state"),
            pytest.param(TaskInstanceState.SKIPPED, 9.0, 10, True, id="above_threshold_skipped_state"),
            pytest.param(TaskInstanceState.SUCCESS, None, 20, False, id="task_end_datetime_none"),
            pytest.param(SERVER_TERMINATED, 9.0, 10, True, id="above_threshold_server_terminated"),
        ],
    )
    def test_overtime_handling(
        self,
        mocker,
        terminal_state,
        task_end_time_monotonic,
        overtime_threshold,
        expected_kill,
        monkeypatch,
    ):
        """Test handling of overtime under various conditions."""
        # Mock the kill method at the class level so we can assert it was called with the correct signal
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")

        # Mock the current monotonic time
        mocker.patch("time.monotonic", return_value=20.0)

        # Patch the task overtime threshold
        monkeypatch.setattr(
            "airflow.sdk.execution_time.supervisor.TASK_OVERTIME_THRESHOLD", overtime_threshold
        )

        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )

        # Set the terminal state and task end datetime
        mock_watched_subprocess._terminal_state = terminal_state
        mock_watched_subprocess._task_end_time_monotonic = task_end_time_monotonic

        # Call `wait` to trigger the overtime handling
        # This will call the `kill` method if the task has been running for too long
        mock_watched_subprocess._handle_process_overtime_if_needed()

        # Validate process kill behavior and log messages
        if expected_kill:
            reported = terminal_state not in (None, SERVER_TERMINATED)
            mock_kill.assert_called_once_with(signal.SIGTERM, force=True)
            mock_watched_subprocess.process_log.warning.assert_called_once_with(
                "Task success overtime reached; terminating process. "
                + ("The exit code from this kill does not change the reported state. " if reported else "")
                + "Modify `task_success_overtime` setting in [core] section of "
                "Airflow configuration to change this limit.",
                ti_id=TI_ID,
                reported_state=terminal_state if reported else None,
            )
            assert mock_watched_subprocess._overtime_killed
        else:
            mock_kill.assert_not_called()
            mock_watched_subprocess.process_log.warning.assert_not_called()

    def test_server_terminated_task_gets_killed_task_cleanup_time(self, mocker):
        mocker.patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 42.0)
        mocker.patch("airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", 0)
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")
        client = mocker.Mock()
        client.task_instances.heartbeat.side_effect = ServerResponseError.from_response(
            httpx2.Response(
                409,
                request=httpx2.Request("PUT", "http://server/heartbeat"),
                json={"detail": {"reason": "not_running", "current_state": "failed"}},
            )
        )
        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=client,
        )

        proc._send_heartbeat_if_needed()

        mock_kill.assert_called_once_with(signal.SIGTERM, force=True, escalation_delay=42.0)

    def test_execution_timeout_kills_task_that_does_not_stop(self, mocker):
        mocker.patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 5.0)
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        proc = self._start_activity_subprocess(mocker, execution_timeout=30.0)

        proc._handle_request(SetExecutionTimeout(timeout_seconds=30.0), log=mocker.Mock(), req_id=1)

        monotonic.return_value += 34
        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_not_called()

        monotonic.return_value += 1
        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_called_once_with(signal.SIGTERM, force=True, escalation_delay=5.0)
        proc.process_log.error.assert_called_once_with(
            "Task did not stop before execution_timeout elapsed; terminating process",
            timeout_seconds=30.0,
            grace_period_seconds=5.0,
        )

        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_called_once()

    @staticmethod
    def _start_activity_subprocess(mocker, *, execution_timeout):
        client = mocker.Mock()
        client.task_instances.start.return_value = TIRunContext.model_construct(
            should_retry=False, execution_timeout=execution_timeout
        )
        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=client,
        )
        mocker.patch.object(ActivitySubprocess, "send_msg", autospec=True)
        proc._on_child_started(
            ti=TaskInstance(
                id=TI_ID, task_id="b", dag_id="c", run_id="d", try_number=1, dag_version_id=uuid7()
            ),
            dag_rel_path="d.py",
            bundle_info=BundleInfo(name="my-bundle", version=None),
            sentry_integration="",
        )
        return proc

    def test_python_task_does_not_arm_execution_timeout_at_startup(self, mocker):
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        proc = self._start_activity_subprocess(mocker, execution_timeout=30.0)

        monotonic.return_value += 3600
        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_not_called()

    def test_set_execution_timeout_uses_task_process_value(self, mocker):
        mocker.patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 5.0)
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        proc = self._start_activity_subprocess(mocker, execution_timeout=3600.0)

        proc._handle_request(SetExecutionTimeout(timeout_seconds=30.0), log=mocker.Mock(), req_id=1)

        monotonic.return_value += 35
        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_called_once_with(signal.SIGTERM, force=True, escalation_delay=5.0)

    @pytest.mark.parametrize(
        ("terminal_state", "exit_code"),
        [
            pytest.param(TaskInstanceState.FAILED, None, id="terminal_state_reported"),
            pytest.param(None, 0, id="process_exited"),
        ],
    )
    def test_execution_timeout_not_enforced_once_task_is_over(self, mocker, terminal_state, exit_code):
        mocker.patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 5.0)
        mock_kill = mocker.patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill")
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        proc = self._start_activity_subprocess(mocker, execution_timeout=30.0)
        proc._handle_request(SetExecutionTimeout(timeout_seconds=30.0), log=mocker.Mock(), req_id=1)
        proc._terminal_state = terminal_state
        proc._exit_code = exit_code

        monotonic.return_value += 100
        proc._handle_execution_timeout_if_needed()

        mock_kill.assert_not_called()
        proc.process_log.error.assert_not_called()

    @pytest.mark.parametrize(
        ("stops_on_sigterm", "expected_exit_code"),
        [
            pytest.param(True, 0, id="task_reports_state_on_sigterm"),
            pytest.param(False, -signal.SIGKILL, id="task_ignores_sigterm"),
        ],
    )
    def test_execution_timeout_enforced_by_supervisor(
        self, stops_on_sigterm, expected_exit_code, mocker, captured_logs, client_with_ti_start
    ):
        mocker.patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 0.3)
        # Far longer than the test may take: the monitor loop has to wake up for the timeout on its own
        mocker.patch("airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", 30)

        def subprocess_main():
            import signal

            comms = CommsDecoder()
            comms._get_response()

            def _on_term(signum, frame):
                if stops_on_sigterm:
                    comms.send(TaskState(state=TaskInstanceState.FAILED, end_date=timezone.utcnow()))
                    exit(0)
                print("Ignoring SIGTERM", file=sys.stderr)

            signal.signal(signal.SIGTERM, _on_term)
            comms.send(SetExecutionTimeout(timeout_seconds=0.1))
            sleep(30)
            exit(5)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=TI_ID,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        started = time.monotonic()
        assert proc.wait() == expected_exit_code
        assert time.monotonic() - started < 10
        assert proc.final_state == TaskInstanceState.FAILED

        assert {
            "event": "Task did not stop before execution_timeout elapsed; terminating process",
            "level": "error",
            "timeout_seconds": 0.1,
            "grace_period_seconds": 0.3,
            "logger": "task",
            "timestamp": mocker.ANY,
            "loc": mocker.ANY,
        } in captured_logs

    @pytest.mark.parametrize(
        ("signal_to_raise", "log_pattern", "level"),
        (
            pytest.param(
                signal.SIGKILL,
                re.compile(r"Process terminated by signal. Likely out of memory error"),
                "critical",
                id="kill",
            ),
            pytest.param(
                signal.SIGTERM,
                re.compile(r"Process terminated by signal. For more information"),
                "error",
                id="term",
            ),
            pytest.param(
                signal.SIGSEGV,
                re.compile(r".*SIGSEGV \(Segmentation Violation\) signal indicates", re.DOTALL),
                "critical",
                id="segv",
            ),
        ),
    )
    def test_exit_by_signal(self, signal_to_raise, log_pattern, level, cap_structlog, client_with_ti_start):
        def subprocess_main():
            import faulthandler
            import os

            # Disable pytest fault handler
            if faulthandler.is_enabled():
                faulthandler.disable()

            # Ensure we follow the "protocol" and get the startup message before we do anything
            CommsDecoder()._get_response()

            os.kill(os.getpid(), signal_to_raise)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id="4d828a62-a417-4936-a7a6-2b3fabacecab",
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        rc = proc.wait()

        assert {
            "log_level": level,
            "event": log_pattern,
        } in cap_structlog
        assert rc == -signal_to_raise

    @pytest.mark.execution_timeout(3)
    def test_cleanup_sockets_after_delay(self, monkeypatch, mocker):
        """Supervisor should close sockets if EOF events are missed."""

        monkeypatch.setattr("airflow.sdk.execution_time.supervisor.SOCKET_CLEANUP_TIMEOUT", 1.0)

        mock_process = mocker.Mock(pid=12345)

        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=mock_process.pid,
            stdin=mocker.MagicMock(),
            client=mocker.MagicMock(),
            process=mock_process,
        )

        proc.selector = mocker.MagicMock()
        proc.selector.select.return_value = []

        proc._exit_code = 0
        # Create a fake placeholder in the open socket weakref
        mock_socket = mocker.MagicMock(spec=socket.socket)
        proc._open_sockets[mock_socket] = "test placeholder"
        proc._process_exit_monotonic = time.monotonic() - 2

        proc._monitor_subprocess()
        assert len(proc._open_sockets) == 0
        mock_socket.close.assert_called_once()
        # The selector stays open until ``wait()`` ends, so a socket made later can reuse the fd.
        proc.selector.unregister.assert_called_once_with(mock_socket)
        proc.selector.close.assert_not_called()
        proc.stdin.close.assert_called_once()

    def test_task_runner_starts_in_new_process_group(self, client_with_ti_start):
        """Regression test for #65505: the task-runner child must be placed in
        its own process group (PGID == its PID) so kill() can reach
        subprocesses the task-runner spawns via os.killpg(); without it, a
        venv/Popen child of the task-runner inherits the supervisor's process
        group and killpg would signal the supervisor too (or miss the
        grandchild entirely).

        The group must already exist when start() returns: the parent sets it
        too (double setpgid), closing the race where kill() runs before the
        child is first scheduled (e.g. task_instances.start() failing
        synchronously in _on_child_started).
        """

        def subprocess_main():
            CommsDecoder()._get_response()
            sleep(10)

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=uuid7(),
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )
        try:
            child_pgid = os.getpgid(proc.pid)
            assert child_pgid == proc.pid, (
                "Task-runner child must be its own process-group leader as soon "
                f"as start() returns. Got pgid={child_pgid}, pid={proc.pid}."
            )
            assert child_pgid != os.getpgid(0), (
                "Child's process group must differ from the supervisor's so "
                "os.killpg() from kill() does not signal the supervisor itself."
            )
        finally:
            proc.kill(signal.SIGKILL, force=True)
            proc.wait()

    def test_child_keeps_supervisor_process_group_by_default(self):
        """Subprocess types that don't opt in to new_process_group (DAG
        processor, triggerer, callbacks) must keep the supervisor's process
        group: they install their own signal handlers and expect direct,
        graceful signalling rather than group-wide delivery.
        """

        def subprocess_main():
            sleep(30)

        proc = WatchedSubprocess.start(id=uuid7(), target=subprocess_main)
        try:
            assert os.getpgid(proc.pid) == os.getpgid(0), (
                "Without new_process_group=True the child must stay in the supervisor's process group."
            )
        finally:
            proc.kill(signal.SIGKILL, force=True)


class TestWatchedSubprocessKill:
    @pytest.fixture
    def mock_process(self, mocker):
        return mocker.Mock(
            spec=ProcessTracker,
            pid=12345,
            ProcessNotFound=psutil.NoSuchProcess,
            TimeoutExpired=psutil.TimeoutExpired,
        )

    @pytest.fixture
    def watched_subprocess(self, mocker, mock_process):
        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            client=mocker.Mock(),
            process=mock_process,
            new_process_group=True,
        )
        # Mock the selector
        mock_selector = mocker.Mock(spec=selectors.DefaultSelector)
        mock_selector.select.return_value = []

        # Set the selector on the process
        proc.selector = mock_selector
        return proc

    def test_kill_process_already_exited(self, watched_subprocess, mock_process, mocker):
        """Test behavior when the process has already exited."""
        # When the process is gone, getpgid raises ProcessLookupError and the
        # kill() path falls back to send_signal on the dead psutil.Process.
        mocker.patch("os.getpgid", side_effect=ProcessLookupError)
        mock_process.wait.side_effect = psutil.NoSuchProcess(pid=1234)
        watched_subprocess.kill(signal.SIGINT, force=True)

        mock_process.send_signal.assert_called_once_with(signal.SIGINT)
        mock_process.wait.assert_called_once()
        assert watched_subprocess._exit_code == -1

    def test_kill_process_custom_signal(self, watched_subprocess, mock_process, mocker):
        """Test that the process is killed with the correct signal via killpg."""
        mock_getpgid = mocker.patch("os.getpgid", side_effect=lambda pid: 12345 if pid else 54321)
        mock_killpg = mocker.patch("os.killpg")
        mock_process.wait.return_value = 0

        signal_to_send = signal.SIGUSR1
        watched_subprocess.kill(signal_to_send, force=False)

        assert mock_getpgid.call_args_list == [mocker.call(12345), mocker.call(0)]
        mock_killpg.assert_called_once_with(12345, signal_to_send)
        mock_process.send_signal.assert_not_called()
        mock_process.wait.assert_called_once_with(timeout=0)

    def test_kill_signals_process_group(self, watched_subprocess, mock_process, mocker):
        """Regression test for #65505: kill() must signal the whole process
        group so subprocesses spawned by the task-runner (venv children,
        Docker exec, bash shells) are also reached.
        """
        mock_getpgid = mocker.patch("os.getpgid", side_effect=lambda pid: 12345 if pid else 54321)
        mock_killpg = mocker.patch("os.killpg")
        mock_process.wait.return_value = 0

        watched_subprocess.kill(signal.SIGTERM, force=False)

        assert mock_getpgid.call_args_list == [mocker.call(12345), mocker.call(0)]
        mock_killpg.assert_called_once_with(12345, signal.SIGTERM)
        mock_process.send_signal.assert_not_called()

    def test_kill_does_not_signal_supervisors_own_process_group(
        self, watched_subprocess, mock_process, mocker
    ):
        """If the child never made it into its own process group (setpgid
        failed, or the child died and its PID's group resolves to ours),
        os.killpg would signal the supervisor itself and every sibling in its
        group -- and no exception would be raised for the fallback to catch.
        kill() must detect the shared group and signal the child PID alone.
        """
        mocker.patch("os.getpgid", return_value=54321)
        mock_killpg = mocker.patch("os.killpg")
        mock_process.wait.return_value = 0

        watched_subprocess.kill(signal.SIGTERM, force=False)

        mock_killpg.assert_not_called()
        mock_process.send_signal.assert_called_once_with(signal.SIGTERM)

    def test_kill_signals_pid_only_without_new_process_group(self, mocker, mock_process):
        """Subprocess types that don't opt in to new_process_group (DAG
        processor, triggerer, callbacks) must be signalled directly, never
        via killpg.
        """
        proc = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            client=mocker.Mock(),
            process=mock_process,
        )
        mock_getpgid = mocker.patch("os.getpgid")
        mock_killpg = mocker.patch("os.killpg")
        mock_process.wait.return_value = 0

        proc.kill(signal.SIGTERM, force=False)

        mock_getpgid.assert_not_called()
        mock_killpg.assert_not_called()
        mock_process.send_signal.assert_called_once_with(signal.SIGTERM)

    @pytest.mark.parametrize("failing_call", ["getpgid", "killpg"])
    @pytest.mark.parametrize("exc", [ProcessLookupError, PermissionError])
    def test_kill_falls_back_to_send_signal_when_group_signal_fails(
        self, watched_subprocess, mock_process, mocker, failing_call, exc
    ):
        """If os.killpg or os.getpgid raises ProcessLookupError (group
        vanished, e.g. task already reaped) or PermissionError, fall back to
        signalling the task-runner PID directly via send_signal.
        """
        if failing_call == "getpgid":
            mocker.patch("os.getpgid", side_effect=exc)
            mock_killpg = mocker.patch("os.killpg")
        else:
            mocker.patch("os.getpgid", side_effect=lambda pid: 12345 if pid else 54321)
            mock_killpg = mocker.patch("os.killpg", side_effect=exc)
        mock_process.wait.return_value = 0

        watched_subprocess.kill(signal.SIGTERM, force=False)

        if failing_call == "getpgid":
            mock_killpg.assert_not_called()
        mock_process.send_signal.assert_called_once_with(signal.SIGTERM)

    @pytest.mark.parametrize(
        ("signal_to_send", "exit_after"),
        [
            pytest.param(
                signal.SIGINT,
                signal.SIGINT,
                id="SIGINT-success-without-escalation",
            ),
            pytest.param(
                signal.SIGINT,
                signal.SIGTERM,
                id="SIGINT-escalates-to-SIGTERM",
            ),
            pytest.param(
                signal.SIGINT,
                None,
                id="SIGINT-escalates-to-SIGTERM-then-SIGKILL",
            ),
            pytest.param(
                signal.SIGTERM,
                None,
                id="SIGTERM-escalates-to-SIGKILL",
            ),
            pytest.param(
                signal.SIGKILL,
                None,
                id="SIGKILL-success-without-escalation",
            ),
        ],
    )
    def test_kill_escalation_path(self, signal_to_send, exit_after, captured_logs, client_with_ti_start):
        def subprocess_main():
            import signal

            def _handler(sig, frame):
                print(f"Signal {sig} received", file=sys.stderr)
                if exit_after == sig:
                    sleep(0.1)
                    # We exit 0 as that's what task_runner.py tries hard to do. The only difference if we exit
                    # with non-zero is extra logs
                    exit(0)
                sleep(5)
                print("Should not get here")

            signal.signal(signal.SIGINT, _handler)
            signal.signal(signal.SIGTERM, _handler)
            try:
                CommsDecoder()._get_response()
                print("Ready")
                sleep(10)
            except Exception as e:
                print(e)
            # Shouldn't get here
            exit(5)

        ti_id = uuid7()

        proc = ActivitySubprocess.start(
            dag_rel_path=os.devnull,
            bundle_info=FAKE_BUNDLE,
            what=TaskInstance(
                id=ti_id,
                task_id="b",
                dag_id="c",
                run_id="d",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            client=client_with_ti_start,
            target=subprocess_main,
        )

        # Ensure we get one normal run, to give the proc time to register it's custom sighandler
        time.sleep(0.1)
        proc._service_subprocess(max_wait_time=1)
        proc.kill(signal_to_send=signal_to_send, escalation_delay=0.5, force=True)

        # Wait for the subprocess to finish
        assert proc.wait() == exit_after or -signal.SIGKILL
        exit_after = exit_after or signal.SIGKILL

        logs = [{"event": m["event"], "logger": m["logger"]} for m in captured_logs]
        expected_logs = [
            {"logger": "task.stdout", "event": "Ready"},
        ]
        # Work out what logs we expect to see
        if signal_to_send == signal.SIGINT:
            expected_logs.append({"logger": "task.stderr", "event": "Signal 2 received"})
        if signal_to_send == signal.SIGTERM or (
            signal_to_send == signal.SIGINT and exit_after != signal.SIGINT
        ):
            if signal_to_send == signal.SIGINT:
                expected_logs.append(
                    {
                        "event": "Process did not terminate in time; escalating",
                        "logger": "supervisor",
                    }
                )
            expected_logs.append({"logger": "task.stderr", "event": "Signal 15 received"})
        if exit_after == signal.SIGKILL:
            if signal_to_send in {signal.SIGINT, signal.SIGTERM}:
                expected_logs.append(
                    {
                        "event": "Process did not terminate in time; escalating",
                        "logger": "supervisor",
                    }
                )

        expected_logs.extend(({"event": "Process exited", "logger": "supervisor"},))
        assert logs == expected_logs

    def test_service_subprocess(self, watched_subprocess, mock_process, mocker):
        """Test `_service_subprocess` processes selector events and handles subprocess exit."""
        # Given

        # Mock file objects and handlers
        mock_stdout = mocker.Mock()
        mock_stderr = mocker.Mock()

        # Handlers for stdout and stderr
        mock_stdout_handler = mocker.Mock(return_value=False)  # Simulate EOF for stdout
        mock_stderr_handler = mocker.Mock(return_value=True)  # Continue processing for stderr

        mock_on_close = mocker.Mock()

        # Mock selector to return events
        mock_key_stdout = mocker.Mock(fileobj=mock_stdout, data=(mock_stdout_handler, mock_on_close))
        mock_key_stderr = mocker.Mock(fileobj=mock_stderr, data=(mock_stderr_handler, mock_on_close))
        watched_subprocess.selector.select.return_value = [(mock_key_stdout, None), (mock_key_stderr, None)]

        # Mock to simulate process exited successfully
        mock_process.wait.return_value = 0

        # Our actual test
        watched_subprocess._service_subprocess(max_wait_time=1.0)

        # Validations!
        # Validate selector interactions
        watched_subprocess.selector.select.assert_called_once_with(timeout=1.0)

        # Validate handler calls
        mock_stdout_handler.assert_called_once_with(mock_stdout)
        mock_stderr_handler.assert_called_once_with(mock_stderr)

        # Validate unregistering and closing of EOF file object
        mock_on_close.assert_called_once_with(mock_stdout)

        # Validate that `_check_subprocess_exit` is called
        mock_process.wait.assert_called_once_with(timeout=0)

    def test_max_wait_time_prevents_cpu_spike(self, watched_subprocess, mock_process, monkeypatch):
        """Test that max_wait_time calculation prevents CPU spike when heartbeat timeout is reached."""
        # Mock the configuration to reproduce the CPU spike scenario
        # Set heartbeat timeout to be very small relative to MIN_HEARTBEAT_INTERVAL
        monkeypatch.setattr("airflow.sdk.execution_time.supervisor.HEARTBEAT_TIMEOUT", 1)
        monkeypatch.setattr("airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", 10)

        # Set up a scenario where the last successful heartbeat was a long time ago
        # This will cause the heartbeat calculation to result in a negative value
        mock_process._last_successful_heartbeat = time.time() - 100  # 100 seconds ago

        # Mock process to still be alive (not exited)
        mock_process.wait.side_effect = psutil.TimeoutExpired(pid=12345, seconds=0)

        # Call _service_subprocess which is used in _monitor_subprocess
        # This tests the max_wait_time calculation directly
        watched_subprocess._service_subprocess(max_wait_time=0.005)  # Very small timeout to verify our fix

        # Verify that selector.select was called with a minimum timeout of 0.01
        # This proves our fix prevents the timeout=0 scenario that causes CPU spike
        watched_subprocess.selector.select.assert_called_once()
        call_args = watched_subprocess.selector.select.call_args
        timeout_arg = call_args[1]["timeout"] if "timeout" in call_args[1] else call_args[0][0]

        # The timeout should be at least 0.01 (our minimum), never 0
        assert timeout_arg >= 0.01, f"Expected timeout >= 0.01, got {timeout_arg}"

    @pytest.mark.parametrize(
        ("heartbeat_timeout", "min_interval", "heartbeat_ago", "expected_min_timeout"),
        [
            # Normal case: heartbeat is recent, should use calculated value
            pytest.param(30, 5, 5, 0.01, id="normal_heartbeat"),
            # Edge case: heartbeat timeout exceeded, should use minimum
            pytest.param(10, 20, 50, 0.01, id="heartbeat_timeout_exceeded"),
            # Bug reproduction case: timeout < interval, heartbeat very old
            pytest.param(5, 10, 100, 0.01, id="cpu_spike_scenario"),
        ],
    )
    def test_max_wait_time_calculation_edge_cases(
        self,
        watched_subprocess,
        mock_process,
        monkeypatch,
        heartbeat_timeout,
        min_interval,
        heartbeat_ago,
        expected_min_timeout,
    ):
        """Test max_wait_time calculation in various edge case scenarios."""
        monkeypatch.setattr("airflow.sdk.execution_time.supervisor.HEARTBEAT_TIMEOUT", heartbeat_timeout)
        monkeypatch.setattr("airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", min_interval)

        watched_subprocess._last_successful_heartbeat = time.time() - heartbeat_ago
        mock_process.wait.side_effect = psutil.TimeoutExpired(pid=12345, seconds=0)

        # Call the method and verify timeout is never less than our minimum
        watched_subprocess._service_subprocess(
            max_wait_time=999
        )  # Large value, should be overridden by calculation

        # Extract the timeout that was actually used
        watched_subprocess.selector.select.assert_called_once()
        call_args = watched_subprocess.selector.select.call_args
        actual_timeout = call_args[1]["timeout"] if "timeout" in call_args[1] else call_args[0][0]

        assert actual_timeout >= expected_min_timeout


@dataclass
class ClientMock:
    """Configuration for mocking client method calls."""

    method_path: str
    """Path to the client method to mock (e.g., 'connections.get', 'variables.set')."""

    args: tuple = field(default_factory=tuple)
    """Positional arguments the client method should be called with."""

    kwargs: dict = field(default_factory=dict)
    """Keyword arguments the client method should be called with."""

    response: Any = None
    """What the mocked client method should return when called."""


@dataclass
class RequestTestCase:
    """Test case data for request handling tests in `TestHandleRequest` class."""

    message: Any
    """The request message to send to the supervisor (e.g., GetConnection, SetXCom)."""

    test_id: str
    """Unique identifier for this test case, used in pytest parameterization."""

    client_mock: ClientMock | None = None
    """Client method mocking configuration. None for messages that don't require client calls."""

    expected_body: dict | None = None
    """Expected response body from supervisor. None if no response body expected."""

    mask_secret_args: tuple | None = None
    """Arguments that should be passed to the secret masker for redaction."""


# Test cases for request handling
REQUEST_TEST_CASES = [
    RequestTestCase(
        message=GetConnection(conn_id="test_conn"),
        test_id="get_connection",
        client_mock=ClientMock(
            method_path="connections.get",
            args=("test_conn",),
            response=ConnectionResult(
                conn_id="test_conn",
                conn_type="mysql",
                host=None,
                schema=None,
                login=None,
                password=None,
                port=None,
                extra=None,
            ),  # type: ignore[call-arg]
        ),
        expected_body={
            "conn_id": "test_conn",
            "conn_type": "mysql",
            "host": None,
            "schema": None,
            "login": None,
            "password": None,
            "port": None,
            "extra": None,
            "type": "ConnectionResult",
        },
    ),
    RequestTestCase(
        message=GetConnection(conn_id="test_conn"),
        test_id="get_connection_with_password",
        client_mock=ClientMock(
            method_path="connections.get",
            args=("test_conn",),
            response=ConnectionResult(
                conn_id="test_conn",
                conn_type="mysql",
                password="password",
                host=None,
                schema=None,
                login=None,
                port=None,
                extra=None,
            ),  # type: ignore[call-arg]
        ),
        expected_body={
            "conn_id": "test_conn",
            "conn_type": "mysql",
            "password": "password",
            "host": None,
            "schema": None,
            "login": None,
            "port": None,
            "extra": None,
            "type": "ConnectionResult",
        },
        mask_secret_args=("password",),
    ),
    RequestTestCase(
        message=GetConnection(conn_id="test_conn"),
        test_id="get_connection_with_alias",
        client_mock=ClientMock(
            method_path="connections.get",
            args=("test_conn",),
            response=ConnectionResult(
                conn_id="test_conn",
                conn_type="mysql",
                schema="mysql",
                host=None,
                login=None,
                password=None,
                port=None,
                extra=None,
            ),  # type: ignore[call-arg]
        ),
        expected_body={
            "conn_id": "test_conn",
            "conn_type": "mysql",
            "schema": "mysql",
            "host": None,
            "login": None,
            "password": None,
            "port": None,
            "extra": None,
            "type": "ConnectionResult",
        },
    ),
    RequestTestCase(
        message=GetVariable(key="test_key"),
        test_id="get_variable",
        client_mock=ClientMock(
            method_path="variables.get",
            args=("test_key",),
            response=VariableResult(key="test_key", value="test_value"),
        ),
        expected_body={"key": "test_key", "value": "test_value", "type": "VariableResult"},
        mask_secret_args=("test_value", "test_key"),
    ),
    RequestTestCase(
        message=PutVariable(key="test_key", value="test_value", description="test_description"),
        test_id="set_variable",
        client_mock=ClientMock(
            method_path="variables.set",
            args=("test_key", "test_value", "test_description"),
            response=OKResponse(ok=True),
        ),
    ),
    RequestTestCase(
        message=DeleteVariable(key="test_key"),
        test_id="delete_variable",
        client_mock=ClientMock(
            method_path="variables.delete",
            args=("test_key",),
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=GetVariableKeys(prefix="test_"),
        test_id="get_variable_keys",
        client_mock=ClientMock(
            method_path="variables.keys",
            kwargs={"prefix": "test_", "limit": 1000, "offset": 0},
            response=VariableKeysResult(keys=["test_key"], total_entries=1),
        ),
        expected_body={
            "keys": ["test_key"],
            "total_entries": 1,
            "type": "VariableKeysResult",
        },
    ),
    RequestTestCase(
        message=DeferTask(next_method="execute_callback", classpath="my-classpath"),
        test_id="patch_task_instance_to_deferred",
        client_mock=ClientMock(
            method_path="task_instances.defer",
            args=(TI_ID, DeferTask(next_method="execute_callback", classpath="my-classpath")),
        ),
    ),
    RequestTestCase(
        message=AwaitInputTask(next_method="execute_complete"),
        test_id="patch_task_instance_to_awaiting_input",
        client_mock=ClientMock(
            method_path="task_instances.await_input",
            args=(TI_ID, AwaitInputTask(next_method="execute_complete")),
        ),
    ),
    RequestTestCase(
        message=RescheduleTask(
            reschedule_date=timezone.parse("2024-10-31T12:00:00Z"),
            end_date=timezone.parse("2024-10-31T12:00:00Z"),
        ),
        test_id="patch_task_instance_to_up_for_reschedule",
        client_mock=ClientMock(
            method_path="task_instances.reschedule",
            args=(
                TI_ID,
                RescheduleTask(
                    reschedule_date=timezone.parse("2024-10-31T12:00:00Z"),
                    end_date=timezone.parse("2024-10-31T12:00:00Z"),
                ),
            ),
        ),
    ),
    RequestTestCase(
        message=GetXCom(dag_id="test_dag", run_id="test_run", task_id="test_task", key="test_key"),
        test_id="get_xcom",
        client_mock=ClientMock(
            method_path="xcoms.get",
            args=("test_dag", "test_run", "test_task", "test_key", None, False),
            kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
            response=XComResult(key="test_key", value="test_value"),
        ),
        expected_body={"key": "test_key", "value": "test_value", "type": "XComResult"},
    ),
    RequestTestCase(
        message=GetXCom(
            dag_id="test_dag", run_id="test_run", task_id="test_task", key="test_key", map_index=2
        ),
        test_id="get_xcom_map_index",
        client_mock=ClientMock(
            method_path="xcoms.get",
            args=("test_dag", "test_run", "test_task", "test_key", 2, False),
            kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
            response=XComResult(key="test_key", value="test_value"),
        ),
        expected_body={"key": "test_key", "value": "test_value", "type": "XComResult"},
    ),
    RequestTestCase(
        message=GetXCom(dag_id="test_dag", run_id="test_run", task_id="test_task", key="test_key"),
        test_id="get_xcom_not_found",
        client_mock=ClientMock(
            method_path="xcoms.get",
            args=("test_dag", "test_run", "test_task", "test_key", None, False),
            kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
            response=XComResult(key="test_key", value=None, type="XComResult"),
        ),
        expected_body={"key": "test_key", "value": None, "type": "XComResult"},
    ),
    RequestTestCase(
        message=GetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            include_prior_dates=True,
        ),
        test_id="get_xcom_include_prior_dates",
        client_mock=ClientMock(
            method_path="xcoms.get",
            args=("test_dag", "test_run", "test_task", "test_key", None, True),
            kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
            response=XComResult(key="test_key", value=None, type="XComResult"),
        ),
        expected_body={"key": "test_key", "value": None, "type": "XComResult"},
    ),
    RequestTestCase(
        message=GetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            region_id=UUID(int=7),
            region_index=1,
        ),
        test_id="get_xcom_in_a_named_region",
        client_mock=ClientMock(
            method_path="xcoms.get",
            args=("test_dag", "test_run", "test_task", "test_key", None, False),
            kwargs={"previous_iteration": False, "region_id": UUID(int=7), "region_index": 1},
            response=XComResult(key="test_key", value="value"),
        ),
        expected_body={"key": "test_key", "value": "value", "type": "XComResult"},
    ),
    RequestTestCase(
        message=SetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            value='{"key": "test_key", "value": {"key2": "value2"}}',
        ),
        client_mock=ClientMock(
            method_path="xcoms.set",
            args=(
                "test_dag",
                "test_run",
                "test_task",
                "test_key",
                '{"key": "test_key", "value": {"key2": "value2"}}',
                None,
            ),
            kwargs={
                "dag_result": False,
                "mapped_length": None,
            },
            response=OKResponse(ok=True),
        ),
        test_id="set_xcom",
    ),
    RequestTestCase(
        message=SetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            value='{"key": "test_key", "value": {"key2": "value2"}}',
            map_index=2,
        ),
        client_mock=ClientMock(
            method_path="xcoms.set",
            args=(
                "test_dag",
                "test_run",
                "test_task",
                "test_key",
                '{"key": "test_key", "value": {"key2": "value2"}}',
                2,
            ),
            kwargs={
                "dag_result": False,
                "mapped_length": None,
            },
            response=OKResponse(ok=True),
        ),
        test_id="set_xcom_with_map_index",
    ),
    RequestTestCase(
        message=SetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            value='{"key": "test_key", "value": {"key2": "value2"}}',
            map_index=2,
            mapped_length=3,
        ),
        client_mock=ClientMock(
            method_path="xcoms.set",
            args=(
                "test_dag",
                "test_run",
                "test_task",
                "test_key",
                '{"key": "test_key", "value": {"key2": "value2"}}',
                2,
            ),
            kwargs={
                "dag_result": False,
                "mapped_length": 3,
            },
            response=OKResponse(ok=True),
        ),
        test_id="set_xcom_with_map_index_and_mapped_length",
    ),
    RequestTestCase(
        message=SetXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            value='{"key": "test_key", "value": {"key2": "value2"}}',
            dag_result=True,
        ),
        client_mock=ClientMock(
            method_path="xcoms.set",
            args=(
                "test_dag",
                "test_run",
                "test_task",
                "test_key",
                '{"key": "test_key", "value": {"key2": "value2"}}',
                None,
            ),
            kwargs={
                "dag_result": True,
                "mapped_length": None,
            },
            response=OKResponse(ok=True),
        ),
        test_id="set_xcom_with_dag_result",
    ),
    RequestTestCase(
        message=DeleteXCom(
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            key="test_key",
            map_index=2,
        ),
        client_mock=ClientMock(
            method_path="xcoms.delete",
            args=("test_dag", "test_run", "test_task", "test_key", 2),
            response=OKResponse(ok=True),
        ),
        test_id="delete_xcom",
    ),
    RequestTestCase(
        message=RetryTask(
            end_date=timezone.parse("2024-10-31T12:00:00Z"), rendered_map_index="test retry task"
        ),
        test_id="up_for_retry",
    ),
    RequestTestCase(
        message=SetRenderedFields(rendered_fields={"field1": "rendered_value1", "field2": "rendered_value2"}),
        client_mock=ClientMock(
            method_path="task_instances.set_rtif",
            args=(TI_ID, {"field1": "rendered_value1", "field2": "rendered_value2"}),
            response=OKResponse(ok=True),
        ),
        test_id="set_rtif",
    ),
    RequestTestCase(
        message=SetExecutionTimeout(timeout_seconds=30.0),
        test_id="set_execution_timeout",
    ),
    RequestTestCase(
        message=SetRenderedMapIndex(rendered_map_index="Label: task_1"),
        client_mock=ClientMock(
            method_path="task_instances.set_rendered_map_index",
            args=(TI_ID, "Label: task_1"),
            response=OKResponse(ok=True),
        ),
        test_id="set_rendered_map_index",
    ),
    RequestTestCase(
        message=SucceedTask(
            end_date=timezone.parse("2024-10-31T12:00:00Z"),
            rendered_map_index="test success task",
            loop_decision=LoopDecisionPayload(stop=True, reason="converged"),
            external_clear_target=ExternalClearTargetPayload(
                dag_id="child",
                task_id="wait",
                logical_date=timezone.parse("2024-10-31T00:00:00Z"),
                recursion_depth=2,
            ),
        ),
        client_mock=ClientMock(
            method_path="task_instances.succeed",
            kwargs={
                "id": TI_ID,
                "outlet_events": None,
                "task_outlets": None,
                "when": timezone.parse("2024-10-31T12:00:00Z"),
                "rendered_map_index": "test success task",
                "loop_decision": LoopDecisionPayload(stop=True, reason="converged"),
                "external_clear_target": ExternalClearTargetPayload(
                    dag_id="child",
                    task_id="wait",
                    logical_date=timezone.parse("2024-10-31T00:00:00Z"),
                    recursion_depth=2,
                ),
            },
        ),
        test_id="succeed_task",
    ),
    RequestTestCase(
        message=GetAssetByName(name="asset"),
        expected_body={"name": "asset", "uri": "s3://bucket/obj", "group": "asset", "type": "AssetResult"},
        client_mock=ClientMock(
            method_path="assets.get",
            kwargs={"name": "asset"},
            response=AssetResult(name="asset", uri="s3://bucket/obj", group="asset"),
        ),
        test_id="get_asset_by_name",
    ),
    RequestTestCase(
        message=GetAssetByUri(uri="s3://bucket/obj"),
        expected_body={"name": "asset", "uri": "s3://bucket/obj", "group": "asset", "type": "AssetResult"},
        client_mock=ClientMock(
            method_path="assets.get",
            kwargs={"uri": "s3://bucket/obj"},
            response=AssetResult(name="asset", uri="s3://bucket/obj", group="asset"),
        ),
        test_id="get_asset_by_uri",
    ),
    RequestTestCase(
        message=GetAssetsByAlias(alias_name="my_alias"),
        expected_body={
            "assets": [
                {
                    "name": "asset_a",
                    "uri": "s3://bucket/a",
                    "group": "asset",
                    "extra": None,
                    "description": None,
                    "type": "AssetResult",
                }
            ],
            "type": "AssetsByAliasResult",
        },
        client_mock=ClientMock(
            method_path="assets.get_by_alias",
            kwargs={"alias_name": "my_alias"},
            response=AssetsByAliasResult(
                assets=[AssetResult(name="asset_a", uri="s3://bucket/a", group="asset", extra=None)]
            ),
        ),
        test_id="get_assets_by_alias",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(uri="s3://bucket/obj", name="test"),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": "test",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    ),
                ],
            ),
        ),
        test_id="get_asset_events_by_uri_and_name",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(
            uri="s3://bucket/obj",
            name="test",
            after=datetime(2024, 10, 1, 12, 0, 0, tzinfo=timezone.utc),
            before=datetime(2024, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
            limit=5,
            ascending=False,
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": "test",
                "after": timezone.parse("2024-10-01T12:00:00Z"),
                "before": timezone.parse("2024-10-15T12:00:00Z"),
                "limit": 5,
                "ascending": False,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    ),
                ],
            ),
        ),
        test_id="get_asset_events_by_uri_and_name_with_filters",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(uri="s3://bucket/obj", name=None),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": None,
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ],
            ),
        ),
        test_id="get_asset_events_by_uri",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(
            uri="s3://bucket/obj",
            name=None,
            after=datetime(2024, 10, 1, 12, 0, 0, tzinfo=timezone.utc),
            before=datetime(2024, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
            limit=5,
            ascending=False,
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": None,
                "after": timezone.parse("2024-10-01T12:00:00Z"),
                "before": timezone.parse("2024-10-15T12:00:00Z"),
                "limit": 5,
                "ascending": False,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ],
            ),
        ),
        test_id="get_asset_events_by_uri_with_filters",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(uri=None, name="test"),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": None,
                "name": "test",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_name",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(
            uri=None,
            name="test",
            after=datetime(2024, 10, 1, 12, 0, 0, tzinfo=timezone.utc),
            before=datetime(2024, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
            limit=5,
            ascending=False,
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": None,
                "name": "test",
                "after": timezone.parse("2024-10-01T12:00:00Z"),
                "before": timezone.parse("2024-10-15T12:00:00Z"),
                "limit": 5,
                "ascending": False,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_name_with_filters",
    ),
    RequestTestCase(
        message=GetAssetEventByAssetAlias(alias_name="test_alias"),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "alias_name": "test_alias",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_asset_alias",
    ),
    RequestTestCase(
        message=GetAssetEventByAssetAlias(
            alias_name="test_alias",
            after=datetime(2024, 10, 1, 12, 0, 0, tzinfo=timezone.utc),
            before=datetime(2024, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
            limit=5,
            ascending=False,
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "alias_name": "test_alias",
                "after": timezone.parse("2024-10-01T12:00:00Z"),
                "before": timezone.parse("2024-10-15T12:00:00Z"),
                "limit": 5,
                "ascending": False,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_asset_alias_with_filters",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(
            uri="s3://bucket/obj",
            name="test",
            partition_key="us|2024-01-15",
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": "test",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": "us|2024-01-15",
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_name_with_partition_key",
    ),
    RequestTestCase(
        message=GetAssetEventByAsset(
            uri="s3://bucket/obj",
            name="test",
            extra={"region": "us"},
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "uri": "s3://bucket/obj",
                "name": "test",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": {"region": "us"},
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    ),
                ],
            ),
        ),
        test_id="get_asset_events_with_extra_filter",
    ),
    RequestTestCase(
        message=GetAssetEventByAssetAlias(
            alias_name="test_alias",
            partition_key="eu|2024-03",
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "alias_name": "test_alias",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": "eu|2024-03",
                "partition_key_regexp_pattern": None,
                "extra": None,
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_alias_with_partition_key",
    ),
    RequestTestCase(
        message=GetAssetEventByAssetAlias(
            alias_name="test_alias",
            extra={"env": "prod"},
        ),
        expected_body={
            "asset_events": [
                {
                    "id": 1,
                    "timestamp": timezone.parse("2024-10-31T12:00:00Z"),
                    "asset": {"name": "asset", "uri": "s3://bucket/obj", "group": "asset"},
                    "created_dagruns": [],
                }
            ],
            "type": "AssetEventsResult",
        },
        client_mock=ClientMock(
            method_path="asset_events.get",
            kwargs={
                "alias_name": "test_alias",
                "after": None,
                "before": None,
                "limit": None,
                "ascending": True,
                "partition_key": None,
                "partition_key_regexp_pattern": None,
                "extra": {"env": "prod"},
            },
            response=AssetEventsResult(
                asset_events=[
                    AssetEventResponse(
                        id=1,
                        asset=AssetResponse(name="asset", uri="s3://bucket/obj", group="asset"),
                        created_dagruns=[],
                        timestamp=timezone.parse("2024-10-31T12:00:00Z"),
                    )
                ]
            ),
        ),
        test_id="get_asset_events_by_alias_with_extra_filter",
    ),
    RequestTestCase(
        message=ValidateInletsAndOutlets(ti_id=TI_ID),
        expected_body={
            "inactive_assets": [{"name": "asset_name", "uri": "asset_uri", "type": "asset"}],
            "type": "InactiveAssetsResult",
        },
        client_mock=ClientMock(
            method_path="task_instances.validate_inlets_and_outlets",
            args=(TI_ID,),
            response=InactiveAssetsResult(
                inactive_assets=[AssetProfile(name="asset_name", uri="asset_uri", type="asset")]
            ),
        ),
        test_id="validate_inlets_and_outlets",
    ),
    RequestTestCase(
        message=GetPrevSuccessfulDagRun(ti_id=uuid7()),
        expected_body={
            "data_interval_start": timezone.parse("2025-01-10T12:00:00Z"),
            "data_interval_end": timezone.parse("2025-01-10T14:00:00Z"),
            "start_date": timezone.parse("2025-01-10T12:00:00Z"),
            "end_date": timezone.parse("2025-01-10T14:00:00Z"),
            "type": "PrevSuccessfulDagRunResult",
        },
        client_mock=ClientMock(
            method_path="task_instances.get_previous_successful_dagrun",
            args=(TI_ID,),
            response=PrevSuccessfulDagRunResult(
                start_date=timezone.parse("2025-01-10T12:00:00Z"),
                end_date=timezone.parse("2025-01-10T14:00:00Z"),
                data_interval_start=timezone.parse("2025-01-10T12:00:00Z"),
                data_interval_end=timezone.parse("2025-01-10T14:00:00Z"),
            ),
        ),
        test_id="get_prev_successful_dagrun",
    ),
    RequestTestCase(
        message=TriggerDagRun(
            dag_id="test_dag",
            run_id="test_run",
            conf={"key": "value"},
            logical_date=timezone.datetime(2025, 1, 1),
            run_after=timezone.datetime(2025, 1, 1, 12, 0, 0),
            reset_dag_run=True,
        ),
        expected_body={"ok": True, "type": "OKResponse"},
        client_mock=ClientMock(
            method_path="dag_runs.trigger",
            args=(
                "test_dag",
                "test_run",
                {"key": "value"},
                timezone.datetime(2025, 1, 1),
                timezone.datetime(2025, 1, 1, 12, 0, 0),
                True,
                None,
            ),
            response=OKResponse(ok=True),
        ),
        test_id="dag_run_trigger_with_run_after",
    ),
    RequestTestCase(
        message=TriggerDagRun(
            dag_id="test_dag",
            run_id="test_run",
            conf={"key": "value"},
            logical_date=timezone.datetime(2025, 1, 1),
            reset_dag_run=True,
            note="Test Note",
        ),
        expected_body={"ok": True, "type": "OKResponse"},
        client_mock=ClientMock(
            method_path="dag_runs.trigger",
            args=(
                "test_dag",
                "test_run",
                {"key": "value"},
                timezone.datetime(2025, 1, 1),
                None,
                True,
                "Test Note",
            ),
            response=OKResponse(ok=True),
        ),
        test_id="dag_run_trigger",
    ),
    RequestTestCase(
        message=TriggerDagRun(
            dag_id="test_dag",
            run_id="test_run",
            conf={"key": "value"},
            logical_date=timezone.datetime(2025, 1, 1),
            reset_dag_run=True,
        ),
        expected_body={"ok": True, "type": "OKResponse"},
        client_mock=ClientMock(
            method_path="dag_runs.trigger",
            args=("test_dag", "test_run", {"key": "value"}, timezone.datetime(2025, 1, 1), None, True, None),
            response=OKResponse(ok=True),
        ),
        test_id="dag_run_trigger",
    ),
    RequestTestCase(
        message=TriggerDagRun(dag_id="test_dag", run_id="test_run"),
        expected_body={"error": "DAGRUN_ALREADY_EXISTS", "detail": None, "type": "ErrorResponse"},
        client_mock=ClientMock(
            method_path="dag_runs.trigger",
            args=("test_dag", "test_run", None, None, None, False, None),
            response=ErrorResponse(error=ErrorType.DAGRUN_ALREADY_EXISTS),
        ),
        test_id="dag_run_trigger_already_exists",
    ),
    RequestTestCase(
        message=GetDagRun(dag_id="test_dag", run_id="test_run"),
        expected_body={
            "dag_id": "test_dag",
            "run_id": "prev_run",
            "logical_date": timezone.parse("2024-01-14T12:00:00Z"),
            "partition_key": None,
            "partition_date": None,
            "run_type": "scheduled",
            "start_date": timezone.parse("2024-01-15T12:00:00Z"),
            "run_after": timezone.parse("2024-01-15T12:00:00Z"),
            "consumed_asset_events": [],
            "state": "success",
            "data_interval_start": None,
            "data_interval_end": None,
            "end_date": None,
            "clear_number": 0,
            "conf": None,
            "triggering_user_name": None,
            "type": "DagRunResult",
            "note": None,
            "team_name": None,
        },
        client_mock=ClientMock(
            method_path="dag_runs.get_detail",
            args=("test_dag", "test_run"),
            response=DagRunResult(
                dag_id="test_dag",
                run_id="prev_run",
                logical_date=timezone.parse("2024-01-14T12:00:00Z"),
                run_type=DagRunType.SCHEDULED,
                start_date=timezone.parse("2024-01-15T12:00:00Z"),
                run_after=timezone.parse("2024-01-15T12:00:00Z"),
                consumed_asset_events=[],
                state=DagRunState.SUCCESS,
                triggering_user_name=None,
                data_interval_start=None,
                data_interval_end=None,
                end_date=None,
                partition_key=None,
            ),
        ),
        test_id="get_dag_run",
    ),
    RequestTestCase(
        message=GetDagRunState(dag_id="test_dag", run_id="test_run"),
        expected_body={"state": "running", "type": "DagRunStateResult"},
        client_mock=ClientMock(
            method_path="dag_runs.get_state",
            args=("test_dag", "test_run"),
            response=DagRunStateResult(state=DagRunState.RUNNING),
        ),
        test_id="get_dag_run_state",
    ),
    RequestTestCase(
        message=UpdateDagRunNote(
            ti_id=UUID("9c230b40-da03-451d-8bd7-be30471be383"),
            note="Updated from task runtime",
        ),
        expected_body={"ok": True, "type": "OKResponse"},
        client_mock=ClientMock(
            method_path="task_instances.update_dagrun_note",
            args=(UUID("9c230b40-da03-451d-8bd7-be30471be383"), "Updated from task runtime"),
            response=OKResponse(ok=True),
        ),
        test_id="update_dag_run_note",
    ),
    RequestTestCase(
        message=GetPreviousDagRun(
            dag_id="test_dag",
            logical_date=timezone.parse("2024-01-15T12:00:00Z"),
        ),
        expected_body={
            "dag_run": {
                "dag_id": "test_dag",
                "run_id": "prev_run",
                "logical_date": timezone.parse("2024-01-14T12:00:00Z"),
                "partition_key": None,
                "partition_date": None,
                "run_type": "scheduled",
                "start_date": timezone.parse("2024-01-15T12:00:00Z"),
                "run_after": timezone.parse("2024-01-15T12:00:00Z"),
                "consumed_asset_events": [],
                "state": "success",
                "data_interval_start": None,
                "data_interval_end": None,
                "end_date": None,
                "clear_number": 0,
                "conf": None,
                "triggering_user_name": None,
                "note": None,
                "team_name": None,
            },
            "type": "PreviousDagRunResult",
        },
        client_mock=ClientMock(
            method_path="dag_runs.get_previous",
            kwargs={
                "dag_id": "test_dag",
                "logical_date": timezone.parse("2024-01-15T12:00:00Z"),
                "state": None,
            },
            response=PreviousDagRunResult(
                dag_run=DagRun(
                    dag_id="test_dag",
                    run_id="prev_run",
                    logical_date=timezone.parse("2024-01-14T12:00:00Z"),
                    run_type=DagRunType.SCHEDULED,
                    start_date=timezone.parse("2024-01-15T12:00:00Z"),
                    run_after=timezone.parse("2024-01-15T12:00:00Z"),
                    consumed_asset_events=[],
                    state=DagRunState.SUCCESS,
                    triggering_user_name=None,
                    data_interval_start=None,
                    data_interval_end=None,
                    end_date=None,
                    partition_key=None,
                )
            ),
        ),
        test_id="get_previous_dagrun",
    ),
    RequestTestCase(
        message=GetPreviousDagRun(
            dag_id="test_dag",
            logical_date=timezone.parse("2024-01-15T12:00:00Z"),
            state="success",
        ),
        expected_body={
            "dag_run": None,
            "type": "PreviousDagRunResult",
        },
        client_mock=ClientMock(
            method_path="dag_runs.get_previous",
            kwargs={
                "dag_id": "test_dag",
                "logical_date": timezone.parse("2024-01-15T12:00:00Z"),
                "state": "success",
            },
            response=PreviousDagRunResult(dag_run=None),
        ),
        test_id="get_previous_dagrun_with_state",
    ),
    RequestTestCase(
        message=GetPreviousTI(
            dag_id="test_dag",
            task_id="test_task",
            logical_date=timezone.parse("2024-01-15T12:00:00Z"),
            map_index=0,
            state=TaskInstanceState.SUCCESS,
        ),
        expected_body={
            "task_instance": {
                "task_id": "test_task",
                "dag_id": "test_dag",
                "run_id": "prev_run",
                "region_id": None,
                "region_index": None,
                "logical_date": timezone.parse("2024-01-14T12:00:00Z"),
                "start_date": timezone.parse("2024-01-14T12:05:00Z"),
                "end_date": timezone.parse("2024-01-14T12:10:00Z"),
                "state": "success",
                "try_number": 1,
                "map_index": 0,
                "duration": 300.0,
            },
            "type": "PreviousTIResult",
        },
        client_mock=ClientMock(
            method_path="task_instances.get_previous",
            kwargs={
                "dag_id": "test_dag",
                "task_id": "test_task",
                "logical_date": timezone.parse("2024-01-15T12:00:00Z"),
                "map_index": 0,
                "state": TaskInstanceState.SUCCESS,
            },
            response=PreviousTIResult(
                task_instance=PreviousTIResponse(
                    task_id="test_task",
                    dag_id="test_dag",
                    run_id="prev_run",
                    logical_date=timezone.parse("2024-01-14T12:00:00Z"),
                    start_date=timezone.parse("2024-01-14T12:05:00Z"),
                    end_date=timezone.parse("2024-01-14T12:10:00Z"),
                    state="success",
                    try_number=1,
                    map_index=0,
                    duration=300.0,
                )
            ),
        ),
        test_id="get_previous_ti",
    ),
    RequestTestCase(
        message=GetTaskRescheduleStartDate(ti_id=TI_ID),
        expected_body={
            "start_date": timezone.parse("2024-10-31T12:00:00Z"),
            "type": "TaskRescheduleStartDate",
        },
        client_mock=ClientMock(
            method_path="task_instances.get_reschedule_start_date",
            args=(TI_ID, 1),
            response=TaskRescheduleStartDate(start_date=timezone.parse("2024-10-31T12:00:00Z")),
        ),
        test_id="get_task_reschedule_start_date",
    ),
    RequestTestCase(
        message=GetTICount(dag_id="test_dag", task_ids=["task1", "task2"]),
        expected_body={"count": 2, "type": "TICount"},
        client_mock=ClientMock(
            method_path="task_instances.get_count",
            kwargs={
                "dag_id": "test_dag",
                "map_index": None,
                "logical_dates": None,
                "run_ids": None,
                "states": None,
                "task_group_id": None,
                "task_ids": ["task1", "task2"],
            },
            response=TICount(count=2),
        ),
        test_id="get_ti_count",
    ),
    RequestTestCase(
        message=GetDRCount(dag_id="test_dag", states=["success", "failed"]),
        expected_body={"count": 2, "type": "DRCount"},
        client_mock=ClientMock(
            method_path="dag_runs.get_count",
            kwargs={
                "dag_id": "test_dag",
                "logical_dates": None,
                "run_ids": None,
                "states": ["success", "failed"],
            },
            response=DRCount(count=2),
        ),
        test_id="get_dr_count",
    ),
    RequestTestCase(
        message=GetTaskStates(dag_id="test_dag", task_group_id="test_group"),
        expected_body={
            "task_states": {"run_id": {"task1": "success", "task2": "failed"}},
            "type": "TaskStatesResult",
        },
        client_mock=ClientMock(
            method_path="task_instances.get_task_states",
            kwargs={
                "dag_id": "test_dag",
                "map_index": None,
                "task_ids": None,
                "logical_dates": None,
                "run_ids": None,
                "task_group_id": "test_group",
            },
            response=TaskStatesResult(task_states={"run_id": {"task1": "success", "task2": "failed"}}),
        ),
        test_id="get_task_states",
    ),
    RequestTestCase(
        message=GetXComSequenceItem(
            key="test_key",
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            offset=0,
        ),
        expected_body={"root": "test_value", "type": "XComSequenceIndexResult"},
        client_mock=ClientMock(
            method_path="xcoms.get_sequence_item",
            args=("test_dag", "test_run", "test_task", "test_key", 0),
            kwargs={"previous_iteration": False},
            response=XComSequenceIndexResult(root="test_value"),
        ),
        test_id="get_xcom_seq_item",
    ),
    RequestTestCase(
        message=GetXComSequenceItem(
            key="test_key",
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            offset=2,
        ),
        expected_body={"error": "XCOM_NOT_FOUND", "detail": None, "type": "ErrorResponse"},
        client_mock=ClientMock(
            method_path="xcoms.get_sequence_item",
            args=("test_dag", "test_run", "test_task", "test_key", 2),
            kwargs={"previous_iteration": False},
            response=ErrorResponse(error=ErrorType.XCOM_NOT_FOUND),
        ),
        test_id="get_xcom_seq_item_not_found",
    ),
    RequestTestCase(
        message=GetXComSequenceSlice(
            key="test_key",
            dag_id="test_dag",
            run_id="test_run",
            task_id="test_task",
            start=None,
            stop=None,
            step=None,
            include_prior_dates=False,
        ),
        expected_body={"root": ["foo", "bar"], "type": "XComSequenceSliceResult"},
        client_mock=ClientMock(
            method_path="xcoms.get_sequence_slice",
            args=("test_dag", "test_run", "test_task", "test_key", None, None, None, False),
            kwargs={"previous_iteration": False},
            response=XComSequenceSliceResult(root=["foo", "bar"]),
        ),
        test_id="get_xcom_seq_slice",
    ),
    RequestTestCase(
        message=TaskState(state=TaskInstanceState.SKIPPED, end_date=timezone.parse("2024-10-31T12:00:00Z")),
        test_id="patch_task_instance_to_skipped",
    ),
    RequestTestCase(
        message=CreateHITLDetailPayload(
            ti_id=TI_ID,
            options=["Approve", "Reject"],
            subject="This is subject",
            body="This is body",
            defaults=["Approve"],
            multiple=False,
            params={},
        ),
        expected_body={
            "ti_id": str(TI_ID),
            "options": ["Approve", "Reject"],
            "subject": "This is subject",
            "body": "This is body",
            "defaults": ["Approve"],
            "params": {},
            "type": "HITLDetailRequestResult",
        },
        client_mock=ClientMock(
            method_path="hitl.add_response",
            kwargs={
                "body": "This is body",
                "defaults": ["Approve"],
                "multiple": False,
                "options": ["Approve", "Reject"],
                "params": {},
                "assigned_users": None,
                "subject": "This is subject",
                "ti_id": TI_ID,
            },
            response=HITLDetailRequestResult(
                ti_id=TI_ID,
                options=["Approve", "Reject"],
                subject="This is subject",
                body="This is body",
                defaults=["Approve"],
                multiple=False,
                params={},
            ),
        ),
        test_id="create_hitl_detail_payload",
    ),
    RequestTestCase(
        message=GetHITLDetailResponse(ti_id=TI_ID),
        expected_body={
            "response_received": True,
            "responded_by_user": {"id": "alice", "name": "Alice"},
            "responded_at": timezone.parse("2024-10-31T12:00:00Z"),
            "chosen_options": ["Approve"],
            "params_input": {"reason": "ship it"},
            "type": "HITLDetailResponseResult",
        },
        client_mock=ClientMock(
            method_path="hitl.get_detail_response",
            kwargs={"ti_id": TI_ID},
            response=HITLDetailResponseResult(
                response_received=True,
                responded_by_user=HITLUser(id="alice", name="Alice"),
                responded_at=timezone.parse("2024-10-31T12:00:00Z"),
                chosen_options=["Approve"],
                params_input={"reason": "ship it"},
            ),
        ),
        test_id="get_hitl_detail_response",
    ),
    RequestTestCase(
        message=MaskSecret(value=["iter1", "iter2", {"key": "value"}], name="test_secret"),
        mask_secret_args=(["iter1", "iter2", {"key": "value"}], "test_secret"),
        test_id="mask_secret_list",
    ),
    RequestTestCase(
        message=GetXComCount(key="test_key", dag_id="test_dag", run_id="test_run", task_id="test_task"),
        expected_body={"len": 5, "type": "XComCountResponse"},
        client_mock=ClientMock(
            method_path="xcoms.head",
            args=("test_dag", "test_run", "test_task", "test_key"),
            kwargs={"previous_iteration": False},
            response=XComCountResponse(len=5),
        ),
        test_id="get_xcom_count",
    ),
    RequestTestCase(
        message=ResendLoggingFD(),
        expected_body={"fds": mock.ANY, "type": "SentFDs"},
        test_id="resend_logging_fd",
    ),
    RequestTestCase(
        message=SkipDownstreamTasks(tasks=["task1", "task2"]),
        client_mock=ClientMock(
            method_path="task_instances.skip_downstream_tasks",
            args=(TI_ID, SkipDownstreamTasks(tasks=["task1", "task2"])),
            response=OKResponse(ok=True),
        ),
        test_id="skip_downstream_tasks",
    ),
    RequestTestCase(
        message=GetTaskBreadcrumbs(dag_id="test_dag", run_id="test_run"),
        client_mock=ClientMock(
            method_path="task_instances.get_task_breakcrumbs",
            kwargs={"dag_id": "test_dag", "run_id": "test_run"},
            response=TaskBreadcrumbsResult(
                breadcrumbs=[
                    {
                        "task_id": "test_task",
                        "map_index": 2,
                        "state": "success",
                        "operator": "PythonOperator",
                        "duration": 432.0,
                    },
                ],
            ),
        ),
        expected_body={
            "breadcrumbs": [
                {
                    "task_id": "test_task",
                    "map_index": 2,
                    "state": "success",
                    "operator": "PythonOperator",
                    "duration": 432.0,
                },
            ],
            "type": "TaskBreadcrumbsResult",
        },
        test_id="get_task_breadcrumbs",
    ),
    RequestTestCase(
        message=GetDag(dag_id="test_dag"),
        expected_body={
            "dag_id": "test_dag",
            "is_paused": False,
            "bundle_name": "dags-folder",
            "bundle_version": "bundle-version",
            "relative_fileloc": "dags/example.py",
            "owners": "owner_1",
            "tags": ["a_tag", "z_tag"],
            "next_dagrun": datetime(2026, 4, 13, tzinfo=UTC),
            "type": "DagResult",
        },
        client_mock=ClientMock(
            method_path="dags.get",
            kwargs={
                "dag_id": "test_dag",
            },
            response=DagResult(
                dag_id="test_dag",
                is_paused=False,
                bundle_name="dags-folder",
                bundle_version="bundle-version",
                relative_fileloc="dags/example.py",
                owners="owner_1",
                tags=["a_tag", "z_tag"],
                next_dagrun=datetime(2026, 4, 13, tzinfo=UTC),
            ),
        ),
        test_id="get_dag",
    ),
    RequestTestCase(
        message=GetTaskStateStore(ti_id=TI_ID, key="job_id"),
        test_id="get_task_store",
        client_mock=ClientMock(
            method_path="task_state_store.get",
            args=(TI_ID, "job_id"),
            response=TaskStateStoreResult(value="spark_app_001"),
        ),
        expected_body={"value": "spark_app_001", "type": "TaskStateStoreResult"},
    ),
    RequestTestCase(
        message=SetTaskStateStore(
            ti_id=TI_ID,
            key="job_id",
            value="spark_app_001",
            expires_at=datetime(2026, 6, 13, 12, 0, 0, tzinfo=UTC),
        ),
        test_id="set_task_store",
        client_mock=ClientMock(
            method_path="task_state_store.set",
            args=(TI_ID, "job_id", "spark_app_001"),
            kwargs={"expires_at": datetime(2026, 6, 13, 12, 0, 0, tzinfo=UTC)},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=SetTaskStateStore(
            ti_id=TI_ID,
            key="job_id",
            value="spark_app_001",
            expires_at=datetime(2026, 5, 21, 12, 0, 0, tzinfo=UTC),
        ),
        test_id="set_task_store_with_expires_at",
        client_mock=ClientMock(
            method_path="task_state_store.set",
            args=(TI_ID, "job_id", "spark_app_001"),
            kwargs={"expires_at": datetime(2026, 5, 21, 12, 0, 0, tzinfo=UTC)},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=DeleteTaskStateStore(ti_id=TI_ID, key="job_id"),
        test_id="delete_task_store",
        client_mock=ClientMock(
            method_path="task_state_store.delete",
            args=(TI_ID, "job_id"),
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=ClearTaskStateStore(ti_id=TI_ID),
        test_id="clear_task_store",
        client_mock=ClientMock(
            method_path="task_state_store.clear",
            args=(TI_ID,),
            kwargs={},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=GetAssetStateStoreByName(name="debug_watcher_asset", key="watermark"),
        test_id="get_asset_store_by_name",
        client_mock=ClientMock(
            method_path="asset_state_store.get",
            args=("watermark",),
            kwargs={"name": "debug_watcher_asset"},
            response=AssetStateStoreResult(value="2026-04-30T00:00:00Z"),
        ),
        expected_body={"value": "2026-04-30T00:00:00Z", "type": "AssetStateStoreResult"},
    ),
    RequestTestCase(
        message=GetAssetStateStoreByUri(uri="s3://bucket/key", key="watermark"),
        test_id="get_asset_store_by_uri",
        client_mock=ClientMock(
            method_path="asset_state_store.get",
            args=("watermark",),
            kwargs={"uri": "s3://bucket/key"},
            response=AssetStateStoreResult(value="2026-04-30T00:00:00Z"),
        ),
        expected_body={"value": "2026-04-30T00:00:00Z", "type": "AssetStateStoreResult"},
    ),
    RequestTestCase(
        message=SetAssetStateStoreByName(
            name="debug_watcher_asset", key="watermark", value="2026-04-30T00:00:00Z"
        ),
        test_id="set_asset_state_store_by_name",
        client_mock=ClientMock(
            method_path="asset_state_store.set",
            args=("watermark", "2026-04-30T00:00:00Z"),
            kwargs={"name": "debug_watcher_asset"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=SetAssetStateStoreByUri(uri="s3://bucket/key", key="watermark", value="2026-04-30T00:00:00Z"),
        test_id="set_asset_state_store_by_uri",
        client_mock=ClientMock(
            method_path="asset_state_store.set",
            args=("watermark", "2026-04-30T00:00:00Z"),
            kwargs={"uri": "s3://bucket/key"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=DeleteAssetStateStoreByName(name="debug_watcher_asset", key="watermark"),
        test_id="delete_asset_store_by_name",
        client_mock=ClientMock(
            method_path="asset_state_store.delete",
            args=("watermark",),
            kwargs={"name": "debug_watcher_asset"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=DeleteAssetStateStoreByUri(uri="s3://bucket/key", key="watermark"),
        test_id="delete_asset_store_by_uri",
        client_mock=ClientMock(
            method_path="asset_state_store.delete",
            args=("watermark",),
            kwargs={"uri": "s3://bucket/key"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=ClearAssetStateStoreByName(name="debug_watcher_asset"),
        test_id="clear_asset_store_by_name",
        client_mock=ClientMock(
            method_path="asset_state_store.clear",
            args=(),
            kwargs={"name": "debug_watcher_asset"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
    RequestTestCase(
        message=ClearAssetStateStoreByUri(uri="s3://bucket/key"),
        test_id="clear_asset_store_by_uri",
        client_mock=ClientMock(
            method_path="asset_state_store.clear",
            args=(),
            kwargs={"uri": "s3://bucket/key"},
            response=OKResponse(ok=True),
        ),
        expected_body={"ok": True, "type": "OKResponse"},
    ),
]


class TestHandleRequest:
    @pytest.mark.parametrize("status", [404, 410, 422, 500])
    def test_terminal_report_propagates_errors_other_than_conflict(self, watched_subprocess, status):
        process, _ = watched_subprocess
        msg = TaskState(state=TaskInstanceState.FAILED)
        error = ServerResponseError.from_response(
            httpx2.Response(
                status,
                json={"detail": {"reason": "invalid_state", "previous_state": "restarting"}},
                request=httpx2.Request("PATCH", "http://server/state"),
            )
        )
        process.client.task_instances.finish.side_effect = error
        process._handle_request(msg, structlog.get_logger(), req_id=1)
        process._exit_code = 0

        with pytest.raises(ServerResponseError) as raised:
            process.update_task_state_if_needed()

        assert raised.value is error
        assert process._pending_terminal_state_msg is msg
        assert process.final_state == TaskInstanceState.FAILED

    def test_restarting_during_success_replay_acknowledges_in_same_update(self, watched_subprocess):
        process, _ = watched_subprocess
        msg = SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z"))
        process.client.task_instances.succeed.side_effect = [
            httpx2.ConnectError("response lost"),
            ServerResponseError.from_response(
                httpx2.Response(
                    409,
                    json={"detail": {"reason": "invalid_state", "previous_state": "restarting"}},
                    request=httpx2.Request("PATCH", "http://server/state"),
                )
            ),
        ]
        with pytest.raises(httpx2.ConnectError):
            process._handle_request(msg, structlog.get_logger(), req_id=1)
        process.client.task_instances.finish.assert_not_called()
        process._exit_code = 0

        process.update_task_state_if_needed()

        assert process.final_state == SERVER_TERMINATED
        assert process._pending_terminal_state_msg is None
        process.client.task_instances.finish.assert_called_once()
        assert process.client.task_instances.finish.call_args.kwargs["state"] == SERVER_TERMINATED
        assert process.client.task_instances.finish.call_args.kwargs["pid"] == process.pid

    @pytest.mark.parametrize("arrival", ["during_kill", "after_kill"])
    @pytest.mark.parametrize(
        ("msg", "api_method"),
        [
            (TaskState(state=TaskInstanceState.FAILED), "finish"),
            (SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")), "succeed"),
            (RetryTask(end_date=timezone.parse("2024-10-31T12:00:00Z")), "retry"),
            (DeferTask(next_method="execute_complete", classpath="test.Trigger", trigger_kwargs={}), "defer"),
            (
                RescheduleTask(
                    end_date=timezone.parse("2024-10-31T12:00:00Z"),
                    reschedule_date=timezone.parse("2024-10-31T12:01:00Z"),
                ),
                "reschedule",
            ),
            (AwaitInputTask(next_method="execute_complete"), "await_input"),
        ],
    )
    def test_server_termination_ignores_late_outcome(
        self, watched_subprocess, mocker, arrival, msg, api_method
    ):
        process, _ = watched_subprocess
        process._handle_request(TaskState(state=TaskInstanceState.FAILED), structlog.get_logger(), req_id=1)
        process.client.task_instances.heartbeat.side_effect = ServerResponseError.from_response(
            httpx2.Response(
                409,
                request=httpx2.Request("PUT", "http://server/heartbeat"),
                json={"detail": "already stopped"},
            )
        )
        observed_at_kill = []

        def terminate(self, signal_to_send, force, escalation_delay):
            observed_at_kill.append((self._terminal_state, self._pending_terminal_state_msg))
            if arrival == "during_kill":
                self._handle_request(msg, structlog.get_logger(), req_id=2)
            self._exit_code = -signal.SIGTERM

        mocker.patch.object(ActivitySubprocess, "kill", autospec=True, side_effect=terminate)
        process._should_retry = True

        process._send_heartbeat_if_needed()
        if arrival == "after_kill":
            process._handle_request(msg, structlog.get_logger(), req_id=2)
        process.update_task_state_if_needed()

        assert observed_at_kill == [(supervisor.SERVER_TERMINATED, None)]
        assert process.final_state == supervisor.SERVER_TERMINATED
        assert process._pending_terminal_state_msg is None
        if api_method != "finish":
            getattr(process.client.task_instances, api_method).assert_not_called()
        process.client.task_instances.finish.assert_called_once_with(
            id=process.id,
            state=SERVER_TERMINATED,
            when=mocker.ANY,
            rendered_map_index=None,
            pid=process.pid,
        )

    @pytest.mark.parametrize("exit_code", [0, -signal.SIGTERM])
    def test_server_termination_cancels_pending_report(self, watched_subprocess, exit_code, mocker):
        process, _ = watched_subprocess
        process._handle_request(TaskState(state=TaskInstanceState.FAILED), structlog.get_logger(), req_id=1)
        process._terminal_state = supervisor.SERVER_TERMINATED
        process._exit_code = exit_code

        process._send_heartbeat_if_needed()
        process.update_task_state_if_needed()

        process.client.task_instances.heartbeat.assert_not_called()
        process.client.task_instances.finish.assert_called_once_with(
            id=process.id,
            state=SERVER_TERMINATED,
            when=mocker.ANY,
            rendered_map_index=None,
            pid=process.pid,
        )
        assert process._pending_terminal_state_msg is None
        assert process.final_state == supervisor.SERVER_TERMINATED

    @pytest.mark.parametrize(
        "state", [TaskInstanceState.FAILED, TaskInstanceState.SKIPPED, TaskInstanceState.REMOVED]
    )
    @pytest.mark.parametrize("exit_code", [0, 1, -signal.SIGTERM])
    @pytest.mark.parametrize("should_retry", [False, True])
    @pytest.mark.parametrize("end_date", [None, timezone.parse("2024-10-31T12:00:00Z")])
    def test_task_state_waits_for_exit_and_keeps_heartbeating(
        self, watched_subprocess, time_machine, state, exit_code, should_retry, end_date
    ):
        process, _ = watched_subprocess
        process._should_retry = should_retry
        msg = TaskState(state=state, rendered_map_index="label", end_date=end_date)

        process._handle_request(msg, structlog.get_logger(), req_id=1)

        assert process._terminal_state == state
        assert process._pending_terminal_state_msg is msg
        process.client.task_instances.finish.assert_not_called()
        process._send_heartbeat_if_needed()
        process.client.task_instances.heartbeat.assert_called_once()
        process._exit_code = exit_code
        report_time = timezone.parse("2024-10-31T12:01:00Z")
        time_machine.move_to(report_time, tick=False)
        process.update_task_state_if_needed()

        assert process.client.task_instances.finish.call_args.kwargs["state"] == state
        assert process.client.task_instances.finish.call_args.kwargs["when"] == (end_date or report_time)
        assert process.client.task_instances.finish.call_args.kwargs["rendered_map_index"] == "label"
        assert process._pending_terminal_state_msg is None
        assert process.final_state == state

    def test_failed_finish_retains_pending_report(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        msg = TaskState(state=TaskInstanceState.FAILED)
        process._handle_request(msg, structlog.get_logger(), req_id=1)
        process._exit_code = 0
        process.client.task_instances.finish = mocker.Mock(
            spec=sdk_client.TaskInstanceOperations.finish,
            side_effect=httpx2.ConnectError("connection refused"),
        )

        with pytest.raises(httpx2.ConnectError):
            process.update_task_state_if_needed()

        assert process._terminal_state == TaskInstanceState.FAILED
        assert process._pending_terminal_state_msg is msg

    @pytest.mark.parametrize("exit_code", [0, 1, -signal.SIGTERM])
    def test_retry_is_reported_after_finalization(self, watched_subprocess, exit_code):
        process, _ = watched_subprocess
        msg = RetryTask(
            end_date=timezone.parse("2024-10-31T12:00:00Z"),
            rendered_map_index="retrying",
            retry_delay_seconds=37,
            retry_reason="rate limited",
        )

        process._handle_request(msg, structlog.get_logger(), req_id=1)

        process.client.task_instances.retry.assert_not_called()
        process._send_heartbeat_if_needed()
        process.client.task_instances.heartbeat.assert_called_once()
        process._exit_code = exit_code
        assert process.final_state == TaskInstanceState.UP_FOR_RETRY

        process.update_task_state_if_needed()

        process.client.task_instances.retry.assert_called_once_with(
            id=TI_ID,
            end_date=msg.end_date,
            rendered_map_index="retrying",
            retry_delay_seconds=37,
            retry_reason="rate limited",
        )
        process.client.task_instances.finish.assert_not_called()

    def test_retry_finalization_is_bounded_by_overtime(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        kill = mocker.patch.object(ActivitySubprocess, "kill", autospec=True)
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        process._handle_request(RetryTask(end_date=timezone.utcnow()), structlog.get_logger(), req_id=1)

        monotonic.return_value += supervisor.TASK_OVERTIME_THRESHOLD + 1
        process._handle_process_overtime_if_needed()

        kill.assert_called_once_with(process, signal.SIGTERM, force=True)

    @pytest.mark.parametrize(
        ("msg", "api_method", "report_error", "kill_signals"),
        [
            pytest.param(
                AwaitInputTask(next_method="execute_complete"),
                "await_input",
                None,
                [signal.SIGKILL],
                id="park_the_server_accepted",
            ),
            pytest.param(
                AwaitInputTask(next_method="execute_complete"),
                "await_input",
                httpx2.ConnectError("connection refused"),
                [],
                id="park_the_server_never_got",
            ),
            pytest.param(
                DeferTask(next_method="execute_complete", classpath="test.Trigger", trigger_kwargs={}),
                "defer",
                None,
                [],
                id="deferral",
            ),
        ],
    )
    def test_only_a_park_the_server_accepted_is_bounded_by_overtime(
        self, watched_subprocess, mocker, msg, api_method, report_error, kill_signals
    ):
        """An accepted park is stopped with SIGKILL, which cannot run on_kill(); nothing else is stopped."""
        process, _ = watched_subprocess
        kill = mocker.patch.object(ActivitySubprocess, "kill", autospec=True)
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)
        setattr(
            process.client.task_instances,
            api_method,
            mocker.Mock(
                spec=getattr(sdk_client.TaskInstanceOperations, api_method), side_effect=report_error
            ),
        )
        with pytest.raises(httpx2.ConnectError) if report_error else nullcontext():
            process._handle_request(msg, structlog.get_logger(), req_id=1)

        monotonic.return_value += supervisor.TASK_OVERTIME_THRESHOLD + 1
        process._handle_process_overtime_if_needed()

        assert [call.args[1:] for call in kill.call_args_list] == [(sig,) for sig in kill_signals]
        assert process._overtime_killed is bool(kill_signals)

    def test_the_overtime_clock_starts_once_the_server_has_accepted_the_park(
        self, watched_subprocess, mocker
    ):
        process, _ = watched_subprocess
        kill = mocker.patch.object(ActivitySubprocess, "kill", autospec=True)
        monotonic = mocker.patch("time.monotonic", autospec=True, return_value=1.0)

        def accept_slowly(*args, **kwargs):
            monotonic.return_value += supervisor.TASK_OVERTIME_THRESHOLD + 1

        process.client.task_instances.await_input = mocker.Mock(
            spec=sdk_client.TaskInstanceOperations.await_input, side_effect=accept_slowly
        )
        process._handle_request(
            AwaitInputTask(next_method="execute_complete"), structlog.get_logger(), req_id=1
        )

        process._handle_process_overtime_if_needed()

        kill.assert_not_called()
        monotonic.return_value += supervisor.TASK_OVERTIME_THRESHOLD + 1
        process._handle_process_overtime_if_needed()
        kill.assert_called_once_with(process, signal.SIGKILL)

    @pytest.mark.parametrize("should_retry", [False, True])
    @pytest.mark.parametrize(
        ("msg", "api_method", "expected_state"),
        [
            (
                SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
                "succeed",
                TaskInstanceState.SUCCESS,
            ),
            (
                DeferTask(next_method="execute_complete", classpath="test.Trigger", trigger_kwargs={}),
                "defer",
                TaskInstanceState.DEFERRED,
            ),
            (
                RescheduleTask(
                    end_date=timezone.parse("2024-10-31T12:00:00Z"),
                    reschedule_date=timezone.parse("2024-10-31T12:01:00Z"),
                ),
                "reschedule",
                TaskInstanceState.UP_FOR_RESCHEDULE,
            ),
            (AwaitInputTask(next_method="execute_complete"), "await_input", TaskInstanceState.AWAITING_INPUT),
        ],
    )
    def test_reported_state_survives_nonzero_exit(
        self, watched_subprocess, msg, api_method, expected_state, should_retry
    ):
        process, _ = watched_subprocess
        process._handle_request(msg, structlog.get_logger(), req_id=1)
        getattr(process.client.task_instances, api_method).assert_called_once()

        process._exit_code = -signal.SIGTERM
        process._should_retry = should_retry
        process.update_task_state_if_needed()

        process.client.task_instances.finish.assert_not_called()
        assert process.final_state == expected_state

    def test_success_survives_overtime_kill(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        process._handle_request(SucceedTask(end_date=timezone.utcnow()), structlog.get_logger(), req_id=1)

        def terminate(self, signal_to_send, force):
            self._exit_code = -signal_to_send

        kill = mocker.patch.object(ActivitySubprocess, "kill", autospec=True, side_effect=terminate)
        assert process._task_end_time_monotonic is not None
        process._task_end_time_monotonic = time.monotonic() - supervisor.TASK_OVERTIME_THRESHOLD - 1
        process._handle_process_overtime_if_needed()
        process.update_task_state_if_needed()

        kill.assert_called_once_with(process, signal.SIGTERM, force=True)
        process.client.task_instances.succeed.assert_called_once()
        process.client.task_instances.finish.assert_not_called()
        assert process.final_state == TaskInstanceState.SUCCESS

    @pytest.mark.parametrize(
        ("exit_code", "msg", "overtime_killed", "expect_warning"),
        [
            pytest.param(
                -signal.SIGTERM,
                SucceedTask(end_date=timezone.utcnow()),
                False,
                True,
                id="killed-after-success",
            ),
            pytest.param(
                -signal.SIGTERM,
                SucceedTask(end_date=timezone.utcnow()),
                True,
                False,
                id="overtime-kill-already-logged",
            ),
            pytest.param(0, SucceedTask(end_date=timezone.utcnow()), False, False, id="clean-exit"),
            pytest.param(1, None, False, False, id="no-reported-state"),
            pytest.param(-signal.SIGTERM, SERVER_TERMINATED, False, False, id="server-terminated"),
        ],
    )
    def test_wait_warns_on_nonzero_exit_after_report(
        self, watched_subprocess, mocker, exit_code, msg, overtime_killed, expect_warning
    ):
        process, _ = watched_subprocess
        mocker.patch.object(ActivitySubprocess, "_monitor_subprocess", autospec=True)
        mocker.patch.object(ActivitySubprocess, "_upload_logs", autospec=True)
        if msg is SERVER_TERMINATED:
            process._terminal_state = SERVER_TERMINATED
        elif msg is not None:
            process._handle_request(msg, structlog.get_logger(), req_id=1)
        process._overtime_killed = overtime_killed
        process._exit_code = exit_code

        process.wait()

        warnings = [
            c
            for c in process.process_log.warning.call_args_list
            if c.args and c.args[0].startswith("Task process exited with a non-zero code")
        ]
        if expect_warning:
            assert warnings == [
                mocker.call(
                    "Task process exited with a non-zero code after reporting its state; "
                    "the exit code does not change the reported state",
                    exit_code=exit_code,
                    reported_state=TaskInstanceState.SUCCESS,
                )
            ]
        else:
            assert warnings == []

    def test_early_report_error_drains_before_propagating(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        log_socket, peer = socket.socketpair()
        process._open_sockets[log_socket] = "stdout"
        events = []
        error = httpx2.ConnectError("response lost")
        process.client.task_instances.finish.side_effect = error

        def service(proc, *args, **kwargs):
            if not events:
                proc._exit_code = 1
                proc._requests_eof = True
                events.append("exit and control EOF")
            else:
                assert proc.client.task_instances.finish.call_count == 1
                events.append("drain logs")
                del proc._open_sockets[log_socket]
            return 1

        mocker.patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, side_effect=service)
        upload = mocker.patch.object(ActivitySubprocess, "_upload_logs", autospec=True)
        try:
            with pytest.raises(httpx2.ConnectError, match="response lost") as raised:
                process.wait()
            assert raised.value is error
            assert events == ["exit and control EOF", "drain logs"]
            upload.assert_called_once_with(process)
            assert process.wait() == 1
            process.client.task_instances.finish.assert_called_once()
        finally:
            log_socket.close()
            peer.close()

    def test_wait_propagates_delayed_retry_report_failure(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        msg = RetryTask(end_date=timezone.utcnow())
        process.client.task_instances.retry.side_effect = httpx2.ConnectError("connection refused")
        process._handle_request(msg, structlog.get_logger(), req_id=1)

        process.client.task_instances.retry.assert_not_called()
        process._send_heartbeat_if_needed()
        process.client.task_instances.heartbeat.assert_called_once()

        def child_exited(process):
            process._exit_code = 0

        mocker.patch.object(
            ActivitySubprocess, "_monitor_subprocess", autospec=True, side_effect=child_exited
        )
        upload_logs = mocker.patch.object(ActivitySubprocess, "_upload_logs", autospec=True)

        with pytest.raises(httpx2.ConnectError, match="connection refused"):
            process.wait()

        assert process._terminal_state == TaskInstanceState.UP_FOR_RETRY
        assert process._pending_terminal_state_msg is msg
        process.client.task_instances.finish.assert_not_called()
        upload_logs.assert_called_once_with(process)

    def test_server_termination_cancels_pending_retry(self, watched_subprocess, mocker):
        process, _ = watched_subprocess
        process._handle_request(RetryTask(end_date=timezone.utcnow()), structlog.get_logger(), req_id=1)
        process._terminal_state = supervisor.SERVER_TERMINATED
        process._exit_code = -signal.SIGTERM

        process.update_task_state_if_needed()

        process.client.task_instances.retry.assert_not_called()
        process.client.task_instances.finish.assert_called_once_with(
            id=process.id,
            state=SERVER_TERMINATED,
            when=mocker.ANY,
            rendered_map_index=None,
            pid=process.pid,
        )
        assert process._pending_terminal_state_msg is None
        assert process.final_state == supervisor.SERVER_TERMINATED

    class _OverrideActivitySubprocess(ActivitySubprocess):
        def _handle_set_rendered_map_index(
            self, msg: SetRenderedMapIndex, log: FilteringBoundLogger, req_id: int
        ) -> supervisor.RequestResult:
            return OKResponse(ok=True), {}

    @patch.object(
        ActivitySubprocess, "_handle_set_rendered_map_index", autospec=True, return_value=(None, {})
    )
    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    def test_dispatch_resolves_patched_method(self, send_msg, handler, watched_subprocess):
        process, _ = watched_subprocess
        msg = SetRenderedMapIndex(rendered_map_index="label")
        log = structlog.get_logger()

        process._handle_request(msg, log, req_id=42)

        handler.assert_called_once_with(process, msg, log, 42)
        send_msg.assert_called_once_with(process, None, request_id=42, error=None)
        assert not process.client.mock_calls

    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    @pytest.mark.parametrize("watched_subprocess", [_OverrideActivitySubprocess], indirect=True)
    def test_dispatch_resolves_subclass_override(self, send_msg, watched_subprocess):
        process, _ = watched_subprocess

        process._handle_request(
            SetRenderedMapIndex(rendered_map_index="label"), structlog.get_logger(), req_id=42
        )

        send_msg.assert_called_once_with(process, OKResponse(ok=True), request_id=42, error=None)
        assert not process.client.mock_calls

    @patch.object(ActivitySubprocess, "_handle_set_rendered_map_index", autospec=True, return_value=None)
    def test_missing_handler_result_sends_error(self, handler, watched_subprocess, mocker):
        process, read_socket = watched_subprocess
        generator = process.handle_requests(log=mocker.Mock(spec=FilteringBoundLogger))
        next(generator)

        msg = SetRenderedMapIndex(rendered_map_index="label")
        generator.send(_RequestFrame(id=42, body=msg.model_dump()))

        read_socket.settimeout(0.1)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(read_socket.recv(frame_len))
        assert frame.id == 42
        assert frame.error is not None
        assert frame.error["error"] == ErrorType.API_SERVER_ERROR.value
        assert frame.error["detail"]["exception_type"] == "TypeError"
        handler.assert_called_once()

    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    @pytest.mark.parametrize("registry", [None, {}], ids=["undeclared", "empty"])
    def test_undeclared_registry_is_distinct_from_empty_registry(
        self, send_msg, watched_subprocess, monkeypatch, registry
    ):
        process, _ = watched_subprocess
        monkeypatch.setattr(ActivitySubprocess, "_request_handlers", registry)
        msg = GetVariable(key="key")

        if registry is None:
            with pytest.raises(NotImplementedError, match="must declare its request handlers"):
                process._handle_request(msg, structlog.get_logger(), req_id=42)
            send_msg.assert_not_called()
        else:
            process._handle_request(msg, structlog.get_logger(), req_id=42)
            send_msg.assert_called_once_with(
                process,
                None,
                request_id=42,
                error=ErrorResponse(
                    error=ErrorType.API_SERVER_ERROR,
                    detail={"status_code": 400, "message": "Unhandled request"},
                ),
            )

    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    def test_rejects_unsupported_task_messages(self, send_msg, watched_subprocess):
        process, _ = watched_subprocess
        process._handle_request(
            UpdateHITLDetail(ti_id=TI_ID, chosen_options=["approved"]), structlog.get_logger(), req_id=42
        )

        send_msg.assert_called_once_with(
            process,
            None,
            request_id=42,
            error=ErrorResponse(
                error=ErrorType.API_SERVER_ERROR,
                detail={"status_code": 400, "message": "Unhandled request"},
            ),
        )
        assert not process.client.mock_calls

    @patch.object(ActivitySubprocess, "_send_new_log_fd", autospec=True)
    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    @pytest.mark.parametrize("fd_supported", [True, False])
    def test_resend_logging_fd_sends_one_response(
        self, send_msg, send_new_log_fd, watched_subprocess, monkeypatch, fd_supported
    ):
        process, _ = watched_subprocess
        monkeypatch.setattr(supervisor, "send_fds", object() if fd_supported else None)

        process._handle_request(ResendLoggingFD(), structlog.get_logger(), req_id=42)

        if fd_supported:
            send_new_log_fd.assert_called_once_with(process, 42)
            send_msg.assert_not_called()
        else:
            send_new_log_fd.assert_not_called()
            send_msg.assert_called_once_with(process, None, request_id=42, error=None)

    @pytest.fixture
    def watched_subprocess(self, mocker, request):
        read_end, write_end = socket.socketpair()
        process_type = getattr(request, "param", ActivitySubprocess)

        subprocess = process_type(
            process_log=mocker.MagicMock(spec=FilteringBoundLogger),
            id=TI_ID,
            pid=12345,
            stdin=write_end,
            client=mocker.Mock(spec=sdk_client.Client),
            process=mocker.Mock(spec=psutil.Process),
        )

        try:
            yield subprocess, read_end
        finally:
            subprocess.selector.close()
            read_end.close()
            write_end.close()

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret")
    @pytest.mark.parametrize("test_case", REQUEST_TEST_CASES, ids=lambda tc: tc.test_id)
    def test_handle_requests(
        self,
        mock_mask_secret,
        watched_subprocess,
        mocker,
        time_machine,
        test_case: RequestTestCase,
    ):
        """
        Test handling of different messages to the subprocess. For any new message type, add a
        new parameter set to the `@pytest.mark.parametrize` decorator.

        For each message type, this test:

            1. Sends the message to the subprocess.
            2. Verifies that the correct client method is called with the expected argument.
            3. Checks that the buffer is updated with the expected response.
            4. Verifies that the response is correctly decoded.
        """
        # Extract values from test_case
        message = test_case.message
        expected_body = test_case.expected_body
        client_mock = test_case.client_mock
        mask_secret_args = test_case.mask_secret_args

        # Rest of test implementation (copied from original)
        watched_subprocess, read_socket = watched_subprocess

        # Mock the client method. E.g. `client.variables.get` or `client.connections.get`
        if client_mock:
            mock_client_method = attrgetter(client_mock.method_path)(watched_subprocess.client)
            mock_client_method.return_value = client_mock.response

        # Simulate the generator
        generator = watched_subprocess.handle_requests(log=mocker.Mock())
        # Initialize the generator
        next(generator)

        req_frame = _RequestFrame(id=randint(1, 2**32 - 1), body=message.model_dump())
        generator.send(req_frame)

        if mask_secret_args is not None:
            mock_mask_secret.assert_called_with(*mask_secret_args)

        time_machine.move_to(timezone.datetime(2024, 10, 31), tick=False)

        # Verify the correct client method was called
        if client_mock:
            mock_client_method.assert_called_once_with(*client_mock.args, **client_mock.kwargs)

        # Read response from the read end of the socket
        read_socket.settimeout(0.1)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        bytes = read_socket.recv(frame_len)
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(bytes)

        assert frame.id == req_frame.id

        # Verify the response was added to the buffer
        assert frame.body == expected_body

        # Verify the response is correctly decoded
        # This is important because the subprocess/task runner will read the response
        # and deserialize it to the correct message type

        if frame.body is not None and client_mock:
            decoder = CommsDecoder(socket=None).body_decoder  # type: ignore[var-annotated, arg-type]
            assert decoder.validate_python(frame.body) == client_mock.response

    def test_registered_message_types(self):
        # Only a Dag definition's runtime sends its Dag, to a language SDK's supervisor.
        expected = set(get_args(get_args(ToSupervisor)[0])) - {UpdateHITLDetail, ResolveArgBindings}
        assert set(ActivitySubprocess._request_handlers) == expected
        assert {type(case.message) for case in REQUEST_TEST_CASES} == expected

    def test_handle_requests_api_server_error(self, watched_subprocess, mocker):
        """Test that API server errors are properly handled and sent back to the task."""

        # Unpack subprocess and the reader socket
        watched_subprocess, read_socket = watched_subprocess

        error = ServerResponseError(
            message="API Server Error",
            request=httpx2.Request("GET", "http://test"),
            response=httpx2.Response(500, json={"detail": "Internal Server Error"}),
        )

        mock_client_method = mocker.Mock(side_effect=error)
        watched_subprocess.client.task_instances.succeed = mock_client_method

        # Initialize and send message
        generator = watched_subprocess.handle_requests(log=mocker.Mock())

        next(generator)

        msg = SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z"))
        req_frame = _RequestFrame(id=randint(1, 2**32 - 1), body=msg.model_dump())
        generator.send(req_frame)

        # Read response from the read end of the socket
        read_socket.settimeout(0.1)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        bytes = read_socket.recv(frame_len)
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(bytes)

        assert frame.id == req_frame.id

        assert frame.error == {
            "error": "API_SERVER_ERROR",
            "detail": {
                "status_code": 500,
                "message": "API Server Error",
                "detail": {"detail": "Internal Server Error"},
            },
            "type": "ErrorResponse",
        }

        # Verify the error can be decoded correctly
        comms = CommsDecoder(socket=None)
        with pytest.raises(AirflowRuntimeError) as exc_info:
            comms._from_frame(frame)

        assert exc_info.value.error.error == ErrorType.API_SERVER_ERROR
        assert exc_info.value.error.detail == {
            "status_code": error.response.status_code,
            "message": str(error),
            "detail": error.response.json(),
        }

    @pytest.mark.parametrize(
        ("status_code", "expects_error"),
        [
            pytest.param(410, False, id="410_gone_is_swallowed"),
            pytest.param(404, True, id="404_not_found_propagates"),
        ],
    )
    def test_set_rendered_fields_swallows_410_but_propagates_404(
        self, watched_subprocess, mocker, status_code, expects_error
    ):
        """A stale-id RTIF overwrite (410) is skipped silently; a bogus-id (404) still propagates as an error."""
        watched_subprocess, read_socket = watched_subprocess

        error = ServerResponseError(
            message="boom",
            request=httpx2.Request("PUT", "http://test"),
            response=httpx2.Response(status_code, json={"detail": "boom"}),
        )
        watched_subprocess.client.task_instances.set_rtif = mocker.Mock(side_effect=error)

        generator = watched_subprocess.handle_requests(log=mocker.Mock())
        next(generator)

        msg = SetRenderedFields(rendered_fields={"field1": "v1"})
        req_frame = _RequestFrame(id=randint(1, 2**32 - 1), body=msg.model_dump())
        generator.send(req_frame)

        read_socket.settimeout(0.1)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(read_socket.recv(frame_len))

        assert frame.id == req_frame.id
        if expects_error:
            assert frame.error is not None
            assert frame.error["error"] == "API_SERVER_ERROR"
            assert frame.error["detail"]["status_code"] == status_code
        else:
            assert frame.error is None

    def test_handle_requests_network_exception_does_not_crash_loop(self, watched_subprocess, mocker):
        """A transient network error must not crash the IPC generator.

        Without the catch-all in handle_requests, an httpx2.ConnectError would
        propagate, the generator would terminate, the task subprocess would
        get EOFError on every subsequent send, and the worker would be stuck.
        Verify that the error is reported back to the task as an
        API_SERVER_ERROR ErrorResponse and that the loop stays alive for the
        next request.
        """
        watched_subprocess, read_socket = watched_subprocess

        # First request raises a network exception, second succeeds.
        first_call = httpx2.ConnectError("connection refused")
        watched_subprocess.client.task_instances.succeed = mocker.Mock(side_effect=[first_call, None])

        generator = watched_subprocess.handle_requests(log=mocker.Mock())
        next(generator)

        # First request — should produce an ErrorResponse, not crash the generator.
        msg1 = SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z"))
        req1 = _RequestFrame(id=randint(1, 2**32 - 1), body=msg1.model_dump())
        generator.send(req1)

        read_socket.settimeout(0.5)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        bytes_ = read_socket.recv(frame_len)
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(bytes_)

        assert frame.id == req1.id
        assert frame.error is not None
        assert frame.error["error"] == "API_SERVER_ERROR"
        assert frame.error["detail"]["exception_type"] == "ConnectError"

        # Second request — generator must still be alive and process it normally.
        msg2 = SucceedTask(end_date=timezone.parse("2024-10-31T12:01:00Z"))
        req2 = _RequestFrame(id=randint(1, 2**32 - 1), body=msg2.model_dump())
        # Should not raise StopIteration (which would mean the loop crashed).
        generator.send(req2)

    @pytest.mark.parametrize(
        "invalid_body",
        [
            pytest.param({"type": "NonExistentMessageType"}, id="unknown_message_type"),
            pytest.param({"type": "GetVariable"}, id="missing_required_field"),
        ],
    )
    def test_handle_requests_decoding_error_sends_error_response(
        self, watched_subprocess, mocker, invalid_body
    ):
        """Test that invalid request frames produce an error response rather than dropping the frame."""
        watched_subprocess, read_socket = watched_subprocess

        generator = watched_subprocess.handle_requests(log=mocker.Mock())
        next(generator)

        req_frame = _RequestFrame(id=randint(1, 2**32 - 1), body=invalid_body)
        generator.send(req_frame)

        read_socket.settimeout(0.5)
        frame_len = int.from_bytes(read_socket.recv(4), "big")
        bytes_ = read_socket.recv(frame_len)
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(bytes_)

        assert frame.id == req_frame.id
        assert frame.error is not None
        assert frame.error["error"] == "GENERIC_ERROR"
        assert "Unable to decode message" in frame.error["detail"]["message"]

        comms = CommsDecoder(socket=None)
        with pytest.raises(AirflowRuntimeError) as exc_info:
            comms._from_frame(frame)

        assert exc_info.value.error.error == ErrorType.GENERIC_ERROR
        assert exc_info.value.error.detail["exception_type"] is not None

        watched_subprocess.client.task_instances.succeed = mocker.Mock(return_value=None)
        msg = SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z"))
        req_valid = _RequestFrame(id=randint(1, 2**32 - 1), body=msg.model_dump())
        generator.send(req_valid)
        watched_subprocess.client.task_instances.succeed.assert_called_once()

    @pytest.mark.parametrize(
        ("msg", "api_method", "expected_state"),
        [
            pytest.param(
                SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
                "succeed",
                TaskInstanceState.SUCCESS,
                id="succeed",
            ),
            pytest.param(
                DeferTask(
                    next_method="execute_complete",
                    classpath="airflow.providers.standard.triggers.external_task.WorkflowTrigger",
                    trigger_kwargs={},
                ),
                "defer",
                TaskInstanceState.DEFERRED,
                id="defer",
            ),
            pytest.param(
                RescheduleTask(
                    reschedule_date=timezone.parse("2024-10-31T12:00:00Z"),
                    end_date=timezone.parse("2024-10-31T12:00:00Z"),
                ),
                "reschedule",
                TaskInstanceState.UP_FOR_RESCHEDULE,
                id="reschedule",
            ),
            pytest.param(
                AwaitInputTask(next_method="execute_complete"),
                "await_input",
                TaskInstanceState.AWAITING_INPUT,
                id="await_input",
            ),
        ],
    )
    def test_worker_outcome_retained_when_direct_api_fails(
        self, watched_subprocess, mocker, msg, api_method, expected_state
    ):
        watched_subprocess, _ = watched_subprocess
        setattr(
            watched_subprocess.client.task_instances,
            api_method,
            mocker.Mock(
                spec=getattr(sdk_client.TaskInstanceOperations, api_method),
                side_effect=httpx2.ConnectError("connection refused"),
            ),
        )

        with pytest.raises(httpx2.ConnectError):
            watched_subprocess._handle_request(msg, structlog.get_logger(), req_id=1)

        assert watched_subprocess._terminal_state == expected_state
        # Pending msg preserved so the recovery dispatcher can re-issue.
        assert watched_subprocess._pending_terminal_state_msg is msg
        watched_subprocess._send_heartbeat_if_needed()
        watched_subprocess.client.task_instances.heartbeat.assert_called_once()

    @pytest.mark.parametrize(
        ("msg", "api_method", "expected_state"),
        [
            pytest.param(
                SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
                "succeed",
                TaskInstanceState.SUCCESS,
                id="succeed",
            ),
            pytest.param(
                RetryTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
                "retry",
                TaskInstanceState.UP_FOR_RETRY,
                id="retry",
            ),
            pytest.param(
                DeferTask(
                    next_method="execute_complete",
                    classpath="airflow.providers.standard.triggers.external_task.WorkflowTrigger",
                    trigger_kwargs={},
                ),
                "defer",
                TaskInstanceState.DEFERRED,
                id="defer",
            ),
            pytest.param(
                RescheduleTask(
                    reschedule_date=timezone.parse("2024-10-31T12:00:00Z"),
                    end_date=timezone.parse("2024-10-31T12:00:00Z"),
                ),
                "reschedule",
                TaskInstanceState.UP_FOR_RESCHEDULE,
                id="reschedule",
            ),
            pytest.param(
                AwaitInputTask(next_method="execute_complete"),
                "await_input",
                TaskInstanceState.AWAITING_INPUT,
                id="await_input",
            ),
        ],
    )
    def test_update_task_state_replays_pending_terminal_state_call(
        self, watched_subprocess, mocker, msg, api_method, expected_state
    ):
        watched_subprocess, _ = watched_subprocess
        watched_subprocess._exit_code = 0
        # Simulate the failure scenario: original API call raised, msg preserved.
        watched_subprocess._pending_terminal_state_msg = msg

        watched_subprocess.update_task_state_if_needed()

        # Recovery re-issues the dedicated endpoint, NOT finish().
        getattr(watched_subprocess.client.task_instances, api_method).assert_called_once()
        watched_subprocess.client.task_instances.finish.assert_not_called()
        assert watched_subprocess._terminal_state == expected_state
        assert watched_subprocess._pending_terminal_state_msg is None

    def test_update_task_state_no_recovery_without_pending_msg(self, watched_subprocess, mocker):
        """No replay when nothing was pending — preserves the original
        STATES_SENT_DIRECTLY short-circuit for the happy path."""
        watched_subprocess, _ = watched_subprocess
        watched_subprocess._exit_code = 0
        watched_subprocess._terminal_state = TaskInstanceState.SUCCESS
        watched_subprocess._pending_terminal_state_msg = None

        watched_subprocess.update_task_state_if_needed()

        watched_subprocess.client.task_instances.finish.assert_not_called()
        watched_subprocess.client.task_instances.succeed.assert_not_called()

    def test_update_task_state_reports_inferred_retry_via_retry_endpoint(
        self, watched_subprocess, time_machine
    ):
        """A process killed without reporting while retries remain must call retry(), not finish()."""
        proc, _ = watched_subprocess
        proc._exit_code = -signal.SIGKILL
        proc._should_retry = True
        proc._rendered_map_index = "label"
        report_time = timezone.parse("2024-10-31T12:01:00Z")
        time_machine.move_to(report_time, tick=False)

        proc.update_task_state_if_needed()

        proc.client.task_instances.retry.assert_called_once_with(
            id=proc.id,
            end_date=report_time,
            rendered_map_index="label",
        )
        proc.client.task_instances.finish.assert_not_called()

    def test_update_task_state_does_not_duplicate_already_reported_retry(self, watched_subprocess):
        """If RetryTask was already delivered, update_task_state_if_needed must not call retry() again."""
        proc, _ = watched_subprocess
        proc._exit_code = 0
        proc._should_retry = True
        proc._terminal_state = TaskInstanceState.UP_FOR_RETRY
        proc._pending_terminal_state_msg = None

        proc.update_task_state_if_needed()

        proc.client.task_instances.retry.assert_not_called()
        proc.client.task_instances.finish.assert_not_called()

    @pytest.mark.parametrize(
        ("state", "status_code"),
        [
            (SERVER_TERMINATED, 403),
            (SERVER_TERMINATED, 500),
            (SERVER_TERMINATED, None),
            (TaskInstanceState.FAILED, 404),
        ],
    )
    def test_terminal_report_failure_propagates(self, watched_subprocess, state, status_code):
        proc, _ = watched_subprocess
        proc._exit_code = -signal.SIGTERM
        proc._terminal_state = state
        error = (
            ServerResponseError(
                message="Acknowledgement rejected",
                request=httpx2.Request("PATCH", "http://test/task-instances/state"),
                response=httpx2.Response(status_code),
            )
            if status_code is not None
            else httpx2.ConnectError("connection refused")
        )
        proc.client.task_instances.finish.side_effect = error

        with pytest.raises(type(error)) as exc:
            proc.update_task_state_if_needed()

        assert exc.value is error
        proc.client.task_instances.finish.assert_called_once()

    @pytest.mark.parametrize("status_code", [404, 409, 410])
    def test_server_termination_acknowledgement_after_archival(self, watched_subprocess, status_code):
        proc, _ = watched_subprocess
        proc._exit_code = -signal.SIGTERM
        proc._terminal_state = SERVER_TERMINATED
        proc.client.task_instances.finish.side_effect = ServerResponseError(
            message="Acknowledgement rejected",
            request=httpx2.Request("PATCH", "http://test/task-instances/state"),
            response=httpx2.Response(status_code),
        )

        proc.update_task_state_if_needed()

        proc.client.task_instances.finish.assert_called_once()
        assert proc._pending_terminal_state_msg is None

    @pytest.mark.parametrize(
        "extra",
        [
            {"retry_reason": "auth error, do not retry"},
            {"loop_decision": LoopDecisionPayload(stop=False, reason="error 0.2")},
        ],
        ids=["retry_reason", "loop_decision"],
    )
    def test_task_state_extras_forwarded_to_finish(self, watched_subprocess, mocker, extra):
        """Optional TaskState fields must reach the deferred finish() call."""
        watched_subprocess, _ = watched_subprocess
        watched_subprocess._exit_code = 0

        msg = TaskState(
            state=TaskInstanceState.FAILED, end_date=timezone.parse("2024-10-31T12:00:00Z"), **extra
        )
        watched_subprocess._handle_request(msg, mocker.Mock(), req_id=1)

        watched_subprocess.update_task_state_if_needed()

        watched_subprocess.client.task_instances.finish.assert_called_once_with(
            id=watched_subprocess.id,
            state=TaskInstanceState.FAILED,
            when=mocker.ANY,
            rendered_map_index=None,
            **{"retry_reason": None, "loop_decision": None, **extra},
        )

    @pytest.mark.parametrize(
        "message",
        [
            TaskState(state=TaskInstanceState.FAILED, end_date=timezone.parse("2024-10-31T12:00:00Z")),
            SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z")),
        ],
        ids=["task_state", "succeed_task"],
    )
    def test_loop_decision_reason_is_masked_before_it_is_sent(self, watched_subprocess, mocker, message):
        """The supervisor masks a gate's reason for a runtime of every language."""
        watched_subprocess, _ = watched_subprocess
        mocker.patch(
            "airflow.sdk.execution_time.supervisor.redact",
            autospec=True,
            side_effect=lambda value: value.replace("hunter2", "***"),
        )
        decision = LoopDecisionPayload(stop=False, reason="password hunter2 rejected")

        watched_subprocess._send_terminal_state_msg(message.model_copy(update={"loop_decision": decision}))

        method = "finish" if isinstance(message, TaskState) else "succeed"
        sent = getattr(watched_subprocess.client.task_instances, method).call_args.kwargs["loop_decision"]
        assert sent == LoopDecisionPayload(stop=False, reason="password *** rejected")

    @pytest.mark.parametrize(
        ("reason", "sent", "cut_from_bytes"),
        [
            pytest.param("a" * 513, "a" * 512, 513, id="over-limit"),
            pytest.param("\u00e9" * 257, "\u00e9" * 256, 514, id="cut-on-a-character-boundary"),
            pytest.param("a" * 512, "a" * 512, None, id="at-limit"),
            pytest.param(None, None, None, id="no-reason"),
        ],
    )
    def test_loop_decision_reason_is_cut_only_over_the_limit(
        self, watched_subprocess, reason, sent, cut_from_bytes
    ):
        """
        A language SDK runtime is not told the limit, so the supervisor cuts a longer reason to it and
        warns in the task log. It leaves a reason at the limit, or no reason, as it is.
        """
        watched_subprocess, _ = watched_subprocess
        process_log = watched_subprocess.process_log

        watched_subprocess._send_terminal_state_msg(
            SucceedTask(
                end_date=timezone.parse("2024-10-31T12:00:00Z"),
                loop_decision=LoopDecisionPayload(stop=True, reason=reason),
            )
        )

        loop_decision = watched_subprocess.client.task_instances.succeed.call_args.kwargs["loop_decision"]
        assert loop_decision == LoopDecisionPayload(stop=True, reason=sent)
        if cut_from_bytes is None:
            process_log.warning.assert_not_called()
        else:
            process_log.warning.assert_called_once_with(
                "Loop decision reason exceeds the byte limit and is cut to it",
                reason_bytes=cut_from_bytes,
                max_reason_bytes=512,
            )

    @pytest.mark.enable_redact
    def test_loop_decision_reason_is_masked_before_it_is_cut(self, watched_subprocess):
        """A secret that crosses the byte limit is masked whole, not cut into an unmasked fragment."""
        watched_subprocess, _ = watched_subprocess
        mask_secret("s3cr3t-API-key-value")
        decision = LoopDecisionPayload(stop=True, reason="x" * 500 + "s3cr3t-API-key-value" + "y" * 20)

        watched_subprocess._send_terminal_state_msg(
            SucceedTask(end_date=timezone.parse("2024-10-31T12:00:00Z"), loop_decision=decision)
        )

        sent = watched_subprocess.client.task_instances.succeed.call_args.kwargs["loop_decision"]
        assert sent == LoopDecisionPayload(stop=True, reason="x" * 500 + "***" + "y" * 9)


@pytest.mark.parametrize(
    ("test_method", "excluded_message_types"),
    [
        (TestHandleRequest.test_worker_outcome_retained_when_direct_api_fails, {TaskState, RetryTask}),
        (TestHandleRequest.test_update_task_state_replays_pending_terminal_state_call, {TaskState}),
    ],
)
def test_terminal_message_parameter_coverage(test_method, excluded_message_types):
    marks = test_method.pytestmark
    cases = next(mark.args[1] for mark in marks if mark.name == "parametrize")
    message_types = set(get_args(get_type_hints(ActivitySubprocess._send_terminal_state_msg)["msg"]))
    assert {type(case.values[0]) for case in cases} == message_types - excluded_message_types

    marks = TestHandleRequest.test_task_state_waits_for_exit_and_keeps_heartbeating.pytestmark
    states = next(mark.args[1] for mark in marks if mark.name == "parametrize" and mark.args[0] == "state")
    assert set(states) == set(get_args(TaskState.model_fields["state"].annotation))


class TestSetSupervisorComms:
    class DummyComms:
        pass

    @pytest.fixture(autouse=True)
    def cleanup_supervisor_comms(self):
        # Ensure clean state before/after test
        if hasattr(task_runner, "SUPERVISOR_COMMS"):
            delattr(task_runner, "SUPERVISOR_COMMS")
        yield
        if hasattr(task_runner, "SUPERVISOR_COMMS"):
            delattr(task_runner, "SUPERVISOR_COMMS")

    def test_set_supervisor_comms_overrides_and_restores(self):
        task_runner.SUPERVISOR_COMMS = self.DummyComms()
        original = task_runner.SUPERVISOR_COMMS
        replacement = self.DummyComms()

        with set_supervisor_comms(replacement):
            assert task_runner.SUPERVISOR_COMMS is replacement
        assert task_runner.SUPERVISOR_COMMS is original

    def test_set_supervisor_comms_sets_temporarily_when_not_set(self):
        assert not hasattr(task_runner, "SUPERVISOR_COMMS")
        replacement = self.DummyComms()

        with set_supervisor_comms(replacement):
            assert task_runner.SUPERVISOR_COMMS is replacement
        assert not hasattr(task_runner, "SUPERVISOR_COMMS")

    def test_set_supervisor_comms_unsets_temporarily_when_not_set(self):
        assert not hasattr(task_runner, "SUPERVISOR_COMMS")

        # This will delete an attribute that isn't set, and restore it likewise
        with set_supervisor_comms(None):
            assert not hasattr(task_runner, "SUPERVISOR_COMMS")

        assert not hasattr(task_runner, "SUPERVISOR_COMMS")


class TestInProcessTestSupervisor:
    def test_rejects_loop_dag_with_legacy_xcom_backend(self, mocker, monkeypatch):
        @task_group
        def body():
            BaseOperator(task_id="work")

        with DAG(dag_id="loop_dag") as dag:
            create_loop(body, max_iterations=2)
        task = dag.task_dict["body.work"]
        ti = TaskInstance(
            id=uuid7(),
            dag_version_id=uuid7(),
            dag_id="loop_dag",
            task_id=task.task_id,
            run_id="test_run",
            try_number=1,
            queue="default",
        )
        client = mocker.Mock(spec=sdk_client.Client)
        client.task_instances = mocker.create_autospec(sdk_client.TaskInstanceOperations, instance=True)
        monkeypatch.setattr(task_runner, "XCom", SerializeValueOnlyXCom)

        with pytest.raises(TypeError, match="uses a loop"):
            InProcessTestSupervisor.start(what=ti, task=task, client=client)

        client.task_instances.start.assert_not_called()

    @pytest.mark.parametrize("callback_error", [None, RuntimeError])
    def test_retry_callback_finishes_before_retry_report(self, make_ti_context, mocker, callback_error):
        client = mocker.Mock(spec=sdk_client.Client)
        client.task_instances = mocker.create_autospec(sdk_client.TaskInstanceOperations, instance=True)
        client.xcoms = mocker.create_autospec(sdk_client.XComOperations, instance=True)
        client.task_instances.start.return_value = make_ti_context(should_retry=True, max_tries=1)
        observed = []

        def callback(context):
            ti = context["ti"]
            observed.append((client.task_instances.retry.call_count, ti.id, ti.end_date))
            ti.xcom_push(key="retry", value="callback")
            if callback_error:
                raise callback_error("callback failed")

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise ValueError("task failed")

        with DAG(dag_id="test_dag"):
            task = FailingOperator(task_id="failing", retries=1, on_retry_callback=callback)
        ti = TaskInstance(
            id=uuid7(),
            dag_version_id=uuid7(),
            dag_id="test_dag",
            task_id=task.task_id,
            run_id="test_run",
            try_number=1,
            queue="default",
        )

        result = InProcessTestSupervisor.start(what=ti, task=task, client=client)

        assert result.state == TaskInstanceState.UP_FOR_RETRY
        assert observed == [(0, ti.id, result.msg.end_date)]
        client.xcoms.set.assert_called_once()
        client.task_instances.retry.assert_called_once_with(
            id=ti.id,
            end_date=result.msg.end_date,
            rendered_map_index=None,
            retry_delay_seconds=None,
            retry_reason=None,
        )
        client.task_instances.finish.assert_not_called()

    @pytest.mark.parametrize("finalization_error", [RuntimeError, KeyboardInterrupt])
    def test_pending_retry_is_reported_when_finalization_raises(
        self, make_ti_context, mocker, finalization_error
    ):
        client = mocker.Mock(spec=sdk_client.Client)
        client.task_instances = mocker.create_autospec(sdk_client.TaskInstanceOperations, instance=True)
        client.task_instances.start.return_value = make_ti_context(should_retry=True, max_tries=1)
        with DAG(dag_id="test_dag"):
            task = BaseOperator(task_id="failing", retries=1)
        ti = TaskInstance(
            id=uuid7(),
            dag_version_id=uuid7(),
            dag_id="test_dag",
            task_id=task.task_id,
            run_id="test_run",
            try_number=1,
            queue="default",
        )
        finalize = mocker.patch.object(task_runner, "finalize", autospec=True, side_effect=finalization_error)

        with pytest.raises(finalization_error):
            InProcessTestSupervisor.start(what=ti, task=task, client=client)

        runtime_ti, state, *_ = finalize.call_args.args
        assert state == TaskInstanceState.UP_FOR_RETRY
        client.task_instances.retry.assert_called_once_with(
            id=ti.id,
            end_date=runtime_ti.end_date,
            rendered_map_index=None,
            retry_delay_seconds=None,
            retry_reason=None,
        )
        client.task_instances.finish.assert_not_called()

    def test_inprocess_supervisor_comms_roundtrip(self):
        """
        Test that InProcessSupervisorComms correctly sends a message to the supervisor,
        and that the supervisor's response is received via the message queue.

        This verifies the end-to-end communication flow:
        - send_request() dispatches a message to the supervisor
        - the supervisor handles the request and appends a response via send_msg()
        - get_message() returns the enqueued response

        This test mocks the supervisor's `_handle_request()` method to simulate
        a simple echo-style response, avoiding full task execution.
        """

        class MinimalSupervisor(InProcessTestSupervisor):
            def _handle_request(self, msg, log, req_id):
                resp = VariableResult(key=msg.key, value="value")
                self.send_msg(resp, req_id)

        supervisor = MinimalSupervisor(
            id="test",
            pid=123,
            process=MagicMock(),
            process_log=MagicMock(),
            client=MagicMock(),
        )
        comms = InProcessSupervisorComms(supervisor=supervisor)
        supervisor.comms = comms

        test_msg = GetVariable(key="test_key")

        response = comms.send(test_msg)

        # Ensure we got back what we expect
        assert isinstance(response, VariableResult)
        assert response.value == "value"

    @pytest.fixture
    def socket_supervisor(self, mocker, socket_pair):
        """An in-process supervisor wired to a socket, as ``_setup_subprocess_socket`` leaves it."""
        read_end, write_end = socket_pair

        supervisor = InProcessTestSupervisor(
            id=TI_ID,
            pid=12345,
            process=mocker.Mock(),
            process_log=mocker.MagicMock(),
            client=mocker.MagicMock(spec=sdk_client.Client),
        )
        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)
        supervisor.stdin = write_end
        supervisor.client.variables.get.return_value = VariableResult(key="test_key", value="test_value")

        return supervisor, read_end

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret")
    @pytest.mark.parametrize("req_id", [0, 42], ids=["first_request", "later_request"])
    def test_socket_request_is_answered_over_the_socket(
        self, mock_mask_secret, socket_supervisor, mocker, req_id
    ):
        """A virtualenv operator under ``dag.test()`` runs in a real child process that reconnects to
        the supervisor over ``__AIRFLOW_SUPERVISOR_FD``, so its requests can only be answered with a
        response frame on that socket. ``req_id=0`` is deliberate: the child's ``CommsDecoder``
        numbers its requests from 0, so the id cannot tell the two paths apart.
        """
        supervisor, read_end = socket_supervisor

        generator = supervisor.handle_requests(log=mocker.Mock())
        next(generator)
        generator.send(_RequestFrame(id=req_id, body=GetVariable(key="test_key").model_dump()))

        read_end.settimeout(1)
        frame_len = int.from_bytes(read_end.recv(4), "big")
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(read_end.recv(frame_len))

        assert frame.id == req_id
        assert frame.body == {"key": "test_key", "value": "test_value", "type": "VariableResult"}

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret")
    def test_in_process_request_is_not_written_to_the_socket(self, mock_mask_secret, socket_supervisor):
        """The task running in this process reads its response from the queue, not the socket."""
        supervisor, read_end = socket_supervisor

        response = supervisor.comms.send(GetVariable(key="test_key"))

        assert response == VariableResult(key="test_key", value="test_value")
        read_end.settimeout(0.1)
        with pytest.raises(TimeoutError):
            read_end.recv(1)

    def test_concurrent_in_process_requests_get_their_own_response(self, mocker):
        """In-process requests in flight at the same time must not be answered with each other's response.

        Both requests go through ``comms.send`` from different threads, with the first one still
        being handled when the second arrives, so each must read its response from its own sink.
        """
        first_queued = threading.Event()
        second_answered = threading.Event()

        class ConcurrentSupervisor(InProcessTestSupervisor):
            def _handle_request(self, msg, log, req_id):
                self.send_msg(VariableResult(key=msg.key, value=msg.key), req_id)
                if msg.key == "first":
                    first_queued.set()
                    second_answered.wait(10)

        supervisor = ConcurrentSupervisor(
            id=TI_ID,
            pid=12345,
            process=mocker.Mock(),
            process_log=mocker.MagicMock(),
            client=mocker.MagicMock(spec=sdk_client.Client),
        )
        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)

        answers: dict[str, Any] = {}

        def ask(key):
            answers[key] = supervisor.comms.send(GetVariable(key=key))

        first = threading.Thread(target=ask, args=("first",), daemon=True)
        first.start()
        assert first_queued.wait(10)

        ask("second")
        second_answered.set()
        first.join(10)
        assert not first.is_alive(), "first in-process request never got its response"

        assert answers == {
            "first": VariableResult(key="first", value="first"),
            "second": VariableResult(key="second", value="second"),
        }

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret")
    def test_child_process_gets_a_response_through_the_real_socket(self, mock_mask_secret, mocker):
        """The same round trip, driven through the socket machinery a real child process uses."""
        supervisor = InProcessTestSupervisor(
            id=TI_ID,
            pid=12345,
            process=mocker.Mock(),
            process_log=mocker.MagicMock(),
            client=mocker.MagicMock(spec=sdk_client.Client),
        )
        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)
        supervisor.client.variables.get.return_value = VariableResult(key="test_key", value="test_value")

        received: list[Any] = []
        with supervisor._setup_subprocess_socket() as child_sock:
            comms = CommsDecoder(socket=child_sock)
            # `CommsDecoder._read_frame` forces the socket back to blocking mode, so a lost response
            # hangs forever -- read it from a thread we can give up on to get a failure instead.
            reader = threading.Thread(
                target=lambda: received.append(comms.send(GetVariable(key="test_key"))), daemon=True
            )
            reader.start()
            reader.join(10)

            assert not reader.is_alive(), "supervisor never answered the request sent on its socket"

        assert received == [VariableResult(key="test_key", value="test_value")]

    @patch("airflow.sdk.log._secrets_masker")
    def test_child_request_masking_secret_on_socket_thread_gets_only_its_response(
        self, mock_secrets_masker, mocker
    ):
        """Handling a child's ``GetVariable`` on the socket thread calls ``mask_secret``, which
        re-enters ``comms.send`` on that same thread with a sink set; the nested ``MaskSecret`` reply
        must stay in that sink and only the ``VariableResult`` may reach the child's socket.
        """
        supervisor = InProcessTestSupervisor(
            id=TI_ID,
            pid=12345,
            process=mocker.Mock(),
            process_log=mocker.MagicMock(),
            client=mocker.MagicMock(spec=sdk_client.Client),
        )
        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)
        supervisor.client.variables.get.return_value = VariableResponse(key="test_key", value="test_value")
        comms_send = mocker.spy(InProcessSupervisorComms, "send")

        received: list[Any] = []
        with (
            set_supervisor_comms(supervisor.comms),
            supervisor._setup_subprocess_socket() as child_sock,
        ):
            comms = CommsDecoder(socket=child_sock)
            reader = threading.Thread(
                target=lambda: received.append(comms.send(GetVariable(key="test_key"))), daemon=True
            )
            reader.start()
            reader.join(10)

            assert not reader.is_alive(), "supervisor never answered the request sent on its socket"
            child_sock.settimeout(0.1)
            with pytest.raises(TimeoutError):
                child_sock.recv(1)

        assert received == [VariableResult(key="test_key", value="test_value")]
        comms_send.assert_called_once_with(supervisor.comms, MaskSecret(value="test_value", name="test_key"))

    def test_inprocess_failure_callback_receives_exception(
        self,
        monkeypatch,
        make_ti_context,
    ):
        """Run a failing task via InProcessTestSupervisor and ensure the
        `on_failure_callback` receives `context['exception']`.
        """
        collected: list[BaseException | None] = [None]

        class _Failure(Exception):
            pass

        def failure_callback(context):
            collected[0] = context.get("exception")

        class FailingOperator(BaseOperator):
            def execute(self, context: Context):
                raise _Failure("boom")

        task = FailingOperator(task_id="failing", on_failure_callback=failure_callback)

        task.dag = DAG(dag_id="test_dag")

        # Create a simple TaskInstance datamodel to pass to the supervisor
        ti = TaskInstance(
            id=uuid7(),
            dag_version_id=uuid7(),
            dag_id="test_dag",
            task_id=task.task_id,
            run_id="r",
            try_number=1,
            queue="default",
        )

        # Patch the API client used by InProcessTestSupervisor to return a predictable TI context
        fake_task_instances = mock.MagicMock(spec_set=["start", "finish"])
        fake_task_instances.start.return_value = make_ti_context()
        fake_client = mock.MagicMock(spec_set=["task_instances"])
        fake_client.task_instances = fake_task_instances

        def fake_api_client(dag, attempt_id):
            assert dag is task.dag
            assert attempt_id == ti.id
            return fake_client

        monkeypatch.setattr(InProcessTestSupervisor, "_api_client", staticmethod(fake_api_client))

        result = InProcessTestSupervisor.start(what=ti, task=task)

        # Ensure the task failed and the callback saw the exception
        assert isinstance(result.error, _Failure)
        assert isinstance(collected[0], _Failure)


class TestInProcessSupervisorCommsAcrossThreads:
    """
    dag.test() serves a task's requests in the task's own process, possibly for several of the task's
    threads at once. While a request is served, the code serving it stops seeing the comms, and only
    that code: the task's other threads keep theirs. The in-process API server's side is covered in the
    execution API's test_app.py.
    """

    @staticmethod
    def _comms(serve):
        """In-process comms whose supervisor answers each request with ``serve(msg)``."""
        comms = InProcessSupervisorComms(supervisor=mock.Mock(spec=InProcessTestSupervisor))

        def handle_request(msg, log, req_id):
            sink = _IN_PROCESS_RESPONSE_SINK.get()
            assert sink is not None
            sink.append(serve(msg))

        comms.supervisor._handle_request.side_effect = handle_request
        return comms

    def test_only_the_code_serving_a_request_stops_seeing_the_comms(self):
        """
        While one thread's request is served, the task's other threads must keep their comms: seeing
        none, they would take their Variable and Connection lookups for the server side and find nothing.
        """
        seen: dict[str, object] = {}
        serving = threading.Event()
        sibling_read = threading.Event()

        def serve(msg):
            seen["serving"] = task_runner.get_supervisor_comms()
            serving.set()
            sibling_read.wait(5)
            return "done"

        def sibling():
            serving.wait(5)
            seen["sibling"] = task_runner.get_supervisor_comms()
            sibling_read.set()

        comms = self._comms(serve)
        with patch.object(task_runner, "SUPERVISOR_COMMS", comms, create=True):
            threads = [
                threading.Thread(target=comms.send, args=("request",)),
                threading.Thread(target=sibling),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(5)
            # Once answered, the sender sees its comms again, and the module attribute never went
            # away, which is what `from task_runner import SUPERVISOR_COMMS` needs.
            seen["after"] = task_runner.get_supervisor_comms()
            seen["attribute"] = hasattr(task_runner, "SUPERVISOR_COMMS")

        assert seen == {"serving": None, "sibling": comms, "after": comms, "attribute": True}

    def test_hide_supervisor_comms_restores_the_previous_state(self):
        with patch.object(task_runner, "SUPERVISOR_COMMS", "comms", create=True):
            with task_runner.hide_supervisor_comms():
                with task_runner.hide_supervisor_comms():
                    assert task_runner.get_supervisor_comms() is None
                assert task_runner.get_supervisor_comms() is None
            assert task_runner.get_supervisor_comms() == "comms"

    @pytest.mark.parametrize("serving", [False, True], ids=["task-code", "serving-a-request"])
    def test_mask_secret_is_forwarded_only_from_task_code(self, serving):
        from airflow.sdk.log import mask_secret

        comms = mock.Mock(spec=InProcessSupervisorComms)
        with patch.object(task_runner, "SUPERVISOR_COMMS", comms, create=True):
            with task_runner.hide_supervisor_comms() if serving else nullcontext():
                mask_secret("s3cr3t-value", "key")

        assert comms.send.called is not serving

    def test_with_an_older_core_the_comms_are_removed_while_a_request_is_served(self):
        """
        An airflow-core without ``airflow.process_context`` only checks whether ``SUPERVISOR_COMMS``
        exists, so its code serving the request must not find the attribute.
        """
        seen: dict[str, object] = {}

        def serve(msg):
            seen["serving"] = hasattr(task_runner, "SUPERVISOR_COMMS")
            return "done"

        comms = self._comms(serve)
        with (
            patch.object(task_runner, "SUPERVISOR_COMMS", comms, create=True),
            patch.object(supervisor, "_has_per_request_server_context", autospec=True, return_value=False),
        ):
            assert comms.send("request") == "done"
            seen["after"] = task_runner.get_supervisor_comms()

        assert seen == {"serving": False, "after": comms}


class TestInProcessClient:
    def test_no_retries(self):
        called = 0

        def noop_handler(request: httpx2.Request) -> httpx2.Response:
            nonlocal called
            called += 1
            return httpx2.Response(500)

        transport = httpx2.MockTransport(noop_handler)
        client = InProcessTestSupervisor._Client(
            base_url="http://local.invalid", token="", transport=transport
        )

        with pytest.raises(httpx2.HTTPStatusError):
            client.get("/goo")

        assert called == 1


@pytest.mark.parametrize(
    ("remote_logging", "remote_conn", "expected_env"),
    (
        pytest.param(True, "", "", id="no-conn-id"),
        pytest.param(True, "aws_default", "AIRFLOW_CONN_AWS_DEFAULT", id="explicit-default"),
        pytest.param(True, "my_aws", "AIRFLOW_CONN_MY_AWS", id="other"),
        pytest.param(False, "", "", id="no-remote-logging"),
    ),
)
def test_remote_logging_conn(remote_logging, remote_conn, expected_env, monkeypatch, mocker):
    # This doesn't strictly need the AWS provider, but it does need something that
    # airflow.config_templates.airflow_local_settings.DEFAULT_LOGGING_CONFIG knows about
    pytest.importorskip("airflow.providers.amazon", reason="'amazon' provider not installed")

    # This test is a little bit overly specific to how the logging is currently configured :/
    monkeypatch.delitem(sys.modules, "airflow.logging_config")
    monkeypatch.delitem(sys.modules, "airflow.config_templates.airflow_local_settings", raising=False)
    monkeypatch.delitem(sys.modules, "airflow.sdk.log", raising=False)

    def handle_request(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            status_code=200,
            json={
                # Minimal enough to pass validation, we don't care what fields are in here for the tests
                "conn_id": remote_conn,
                "conn_type": "aws",
                "host": None,
                "schema": None,
                "login": None,
                "password": None,
                "port": None,
                "extra": None,
            },
        )

    # Patch configurations in both airflow-core and task-sdk due to shared library refactoring.
    #
    # conf_vars() patches airflow.configuration.conf (airflow-core):
    #   - remote_logging: needed by airflow_local_settings.py to decide whether to set up REMOTE_TASK_LOG
    #   - remote_base_log_folder: needed by airflow_local_settings.py to create the CloudWatch handler
    #
    # task_sdk_conf_vars() patches airflow.sdk.configuration.conf (task-sdk):
    #   - remote_log_conn_id: needed by load_remote_conn_id() to return the correct connection id
    with conf_vars(
        {
            ("logging", "remote_logging"): str(remote_logging),
            ("logging", "remote_base_log_folder"): "cloudwatch://arn:aws:logs:::log-group:test",
            ("logging", "remote_log_conn_id"): remote_conn,
        }
    ):
        with conf_vars(
            {
                ("logging", "remote_log_conn_id"): remote_conn,
            }
        ):
            env = os.environ.copy()
            client = make_client(transport=httpx2.MockTransport(handle_request))

            with _remote_logging_conn(client):
                new_keys = os.environ.keys() - env.keys()
                if remote_logging and expected_env:
                    # _remote_logging_conn sets both the connection env var and _AIRFLOW_PROCESS_CONTEXT
                    assert new_keys == {expected_env, "_AIRFLOW_PROCESS_CONTEXT"}
                else:
                    assert not new_keys

            if remote_logging and expected_env:
                connection_available = {"available": False, "conn_uri": None}

                def mock_upload_to_remote(process_log, ti):
                    connection_available["available"] = expected_env in os.environ
                    connection_available["conn_uri"] = os.environ.get(expected_env)

                mocker.patch("airflow.sdk.log.upload_to_remote", side_effect=mock_upload_to_remote)

                activity_subprocess = ActivitySubprocess(
                    process_log=mocker.MagicMock(),
                    id=TI_ID,
                    pid=12345,
                    stdin=mocker.MagicMock(),
                    client=client,
                    process=mocker.MagicMock(),
                )
                activity_subprocess.ti = mocker.MagicMock()

                activity_subprocess._upload_logs()

                assert connection_available["available"], (
                    f"Connection {expected_env} was not available during upload_to_remote call"
                )
                assert connection_available["conn_uri"] is not None, "Connection URI was None during upload"


def test_log_upload_failures_are_non_fatal(mocker):
    proc = ActivitySubprocess(
        process_log=mocker.MagicMock(),
        id=TI_ID,
        pid=12345,
        stdin=mocker.MagicMock(),
        client=mocker.MagicMock(),
        process=mocker.MagicMock(),
    )
    proc.ti = mocker.MagicMock()

    mocker.patch(
        "airflow.sdk.execution_time.supervisor._remote_logging_conn",
        side_effect=RuntimeError("upload failed"),
    )

    proc._upload_logs()

    proc.process_log.exception.assert_called_once_with(
        "Failed to upload remote logs",
        ti_id=TI_ID,
        pid=12345,
    )


def test_logs_uploaded_even_when_state_update_fails(mocker):
    """`wait()` must upload remote logs even if the final state update raises.

    A failed state update (e.g. a transient API error) is exactly when the logs
    matter most for debugging, so `_upload_logs()` runs in a `finally` block and
    the original exception still propagates to the caller.
    """
    proc = ActivitySubprocess(
        process_log=mocker.MagicMock(),
        id=TI_ID,
        pid=12345,
        stdin=mocker.MagicMock(),
        client=mocker.MagicMock(),
        process=mocker.MagicMock(),
    )
    # Leave `_exit_code` unset so `wait()` doesn't short-circuit; the no-op
    # `_monitor_subprocess` mock leaves it as None and `wait()` defaults it to 1.
    mocker.patch.object(ActivitySubprocess, "_monitor_subprocess")
    mocker.patch.object(
        ActivitySubprocess,
        "update_task_state_if_needed",
        side_effect=httpx2.ConnectError("connection refused"),
    )
    upload_logs = mocker.patch.object(ActivitySubprocess, "_upload_logs")

    with pytest.raises(httpx2.ConnectError):
        proc.wait()

    upload_logs.assert_called_once_with()


def test_remote_logging_conn_sets_process_context(monkeypatch, mocker):
    """
    Test that _remote_logging_conn sets _AIRFLOW_PROCESS_CONTEXT=client.
    """
    pytest.importorskip("airflow.providers.amazon", reason="'amazon' provider not installed")
    from airflow.models.connection import Connection as CoreConnection
    from airflow.sdk.definitions.connection import Connection as SDKConnection

    monkeypatch.delitem(sys.modules, "airflow.logging_config")
    monkeypatch.delitem(sys.modules, "airflow.config_templates.airflow_local_settings", raising=False)
    monkeypatch.delitem(sys.modules, "airflow.sdk.log", raising=False)

    conn_id = "s3_conn_logs"
    conn_uri = "aws:///?region_name=us-east-1"

    def handle_request(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            status_code=200,
            json={
                "conn_id": conn_id,
                "conn_type": "aws",
                "host": None,
                "login": None,
                "password": None,
                "port": None,
                "schema": None,
                "extra": '{"region_name": "us-east-1"}',
            },
        )

    with conf_vars(
        {
            ("logging", "remote_logging"): "True",
            ("logging", "remote_base_log_folder"): "s3://bucket/logs",
            ("logging", "remote_log_conn_id"): conn_id,
        }
    ):
        with conf_vars(
            {
                ("logging", "remote_log_conn_id"): conn_id,
            }
        ):
            client = make_client(transport=httpx2.MockTransport(handle_request))

            assert os.getenv("_AIRFLOW_PROCESS_CONTEXT") is None

            conn_env_key = f"AIRFLOW_CONN_{conn_id.upper()}"

            with _remote_logging_conn(client):
                assert os.getenv("_AIRFLOW_PROCESS_CONTEXT") == "client"

                assert conn_env_key in os.environ
                stored_uri = os.environ[conn_env_key]
                assert stored_uri == conn_uri

                # Verify that Connection.get() uses SDK Connection class when _AIRFLOW_PROCESS_CONTEXT=client
                # Without _AIRFLOW_PROCESS_CONTEXT=client, _get_connection_class() would return core
                # Connection. While core Connection can handle URI deserialization via its __init__,
                # using SDK Connection ensures consistency and proper behavior in supervisor context.
                from airflow.sdk.execution_time.context import _get_connection

                retrieved_conn = _get_connection(conn_id)

                assert isinstance(retrieved_conn, SDKConnection)
                assert not isinstance(retrieved_conn, CoreConnection)
                assert retrieved_conn.conn_id == conn_id
                assert retrieved_conn.conn_type == "aws"

            # Verify _AIRFLOW_PROCESS_CONTEXT and env var is cleaned up
            assert os.getenv("_AIRFLOW_PROCESS_CONTEXT") is None
            assert conn_env_key not in os.environ


class TestSignalRetryLogic:
    """Test retry logic for exit codes (signals and non-signal failures) in ActivitySubprocess."""

    @pytest.mark.parametrize(
        "signal",
        [
            signal.SIGTERM,
            signal.SIGKILL,
            signal.SIGABRT,
            signal.SIGSEGV,
        ],
    )
    def test_signals_with_retry(self, mocker, signal):
        """Test that signals with task retries."""
        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )

        mock_watched_subprocess._exit_code = -signal
        mock_watched_subprocess._should_retry = True

        result = mock_watched_subprocess.final_state
        assert result == TaskInstanceState.UP_FOR_RETRY

    @pytest.mark.parametrize(
        "signal",
        [
            signal.SIGKILL,
            signal.SIGTERM,
            signal.SIGABRT,
            signal.SIGSEGV,
        ],
    )
    def test_signals_without_retry_always_fail(self, mocker, signal):
        """Test that signals without task retries enabled always fail."""
        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )
        mock_watched_subprocess._should_retry = False
        mock_watched_subprocess._exit_code = -signal

        result = mock_watched_subprocess.final_state
        assert result == TaskInstanceState.FAILED

    def test_non_signal_exit_code_with_retry_goes_to_up_for_retry(self, mocker):
        """Test that non-signal exit codes with retries enabled go to UP_FOR_RETRY."""
        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )
        mock_watched_subprocess._exit_code = 1
        mock_watched_subprocess._should_retry = True

        assert mock_watched_subprocess.final_state == TaskInstanceState.UP_FOR_RETRY

    def test_server_terminated_takes_precedence_over_retry(self, mocker):
        """Test that a server-terminated task stays SERVER_TERMINATED even with retries enabled."""
        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )
        mock_watched_subprocess._exit_code = 1
        mock_watched_subprocess._should_retry = True
        mock_watched_subprocess._terminal_state = SERVER_TERMINATED

        assert mock_watched_subprocess.final_state == SERVER_TERMINATED

    def test_non_signal_exit_code_without_retry_goes_to_failed(self, mocker):
        """Test that non-signal exit codes without retries enabled go to FAILED."""
        mock_watched_subprocess = ActivitySubprocess(
            process_log=mocker.MagicMock(),
            id=TI_ID,
            pid=12345,
            stdin=mocker.Mock(),
            process=mocker.Mock(),
            client=mocker.Mock(),
        )
        mock_watched_subprocess._exit_code = 1
        mock_watched_subprocess._should_retry = False

        assert mock_watched_subprocess.final_state == TaskInstanceState.FAILED


def test_remote_logging_conn_caches_connection_not_client(monkeypatch):
    """Test that connection caching doesn't retain API client references."""
    import gc
    import weakref

    monkeypatch.delitem(sys.modules, "airflow.logging_config")
    monkeypatch.delitem(sys.modules, "airflow.config_templates.airflow_local_settings", raising=False)
    monkeypatch.delitem(sys.modules, "airflow.sdk.log", raising=False)

    from airflow.sdk.execution_time import supervisor

    class ExampleBackend:
        def __init__(self):
            self.calls = 0

        def get_connection(self, conn_id: str):
            self.calls += 1
            from airflow.sdk.definitions.connection import Connection

            return Connection(conn_id=conn_id, conn_type="example")

    backend = ExampleBackend()
    monkeypatch.setattr(supervisor, "ensure_secrets_backend_loaded", lambda: [backend])
    monkeypatch.delenv("AIRFLOW_CONN_TEST_CONN", raising=False)

    with conf_vars(
        {
            ("logging", "remote_logging"): "True",
            ("logging", "remote_base_log_folder"): "s3://bucket/logs",
            ("logging", "remote_log_conn_id"): "test_conn",
        }
    ):

        def noop_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(200)

        clients = []
        for _ in range(3):
            client = make_client(transport=httpx2.MockTransport(noop_request))
            clients.append(weakref.ref(client))
            with _remote_logging_conn(client):
                pass
            client.close()
            del client

        gc.collect()
        assert backend.calls == 1, "Connection should be cached, not fetched multiple times"
        assert all(ref() is None for ref in clients), "Client instances should be garbage collected"


def test_fetch_remote_logging_conn_does_not_cache_none_result(mocker):
    """Test that connection caching doesn't cache failed lookups as None."""
    conn_id = "test_conn"
    client = mocker.Mock()
    mocker.patch.object(supervisor, "ensure_secrets_backend_loaded", return_value=[])
    mocker.patch.dict(supervisor._REMOTE_LOGGING_CONN_CACHE, {}, clear=True)
    client.connections.get.side_effect = [
        ErrorResponse(error=ErrorType.PERMISSION_DENIED),
        ConnectionResponse(
            conn_id=conn_id,
            conn_type="example",
            host=None,
            schema=None,
            login=None,
            password=None,
            port=None,
            extra=None,
        ),
    ]

    assert supervisor._fetch_remote_logging_conn(conn_id, client) is None
    assert conn_id not in supervisor._REMOTE_LOGGING_CONN_CACHE

    second_call_result = supervisor._fetch_remote_logging_conn(conn_id, client)
    assert second_call_result is not None
    assert second_call_result.conn_id == conn_id
    assert supervisor._REMOTE_LOGGING_CONN_CACHE[conn_id] is not None
    # The first call resulted in None and was not cached, so the second fetch calls the API again.
    assert client.connections.get.call_count == 2


def test_process_log_messages_from_subprocess(monkeypatch, caplog):
    from airflow.sdk._shared.logging.structlog import PER_LOGGER_LEVELS

    read_end, write_end = socket.socketpair()

    # Set global level at warning
    monkeypatch.setitem(PER_LOGGER_LEVELS, "", logging.WARNING)
    output_log = structlog.get_logger()

    gen = process_log_messages_from_subprocess(loggers=(output_log,))

    # We need to start up the generator to get it to the point it's at waiting on the yield
    next(gen)

    # Now we can send in messages to it.
    gen.send(b'{"level": "debug", "event": "A debug"}\n')
    gen.send(b'{"level": "error", "event": "An error"}\n')

    assert caplog.record_tuples == [
        (None, logging.DEBUG, "A debug"),
        (None, logging.ERROR, "An error"),
    ]


@pytest.mark.parametrize(
    "bad_timestamp",
    [
        pytest.param(1697190085, id="epoch-number"),
        pytest.param("2026-10-13T17:41", id="no-seconds"),
        # msgspec raises a plain DecodeError (not a ValidationError) for the newline, so this case
        # fails if the except clause only catches ValidationError.
        pytest.param("2026-10-13\n17:41:25", id="newline"),
    ],
)
def test_process_log_messages_keeps_line_with_invalid_timestamp(bad_timestamp, caplog, time_machine):
    time_machine.move_to(timezone.datetime(2026, 10, 15, 8, 0), tick=False)

    gen = process_log_messages_from_subprocess(loggers=(structlog.get_logger(),))
    next(gen)

    gen.send(
        msgspec.json.encode({"level": "info", "event": "Batch done", "timestamp": bad_timestamp}) + b"\n"
    )

    assert caplog.messages == ["Batch done"]
    assert {"timestamp": "2026-10-15T08:00:00Z", "invalid_timestamp": bad_timestamp} in caplog


@pytest.mark.parametrize(
    "error_message",
    ["write to closed file", "I/O operation on closed file"],
)
def test_process_log_messages_closed_logger_is_skipped(error_message):
    closed_logger = mock.Mock(spec=FilteringBoundLogger)
    closed_logger.log.side_effect = ValueError(error_message)

    good_logger = mock.Mock(spec=FilteringBoundLogger)

    def fake_reconfigure(logger, *args, **kwargs):
        return logger

    with (
        mock.patch(
            "airflow.sdk.execution_time.supervisor.reconfigure_logger",
            side_effect=fake_reconfigure,
        ),
        mock.patch.object(supervisor.log, "debug") as mock_debug,
    ):
        gen = process_log_messages_from_subprocess(loggers=(closed_logger, good_logger))
        next(gen)

        gen.send(b'{"level": "info", "event": "hello"}\n')
        gen.send(b'{"level": "info", "event": "world"}\n')

    assert good_logger.log.call_count == 2
    assert mock_debug.call_count == 2


def test_forward_to_log_closed_logger_is_skipped():
    closed_logger = mock.Mock(spec=FilteringBoundLogger)
    closed_logger.log.side_effect = ValueError("I/O operation on closed file")
    good_logger = mock.Mock(spec=FilteringBoundLogger)

    with mock.patch.object(supervisor.log, "debug") as mock_debug:
        gen = forward_to_log((closed_logger, good_logger), logger="task.stdout", level=logging.INFO)
        next(gen)
        gen.send(b"hello\n")
        gen.send(b"world\n")

    assert good_logger.log.call_count == 2
    good_logger.log.assert_any_call(logging.INFO, "hello", logger="task.stdout")
    good_logger.log.assert_any_call(logging.INFO, "world", logger="task.stdout")
    assert mock_debug.call_count == 2


def test_process_log_messages_unexpected_value_error_is_reraised():
    """A ValueError unrelated to a closed file handle must propagate, not be silently swallowed."""
    buggy_logger = mock.Mock(spec=FilteringBoundLogger)
    buggy_logger.log.side_effect = ValueError("unexpected formatting bug")

    def fake_reconfigure(log, *args, **kwargs):
        return log

    with mock.patch(
        "airflow.sdk.execution_time.supervisor.reconfigure_logger",
        side_effect=fake_reconfigure,
    ):
        gen = process_log_messages_from_subprocess(loggers=(buggy_logger,))
        next(gen)

        with pytest.raises(ValueError, match="unexpected formatting bug"):
            gen.send(b'{"level": "info", "event": "test"}\n')


def test_cleanup_sockets_after_kill_drains_logs_but_not_requests(mocker):
    request_read, request_write = socket.socketpair()
    stdout_read, stdout_write = socket.socketpair()
    log_read, log_write = socket.socketpair()

    subprocess = ActivitySubprocess(
        process_log=mocker.MagicMock(),
        id=TI_ID,
        pid=12345,
        stdin=stdout_write,
        client=mocker.Mock(),
        process=mocker.Mock(),
    )
    selector = selectors.DefaultSelector()
    subprocess.selector = selector

    request_handler = mock.Mock(return_value=False)
    stdout_handler = mock.Mock(return_value=False)
    log_handler = mock.Mock(return_value=False)

    def on_close(sock):
        selector.unregister(sock)
        subprocess._open_sockets.pop(sock, None)

    try:
        subprocess._open_sockets[request_read] = "requests"
        subprocess._open_sockets[stdout_read] = "stdout"
        subprocess._open_sockets[log_read] = "logs"

        selector.register(request_read, selectors.EVENT_READ, (request_handler, on_close))
        selector.register(stdout_read, selectors.EVENT_READ, (stdout_handler, on_close))
        selector.register(log_read, selectors.EVENT_READ, (log_handler, on_close))

        subprocess.cleanup_sockets_after_kill()

        request_handler.assert_not_called()
        stdout_handler.assert_called_once_with(stdout_read)
        log_handler.assert_called_once_with(log_read)
        assert not subprocess._open_sockets
        with pytest.raises((KeyError, ValueError)):
            selector.get_key(request_read)
    finally:
        selector.close()
        request_write.close()
        stdout_write.close()
        log_write.close()


def test_reinit_supervisor_comms(monkeypatch, client_with_ti_start, caplog):
    def subprocess_main():
        # This is run in the subprocess!

        # Ensure we follow the "protocol" and get the startup message before we do anything else
        c = CommsDecoder()
        c._get_response()

        # This mirrors what the VirtualEnvProvider puts in it's script
        script = """
            import os
            import sys
            import structlog

            from airflow.sdk import Connection
            from airflow.sdk.execution_time.task_runner import reinit_supervisor_comms

            reinit_supervisor_comms()

            Connection.get("a")
            print("ok")
            sys.stdout.flush()

            structlog.get_logger().info("is connected")
        """
        # Now we launch a new process, as VirtualEnvOperator will do
        subprocess.check_call([sys.executable, "-c", dedent(script)])

    client_with_ti_start.connections.get.return_value = ConnectionResult(
        conn_id="test_conn",
        conn_type="mysql",
        login="a",
        password="password1",
        host=None,
        schema=None,
        port=None,
        extra=None,
    )
    proc = ActivitySubprocess.start(
        dag_rel_path=os.devnull,
        bundle_info=FAKE_BUNDLE,
        what=TaskInstance(
            id="4d828a62-a417-4936-a7a6-2b3fabacecab",
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        client=client_with_ti_start,
        target=subprocess_main,
    )

    rc = proc.wait()

    assert rc == 0, caplog.text
    # Check that the log messages are write. We should expect stdout to apper right, and crucially, we should
    # expect logs from the venv process to appear without extra "wrapping"
    assert {
        "logger": "task.stdout",
        "event": "ok",
        "log_level": "info",
        "timestamp": mock.ANY,
    } in caplog, caplog.text
    assert {
        "logger_name": "task",
        "log_level": "info",
        "event": "is connected",
        "timestamp": mock.ANY,
    } in caplog, caplog.text


_NOBODY_UID = 65534


def _drop_root_if_needed():
    """Drop to a non-root UID so kernel dumpable checks actually apply (root/CAP_SYS_PTRACE bypasses them)."""
    if os.getuid() == 0:
        os.setuid(_NOBODY_UID)


@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_DUMPABLE is Linux-only")
def test_exec_bootstrap_restores_nondumpable_before_airflow_import():
    """The real exec bootstrap prelude sets PR_SET_DUMPABLE back to 0 (execve resets it to 1)."""
    probe = (
        "import ctypes\n"
        "libc = ctypes.CDLL(None, use_errno=True)\n"
        "after_exec = libc.prctl(3, 0, 0, 0, 0)\n"  # PR_GET_DUMPABLE, before the prelude runs
        + supervisor._CHILD_EXEC_PRELUDE
        + "print(after_exec, libc.prctl(3, 0, 0, 0, 0))\n"
    )
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - child
        try:
            os.close(read_fd)
            os.dup2(write_fd, 1)
            _make_process_nondumpable()  # what supervise_task() does before the fork
            os.execv(sys.executable, [sys.executable, "-c", probe])
        finally:
            os._exit(1)  # only reached if execv failed; never run pytest in the child
    os.close(write_fd)
    with os.fdopen(read_fd) as out:
        report = out.read().split()[-2:]  # anything the exec'd interpreter logs first is noise
    _, status = os.waitpid(pid, 0)
    assert status == 0, f"exec'd child exited with {status}"
    assert report == ["1", "0"], f"dumpable flag after exec, then after the prelude: {report}"


@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_DUMPABLE is Linux-only")
def test_nondumpable_blocks_sibling_proc_read():
    """A sibling process (same non-root UID) cannot read /proc/<pid>/environ or /proc/<pid>/mem of a nondumpable process."""
    import multiprocessing

    ctx = multiprocessing.get_context("fork")
    ready = ctx.Event()
    done = ctx.Event()
    result_queue = ctx.Queue()

    def target_fn():
        _drop_root_if_needed()
        _make_process_nondumpable()
        ready.set()
        done.wait(timeout=10)

    def reader_fn(target_pid):
        _drop_root_if_needed()
        blocked = []
        for proc_file in ("environ", "mem"):
            try:
                open(f"/proc/{target_pid}/{proc_file}").read()
            except PermissionError:
                blocked.append(proc_file)
        result_queue.put(blocked)

    target = ctx.Process(target=target_fn)
    target.start()
    try:
        assert ready.wait(timeout=5), "target process did not become ready"
        reader = ctx.Process(target=reader_fn, args=(target.pid,))
        reader.start()
        reader.join(timeout=5)
        blocked = result_queue.get(timeout=5)
        assert "environ" in blocked, "Sibling was able to read nondumpable process's /proc/environ"
        assert "mem" in blocked, "Sibling was able to read nondumpable process's /proc/mem"
    finally:
        done.set()
        target.join(timeout=5)
        if target.is_alive():
            target.kill()


@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_DUMPABLE is Linux-only")
def test_nondumpable_blocks_child_memory_read():
    """A forked child (same non-root UID) cannot read its nondumpable parent's /proc/<pid>/mem."""
    import multiprocessing

    ctx = multiprocessing.get_context("fork")
    result_queue = ctx.Queue()

    def parent_fn():
        _drop_root_if_needed()
        _make_process_nondumpable()
        parent_pid = os.getpid()
        child_pid = os.fork()
        if child_pid == 0:
            try:
                open(f"/proc/{parent_pid}/mem").read()
            except PermissionError:
                os._exit(0)
            else:
                os._exit(1)
        _, status = os.waitpid(child_pid, 0)
        result_queue.put(os.WEXITSTATUS(status) if os.WIFEXITED(status) else -1)

    proc = ctx.Process(target=parent_fn)
    proc.start()
    proc.join(timeout=10)
    exit_code = result_queue.get(timeout=5)
    assert exit_code == 0, "Child was able to read parent's /proc/mem — expected PermissionError"


@pytest.mark.skipif(sys.platform == "linux", reason="Test is for non-Linux platforms only")
def test_nondumpable_noop_on_non_linux():
    """On non-Linux, _make_process_nondumpable returns without error."""

    _make_process_nondumpable()


def test_in_process_api_server_serves_only_this_sdk_api_version():
    in_process_api_server.cache_clear()
    try:
        assert in_process_api_server().only_version == API_VERSION
    finally:
        in_process_api_server.cache_clear()


def test_in_process_api_server_caches_instance():
    """in_process_api_server() returns the same instance on repeated calls."""
    in_process_api_server.cache_clear()
    try:
        first = in_process_api_server()
        second = in_process_api_server()
        assert first is second

        in_process_api_server.cache_clear()
        third = in_process_api_server()
        assert third is not first
    finally:
        in_process_api_server.cache_clear()


def test_in_process_api_server_serves_while_debugger_paused():
    """dag.test() calls the API from the thread a debugger pauses, so the API's loop must keep running."""
    in_process_api_server.cache_clear()
    try:
        assert in_process_api_server().serve_while_debugger_paused is True
    finally:
        in_process_api_server.cache_clear()


def test_api_client_clears_dag_bag_override_when_dag_is_none():
    """_api_client(dag=None) removes stale dag_bag_from_app overrides set by a previous call."""
    from unittest.mock import MagicMock

    from airflow.api_fastapi.common.dagbag import dag_bag_from_app

    in_process_api_server.cache_clear()
    try:
        # First call with a dag sets the override
        mock_dag = MagicMock()
        InProcessTestSupervisor._api_client(dag=mock_dag)
        api = in_process_api_server()
        assert dag_bag_from_app in api.app.dependency_overrides

        # Second call with dag=None should remove it
        InProcessTestSupervisor._api_client(dag=None)
        assert dag_bag_from_app not in api.app.dependency_overrides
    finally:
        in_process_api_server.cache_clear()


@pytest.mark.parametrize(
    ("task_uses_exec", "target", "expected_use_exec"),
    [
        (True, supervisor._subprocess_main, True),
        (False, supervisor._subprocess_main, False),
        (True, lambda: None, False),
    ],
)
def test_activity_start_opts_into_fork_exec(monkeypatch, mocker, task_uses_exec, target, expected_use_exec):
    """ActivitySubprocess.start passes the task-process decision as use_exec, real entry point only."""
    monkeypatch.setattr(supervisor, "task_process_uses_exec", lambda: task_uses_exec)
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )

    ActivitySubprocess.start(
        dag_rel_path=os.devnull,
        bundle_info=FAKE_BUNDLE,
        what=TaskInstance(
            id="4d828a62-a417-4936-a7a6-2b3fabacecab",
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        client=MagicMock(spec=sdk_client.Client),
        target=target,
        logger=MagicMock(),
    )

    assert base_start.call_args.kwargs["use_exec"] is expected_use_exec
    assert base_start.call_args.kwargs["target"] is target


@pytest.mark.parametrize(
    ("task_uses_exec", "target", "expected_calls"),
    [
        pytest.param(False, supervisor._subprocess_main, ["import task runner", "fork"], id="bare-fork"),
        pytest.param(True, supervisor._subprocess_main, ["fork"], id="exec"),
        pytest.param(False, lambda: None, ["fork"], id="test-target"),
    ],
)
def test_activity_start_imports_task_runner_before_bare_fork(
    monkeypatch, mocker, task_uses_exec, target, expected_calls
):
    """A forked task process inherits the task runner from the supervisor; a spawned one imports its own."""
    calls = []

    def fork(*args, **kwargs):
        calls.append("fork")
        return MagicMock(spec=ActivitySubprocess)

    monkeypatch.setattr(supervisor, "task_process_uses_exec", lambda: task_uses_exec)
    mocker.patch.object(
        supervisor,
        "_import_task_runner_before_fork",
        autospec=True,
        side_effect=lambda: calls.append("import task runner"),
    )
    mocker.patch.object(supervisor.WatchedSubprocess, "start", autospec=True, side_effect=fork)

    ActivitySubprocess.start(
        dag_rel_path=os.devnull,
        bundle_info=FAKE_BUNDLE,
        what=TaskInstance(
            id="4d828a62-a417-4936-a7a6-2b3fabacecab",
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        client=MagicMock(spec=sdk_client.Client),
        target=target,
        logger=MagicMock(),
    )

    assert calls == expected_calls


def test_import_task_runner_before_fork_leaves_import_errors_to_the_child(monkeypatch):
    """A task runner that fails to import is reported by the child, which imports it again."""
    monkeypatch.setitem(sys.modules, "airflow.sdk.execution_time.task_runner", None)

    supervisor._import_task_runner_before_fork()


class TestTaskProcessUsesExec:
    """The config opt-in for fork+exec of the task process where the platform does not force it."""

    @pytest.mark.parametrize(
        ("platform", "config_value", "expected"),
        [
            ("darwin", None, True),
            ("darwin", "False", True),
            ("linux", None, False),
            ("linux", "False", False),
            ("linux", "True", True),
        ],
    )
    def test_task_process_uses_exec(self, monkeypatch, platform, config_value, expected):
        monkeypatch.setattr(supervisor.sys, "platform", platform)
        with conf_vars({("core", "execute_tasks_new_python_interpreter"): config_value}):
            assert supervisor.task_process_uses_exec() is expected


class TestResolveChildTarget:
    """Test rehydrating the exec'd child's entry point from _AIRFLOW_CHILD_TARGET."""

    def test_empty_defaults_to_subprocess_main(self):
        assert supervisor._resolve_child_target("") is supervisor._subprocess_main

    def test_module_level_function(self):
        resolved = supervisor._resolve_child_target("airflow.sdk.execution_time.supervisor:_subprocess_main")
        assert resolved is supervisor._subprocess_main

    def test_classmethod_entry_point(self):
        """A ``module:ClassName.method`` target rehydrates the bound classmethod (e.g. the triggerer's)."""
        resolved = supervisor._resolve_child_target(
            "airflow.sdk.execution_time.supervisor:WatchedSubprocess.start"
        )
        assert resolved == supervisor.WatchedSubprocess.start
        assert callable(resolved)

    def test_start_rejects_non_importable_target_under_exec(self):
        """A closure/lambda target can't be named for the exec'd child, so start() fails fast."""
        with pytest.raises(ValueError, match="top-level importable target"):
            supervisor.WatchedSubprocess.start(target=lambda: None, use_exec=True)


class TestStartUsesPosixSpawn:
    """use_exec=True goes through os.posix_spawn, never os.fork -- that's the whole point."""

    def _start(self, mocker, **kwargs):
        spawn = mocker.patch("airflow.sdk.execution_time.supervisor.os.posix_spawn", return_value=4321)
        fork = mocker.patch(
            "airflow.sdk.execution_time.supervisor.os.fork",
            side_effect=AssertionError("os.fork() must not be called when use_exec=True"),
        )
        mocker.patch("airflow.sdk.execution_time.supervisor.psutil.Process")
        supervisor.WatchedSubprocess.start(
            id=uuid7(), target=supervisor._subprocess_main, use_exec=True, **kwargs
        )
        return spawn, fork

    def test_does_not_call_fork(self, mocker):
        """The defining property of the fix: no os.fork() call exists on this path at all."""
        spawn, fork = self._start(mocker)
        fork.assert_not_called()
        spawn.assert_called_once()

    def test_spawns_the_bootstrap_with_the_target_env_var(self, mocker):
        spawn, _ = self._start(mocker)
        args, kwargs = spawn.call_args
        path, argv, env = args
        assert path == sys.executable
        assert argv == [sys.executable, "-c", supervisor._CHILD_EXEC_BOOTSTRAP]
        assert env["_AIRFLOW_CHILD_TARGET"] == "airflow.sdk.execution_time.supervisor:_subprocess_main"

    def test_file_actions_dup2_the_four_fds(self, mocker):
        spawn, _ = self._start(mocker)
        file_actions = spawn.call_args.kwargs["file_actions"]
        targets = {new_fd for _, _, new_fd in file_actions}
        assert targets == {0, 1, 2, 3}
        assert all(action == os.POSIX_SPAWN_DUP2 for action, _, _ in file_actions)

    def test_setpgroup_passed_when_new_process_group(self, mocker):
        spawn, _ = self._start(mocker, new_process_group=True)
        assert spawn.call_args.kwargs["setpgroup"] == 0

    def test_setpgroup_omitted_when_not_new_process_group(self, mocker):
        spawn, _ = self._start(mocker, new_process_group=False)
        assert "setpgroup" not in spawn.call_args.kwargs

    @pytest.mark.skipif(sys.platform == "win32", reason="os.fork/os.register_at_fork are POSIX-only")
    def test_hanging_after_fork_handler_wedges_bare_fork_but_not_posix_spawn(self):
        """
        A handler registered via os.register_at_fork(after_in_child=...) that never
        returns wedges a bare-forked child forever, but does not affect a posix_spawn'd
        child at all -- posix_spawn never runs it.

        Runs in a disposable subprocess: os.register_at_fork() has no unregister call,
        so registering a permanently-hanging one here would otherwise poison every later
        fork in this pytest worker for the rest of the test run.
        """
        probe = """
import os, sys, time

def _hangs_forever():
    while True:
        time.sleep(3600)

os.register_at_fork(after_in_child=_hangs_forever)

r, w = os.pipe()
pid = os.fork()
if pid == 0:
    os.write(w, b"unreachable")
    os._exit(0)
os.close(w)
os.set_blocking(r, False)
deadline = time.monotonic() + 2
hung = True
while time.monotonic() < deadline:
    try:
        if os.read(r, 1):
            hung = False
            break
    except BlockingIOError:
        time.sleep(0.01)
os.close(r)
os.kill(pid, 9)
os.waitpid(pid, 0)
if not hung:
    print("FAIL: bare fork did not hang despite the handler")
    sys.exit(1)

r2, w2 = os.pipe()
os.set_inheritable(w2, True)
pid2 = os.posix_spawn(
    sys.executable,
    [sys.executable, "-c", "print('ok')"],
    os.environ,
    file_actions=[(os.POSIX_SPAWN_DUP2, w2, 1)],
)
os.close(w2)
os.set_blocking(r2, False)
deadline = time.monotonic() + 2
spawned_ok = False
while time.monotonic() < deadline:
    try:
        data = os.read(r2, 8)
        if data.strip() == b"ok":
            spawned_ok = True
            break
    except BlockingIOError:
        time.sleep(0.01)
os.close(r2)
os.waitpid(pid2, 0)
if not spawned_ok:
    print("FAIL: posix_spawn hung too, despite the same handler still registered")
    sys.exit(1)

print("PASS")
"""
        result = subprocess.run(
            [sys.executable, "-c", probe], capture_output=True, text=True, timeout=15, check=False
        )
        assert result.stdout.strip() == "PASS", f"stdout={result.stdout!r} stderr={result.stderr!r}"


@pytest.mark.usefixtures("disable_capturing")
def test_fork_exec_bootstrap_runs_an_importable_target_end_to_end(
    captured_logs, time_machine, monkeypatch, client_with_ti_start
):
    """
    Drive the real ``os.execv`` bootstrap: the fresh interpreter runs ``_CHILD_EXEC_BOOTSTRAP``,
    rebuilds FDs 0-3, rehydrates the target by name and hands it to ``_fork_main``.

    The probe stands in for ``_subprocess_main`` rather than running the task runner: the
    suite stubs plugin loading in-process (conftest ``_get_plugins``), which a bare-forked
    child inherits and a fresh interpreter cannot.
    """
    tests_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    monkeypatch.setenv(
        "PYTHONPATH", os.pathsep.join(p for p in (tests_dir, os.environ.get("PYTHONPATH", "")) if p)
    )
    monkeypatch.setattr(supervisor, "task_process_uses_exec", lambda: True)
    # ActivitySubprocess.start only execs its own entry point; let the probe be that entry point.
    monkeypatch.setattr(supervisor, "_subprocess_main", exec_probe_target.exec_probe_main)
    time_machine.move_to(timezone.datetime(2024, 11, 7, 12, 34, 56, 78901), tick=False)

    proc = ActivitySubprocess.start(
        dag_rel_path=os.devnull,
        bundle_info=FAKE_BUNDLE,
        what=TaskInstance(
            id="4d828a62-a417-4936-a7a6-2b3fabacecab",
            task_id="b",
            dag_id="c",
            run_id="d",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        client=client_with_ti_start,
        target=exec_probe_target.exec_probe_main,
    )

    assert proc.wait() == 0, captured_logs
    assert {
        "logger": "task.stdout",
        "event": "exec-probe-ok",
        "level": "info",
        "timestamp": "2024-11-07T12:34:56.078901Z",
    } in captured_logs


class TestChildExecMain:
    """Test the fork+exec child entry point."""

    def test_bootstrap_is_prelude_then_entry_point(self):
        assert supervisor._CHILD_EXEC_BOOTSTRAP.startswith(supervisor._CHILD_EXEC_PRELUDE)
        assert supervisor._CHILD_EXEC_BOOTSTRAP.rstrip().endswith("_child_exec_main()")
        compile(supervisor._CHILD_EXEC_BOOTSTRAP, "<bootstrap>", "exec")

    def test_prelude_survives_an_interpreter_without_ctypes(self):
        """Without _ctypes the prelude must fall through to the logged fallback, not kill the task."""
        probe = (
            "import sys\nsys.modules['_ctypes'] = None\n" + supervisor._CHILD_EXEC_PRELUDE + "print('ok')\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", probe], capture_output=True, text=True, timeout=60, check=False
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == "ok"

    def test_reapplies_nondumpable_before_running_the_target(self, monkeypatch):
        """The logged fallback for the bootstrap prelude runs before _fork_main hands off."""
        calls: list[str] = []
        monkeypatch.setattr(supervisor, "_make_process_nondumpable", lambda: calls.append("nondumpable"))
        monkeypatch.setattr(supervisor, "_fork_main", lambda *a: calls.append("fork_main"))
        monkeypatch.setattr(supervisor, "_resolve_child_target", lambda dotted: supervisor._subprocess_main)
        monkeypatch.setattr(supervisor, "socket", lambda fileno: MagicMock())
        monkeypatch.setenv("_AIRFLOW_CHILD_TARGET", "airflow.sdk.execution_time.supervisor:_subprocess_main")

        supervisor._child_exec_main()

        assert calls == ["nondumpable", "fork_main"]

    def test_uses_fds_0123_and_inherits_log_channel(self, monkeypatch):
        """_child_exec_main wraps FDs 0/1/2 as sockets and passes log_fd=3 (inherited log channel)."""
        # _child_exec_main expects FDs 0/1/2 to be sockets (dup2'd by the
        # parent before exec) and the structured log channel inherited on FD 3.
        req_a, req_b = socket.socketpair()
        out_a, out_b = socket.socketpair()
        err_a, err_b = socket.socketpair()

        # Save originals so we can restore after the test.
        saved_0 = os.dup(0)
        saved_1 = os.dup(1)
        saved_2 = os.dup(2)

        # The parent names the entry point to run via this env var.
        monkeypatch.setenv("_AIRFLOW_CHILD_TARGET", "airflow.sdk.execution_time.supervisor:_subprocess_main")

        try:
            os.dup2(req_a.fileno(), 0)
            os.dup2(out_a.fileno(), 1)
            os.dup2(err_a.fileno(), 2)

            captured = {}

            def mock_fork_main(requests, stdout, stderr, log_fd, target):
                captured["requests_fd"] = requests.fileno()
                captured["stdout_fd"] = stdout.fileno()
                captured["stderr_fd"] = stderr.fileno()
                captured["log_fd"] = log_fd
                captured["target"] = target
                # Detach so the mock return doesn't double-close FDs that
                # _child_exec_main's socket objects also own.
                requests.detach()
                stdout.detach()
                stderr.detach()

            monkeypatch.setattr(supervisor, "_fork_main", mock_fork_main)

            supervisor._child_exec_main()

            assert captured["requests_fd"] == 0
            assert captured["stdout_fd"] == 1
            assert captured["stderr_fd"] == 2
            assert captured["log_fd"] == 3
            assert captured["target"] is supervisor._subprocess_main
            # The env var is consumed (popped) so it does not leak to grandchildren.
            assert "_AIRFLOW_CHILD_TARGET" not in os.environ
        finally:
            # Restore original FDs.
            os.dup2(saved_0, 0)
            os.dup2(saved_1, 1)
            os.dup2(saved_2, 2)
            os.close(saved_0)
            os.close(saved_1)
            os.close(saved_2)
            for s in [req_a, req_b, out_a, out_b, err_a, err_b]:
                s.close()


def test_ipc_trace_context_propagation(mocker):
    """Full IPC propagation chain: _make_frame injects the active span; handle_requests restores it."""
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(InMemorySpanExporter()))
    tracer = provider.get_tracer("test")

    # Task-runner side: _make_frame injects the active span via the real propagator.
    with tracer.start_as_current_span("task_span") as span:
        frame = CommsDecoder(socket=None)._make_frame(GetVariable(key="k"))  # type: ignore[arg-type]
        expected_span_id = span.get_span_context().span_id

    assert frame.context_carrier is not None
    assert f"{expected_span_id:016x}" in frame.context_carrier.get("traceparent", "")

    # Supervisor side: handle_requests extracts and restores the context before dispatch.
    # Capture the active span from inside the client call — exercises the full dispatch path.
    _, write_end = socket.socketpair()
    proc = ActivitySubprocess(
        process_log=mocker.MagicMock(),
        id=TI_ID,
        pid=12345,
        stdin=write_end,
        client=mocker.Mock(),
        process=mocker.Mock(),
    )
    captured: list[int] = []

    def capture_on_get(key):
        captured.append(get_current_span().get_span_context().span_id)
        return VariableResult(key=key, value="v")

    proc.client.variables.get.side_effect = capture_on_get

    generator = proc.handle_requests(log=mocker.Mock())
    next(generator)
    generator.send(frame)

    assert captured == [expected_span_id]
    # Context is detached after dispatch — no leak.
    assert get_current_span().get_span_context().span_id != expected_span_id


class TestMakeBufferedSocketReader:
    """Tests for the data= pre-seeding parameter added to make_buffered_socket_reader.

    The ``data`` kwarg lets callers inject bytes that arrived on the socket
    before the selector loop started (e.g. bytes drained from a subprocess
    stdout/stderr pipe while waiting for a TCP handshake).  Complete lines
    in ``data`` must be dispatched to the generator immediately on
    construction; partial lines must be held in the buffer until the socket
    delivers the remainder.
    """

    def _collecting_gen(self, received: list[bytes]):
        """Generator that appends every line sent to it into *received*."""
        while True:
            line = yield
            received.append(bytes(line))

    def test_empty_data_dispatches_nothing_before_socket_reads(self):
        received: list[bytes] = []
        on_close = MagicMock()
        make_buffered_socket_reader(self._collecting_gen(received), data=b"", on_close=on_close)
        assert received == []

    def test_complete_line_in_data_dispatched_immediately(self):
        received: list[bytes] = []
        on_close = MagicMock()
        make_buffered_socket_reader(self._collecting_gen(received), data=b"hello\n", on_close=on_close)
        assert received == [b"hello\n"]

    def test_multiple_complete_lines_in_data_all_dispatched(self):
        received: list[bytes] = []
        on_close = MagicMock()
        make_buffered_socket_reader(
            self._collecting_gen(received), data=b"line1\nline2\nline3\n", on_close=on_close
        )
        assert received == [b"line1\n", b"line2\n", b"line3\n"]

    def test_partial_line_in_data_held_until_socket_completes_it(self):
        """A line without a trailing newline in data must not be dispatched
        until the socket delivers the rest of the line."""
        received: list[bytes] = []
        on_close = MagicMock()
        r, w = socket.socketpair()
        try:
            cb, _ = make_buffered_socket_reader(
                self._collecting_gen(received), data=b"partial", on_close=on_close
            )
            assert received == []  # incomplete line — must not fire yet
            w.sendall(b" rest\n")
            cb(r)
            assert received == [b"partial rest\n"]
        finally:
            r.close()
            w.close()

    def test_complete_and_partial_lines_in_data_only_complete_dispatched(self):
        """Only the complete line is flushed on construction; the trailing
        fragment is retained and completed by subsequent socket reads."""
        received: list[bytes] = []
        on_close = MagicMock()
        r, w = socket.socketpair()
        try:
            cb, _ = make_buffered_socket_reader(
                self._collecting_gen(received), data=b"full\nincomplete", on_close=on_close
            )
            assert received == [b"full\n"]
            w.sendall(b" suffix\n")
            cb(r)
            assert received == [b"full\n", b"incomplete suffix\n"]
        finally:
            r.close()
            w.close()

    def test_data_pre_seeding_does_not_trigger_on_close(self):
        """Flushing pre-seeded lines must never invoke the on_close callback."""
        received: list[bytes] = []
        on_close = MagicMock()
        make_buffered_socket_reader(self._collecting_gen(received), data=b"line\n", on_close=on_close)
        on_close.assert_not_called()

    def test_socket_data_appended_after_pre_seeded_data(self):
        """Bytes arriving on the socket are appended after any pre-seeded
        partial content, preserving message order."""
        received: list[bytes] = []
        on_close = MagicMock()
        r, w = socket.socketpair()
        try:
            cb, _ = make_buffered_socket_reader(
                self._collecting_gen(received), data=b"seeded\n", on_close=on_close
            )
            w.sendall(b"live\n")
            cb(r)
            assert received == [b"seeded\n", b"live\n"]
        finally:
            r.close()
            w.close()

    def test_unterminated_line_sent_once_when_eof_is_seen_twice(self):
        received: list[bytes] = []
        r, w = socket.socketpair()
        try:
            cb, _ = make_buffered_socket_reader(
                self._collecting_gen(received), data=b"partial", on_close=lambda sock: None
            )
            w.close()
            assert cb(r) is False
            assert cb(r) is False
            assert received == [b"partial"]
        finally:
            r.close()


class TestLengthPrefixedFrameReader:
    @pytest.mark.parametrize(
        ("wire", "clean"), [(b"", True), (b"\x00\x00", False), (b"\x00\x00\x00\x04x", False)]
    )
    def test_clean_eof_excludes_truncated_frames(self, wire, clean):
        def consume():
            while True:
                yield

        reader, writer = socket.socketpair()
        on_eof = MagicMock()
        cb, _ = supervisor.length_prefixed_frame_reader(consume(), on_close=MagicMock(), on_clean_eof=on_eof)
        try:
            writer.sendall(wire)
            writer.close()
            while cb(reader):
                pass
            assert on_eof.call_count == int(clean)
        finally:
            reader.close()
            writer.close()

    def test_recovers_from_short_read_on_header(self):
        received: list[_RequestFrame] = []

        def collecting_gen():
            while True:
                frame = yield
                received.append(frame)

        payload = msgspec.msgpack.encode(_RequestFrame(id=42, body={"key": "foo"}))
        wire = len(payload).to_bytes(4, byteorder="big") + payload

        class ChunkedSocket:
            def __init__(self, data: bytes, chunk_size: int):
                self._data = data
                self._chunk_size = chunk_size
                self._pos = 0

            def recv(self, n):
                remaining = self._data[self._pos :]
                if not remaining:
                    return b""
                chunk = remaining[: min(n, self._chunk_size)]
                self._pos += len(chunk)
                return chunk

            def recv_into(self, buf):
                remaining = self._data[self._pos :]
                if not remaining:
                    return 0
                take = min(len(buf), self._chunk_size, len(remaining))
                buf[:take] = remaining[:take]
                self._pos += take
                return take

        sock = ChunkedSocket(wire, chunk_size=2)
        on_close = MagicMock()
        cb, _ = supervisor.length_prefixed_frame_reader(collecting_gen(), on_close=on_close)

        for _ in range(len(wire) + 1):
            if not cb(sock):
                break
            if received:
                break

        assert received == [_RequestFrame(id=42, body={"key": "foo"})]
