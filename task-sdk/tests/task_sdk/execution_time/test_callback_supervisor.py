#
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
"""Tests for the callback supervisor module."""

from __future__ import annotations

import io
import json
import os
import selectors
import signal
import socket
import sys
import textwrap
import time
import types
import uuid
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import timedelta
from io import BytesIO
from operator import attrgetter
from threading import Event
from typing import Any, get_args
from unittest.mock import ANY, Mock, create_autospec, patch

import httpx2
import msgspec
import pytest
import structlog
from pydantic import TypeAdapter
from structlog.typing import FilteringBoundLogger
from task_sdk import make_client

from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.sdk import DAG, BaseNotifier, CallbackMeta, CallbackSource, DeadlineContext, Param, timezone
from airflow.sdk._shared.module_loading import get_unique_dag_module_name
from airflow.sdk.api.client import (
    API_TIMEOUT,
    AssetOperations,
    CallbackOperations,
    Client,
    ServerResponseError,
    VariableOperations,
)
from airflow.sdk.api.datamodels._generated import (
    CallbackTerminalState,
    DagCallbackContext,
    DagRunState,
    DagRunType,
    PrevSuccessfulDagRunResponse,
    TaskCallbackContext,
    TaskInstance,
    TaskInstanceState,
    VariableResponse,
    XComResponse,
)
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.callback_supervisor import (
    _CALLBACK_REQUEST_TYPES,
    CallbackStartupDetails,
    CallbackSubprocess,
    CallbackToSupervisor,
    Path,
    _CallbackHeartbeat,
    _parse_callback_dag,
    _run_callback_entrypoint,
    execute_callback,
    supervise_callback,
)
from airflow.sdk.execution_time.comms import (
    AssetResult,
    AssetsByAliasResult,
    BundleInfo,
    CommsDecoder,
    ConnectionResult,
    DagRunResult,
    ErrorResponse,
    GetAssetsByAlias,
    GetConnection,
    GetDagRun,
    GetPrevSuccessfulDagRun,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    MaskSecret,
    PutVariable,
    VariableKeysResult,
    VariableResult,
    XComResult,
    _RequestFrame,
    _ResponseFrame,
)
from airflow.sdk.execution_time.context import build_deadline_callback_context
from airflow.sdk.execution_time.supervisor import (
    ProcessTracker,
    _CallbackIOThread,
    length_prefixed_frame_reader,
)
from airflow.sdk.plugins_manager import AirflowPlugin

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.mock_plugins import mock_plugin_manager

LOG = structlog.get_logger()

DAG_RUN = DagRunResult(
    dag_id="ctx_dag",
    run_id="ctx_run",
    logical_date=timezone.datetime(2024, 6, 15, 12, 30),
    data_interval_start=timezone.datetime(2024, 6, 15),
    data_interval_end=timezone.datetime(2024, 6, 16),
    run_after=timezone.datetime(2024, 6, 16),
    start_date=timezone.datetime(2024, 6, 15, 12, 30),
    end_date=None,
    partition_key=None,
    run_type=DagRunType.SCHEDULED,
    state=DagRunState.RUNNING,
    consumed_asset_events=[],
)


def callback_no_args():
    """A simple callback that takes no arguments."""
    return "ok"


def callback_with_kwargs(arg1, arg2):
    """A callback that accepts keyword arguments."""
    return f"{arg1}-{arg2}"


def callback_that_raises():
    """A callback that always raises."""
    raise ValueError("something went wrong")


received_kwargs: dict[str, Any] = {}


def callback_recording_kwargs(**kwargs):
    """A callback that records the kwargs it was called with."""
    received_kwargs.clear()
    received_kwargs.update(kwargs)


class CallableClass:
    """A class that returns a callable instance (like BaseNotifier)."""

    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def __call__(self, context):
        return "notified"


class TestExecuteCallback:
    @pytest.mark.parametrize(
        ("path", "kwargs", "dag_rel_path", "bundle_path", "expect_success", "error_contains"),
        [
            pytest.param(
                f"{__name__}.callback_no_args",
                {},
                Path("test.py"),
                Path("bundle/path"),
                True,
                None,
                id="successful_no_args",
            ),
            pytest.param(
                f"{__name__}.callback_with_kwargs",
                {"arg1": "hello", "arg2": "world"},
                Path("test.py"),
                Path("bundle/path"),
                True,
                None,
                id="successful_with_kwargs",
            ),
            pytest.param(
                f"{__name__}.CallableClass",
                {"msg": "alert"},
                Path("test.py"),
                Path("bundle/path"),
                True,
                None,
                id="callable_class_pattern",
            ),
            pytest.param(
                "",
                {},
                Path("test.py"),
                Path("bundle/path"),
                False,
                "Callback path not found",
                id="empty_path",
            ),
            pytest.param(
                "nonexistent.module.function",
                {},
                Path("test.py"),
                Path("bundle/path"),
                False,
                "ModuleNotFoundError",
                id="import_error",
            ),
            pytest.param(
                f"{__name__}.callback_that_raises",
                {},
                Path("test.py"),
                Path("bundle/path"),
                False,
                "ValueError",
                id="execution_error",
            ),
            pytest.param(
                f"{__name__}.nonexistent_function_xyz",
                {},
                Path("test.py"),
                Path("bundle/path"),
                False,
                "AttributeError",
                id="attribute_error",
            ),
        ],
    )
    def test_execute_callback(self, path, kwargs, dag_rel_path, bundle_path, expect_success, error_contains):
        log = structlog.get_logger()
        success, error = execute_callback(
            callback_path=path,
            callback_kwargs=kwargs,
            dag_rel_path=dag_rel_path,
            bundle_path=bundle_path,
            log=log,
        )

        assert success is expect_success
        if error_contains:
            assert error_contains in error
        else:
            assert error is None

    @pytest.mark.parametrize(
        "encoded_kwargs",
        [
            pytest.param(
                {
                    "interval": {"__classname__": "datetime.timedelta", "__version__": 2, "__data__": 3600.0},
                    "pair": {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1, 2]},
                    "plain": {"nested": [1, "two"]},
                },
                id="current",
            ),
            pytest.param(
                {
                    "interval": {"__type": "timedelta", "__var": 3600.0},
                    "pair": {"__type": "tuple", "__var": [1, 2]},
                    "plain": {"nested": [1, "two"]},
                },
                id="legacy",
            ),
        ],
    )
    def test_execute_callback_decodes_serde_encoded_kwargs(self, encoded_kwargs):
        context = {"dag_run": {"dag_id": "test_dag"}, "deadline": {"id": "1"}}

        success, error = execute_callback(
            callback_path=f"{__name__}.callback_recording_kwargs",
            callback_kwargs={**encoded_kwargs, "context": context},
            dag_rel_path=Path("test.py"),
            bundle_path=Path("bundle/path"),
            log=structlog.get_logger(),
            callback_kwargs_encoding="serde",
        )

        assert (success, error) == (True, None)
        assert received_kwargs == {
            "interval": timedelta(hours=1),
            "pair": (1, 2),
            "plain": {"nested": [1, "two"]},
            "context": context,
        }

    def test_execute_callback_passes_kwargs_as_is_without_encoding(self):
        kwargs = {
            "interval": {"__classname__": "datetime.timedelta", "__version__": 2, "__data__": 3600.0},
            "plain": {"nested": [1, "two"]},
        }

        success, error = execute_callback(
            callback_path=f"{__name__}.callback_recording_kwargs",
            callback_kwargs=kwargs,
            dag_rel_path=Path("test.py"),
            bundle_path=Path("bundle/path"),
            log=structlog.get_logger(),
        )

        assert (success, error) == (True, None)
        assert received_kwargs == kwargs

    def test_execute_callback_fails_on_unsupported_kwargs_encoding(self):
        success, error = execute_callback(
            callback_path=f"{__name__}.callback_recording_kwargs",
            callback_kwargs={"arg1": "value1"},
            dag_rel_path=Path("test.py"),
            bundle_path=Path("bundle/path"),
            log=structlog.get_logger(),
            callback_kwargs_encoding="unknown",
        )

        assert success is False
        assert "Unsupported callback kwargs encoding" in error

    def test_execute_callback_reuses_the_dag_module_parsed_for_the_context(self, monkeypatch):
        """The Dag file isn't run again, even when the Dag processor parsed it under another path."""
        module = types.ModuleType("my_dag")
        module.my_callback = callback_recording_kwargs
        parsed_name = get_unique_dag_module_name(os.fspath(Path("/bundle/my_dag.py")))
        monkeypatch.setitem(sys.modules, parsed_name, module)

        success, error = execute_callback(
            "unusual_prefix_0123abcd_my_dag.my_callback", {"arg": 1}, Path("my_dag.py"), Path("/bundle"), LOG
        )

        assert (success, error) == (True, None)
        assert received_kwargs == {"arg": 1}


class TestCallbackHandleRequest:
    """Verify that CallbackSubprocess._handle_request dispatches each message type to the correct handler."""

    @dataclass
    class ClientMock:
        method_path: str
        args: tuple = ()
        kwargs: dict | None = None
        response: Any = None

        def __post_init__(self):
            if self.kwargs is None:
                self.kwargs = {}

    @dataclass
    class RequestCase:
        message: Any
        test_id: str
        client_mock: Any = None  # Should be ClientMock but Python can't forward-ref sibling nested classes
        mask_secret_args: tuple | None = None

    REQUEST_CASES = [
        RequestCase(
            message=GetAssetsByAlias(alias_name="inlet_alias"),
            test_id="resolve_asset_alias_from_callback_context",
            client_mock=ClientMock(
                method_path="assets.get_by_alias",
                kwargs={"alias_name": "inlet_alias"},
                response=AssetsByAliasResult(assets=[]),
            ),
        ),
        RequestCase(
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
        ),
        RequestCase(
            message=GetConnection(conn_id="test_conn"),
            test_id="get_connection_with_password",
            client_mock=ClientMock(
                method_path="connections.get",
                args=("test_conn",),
                response=ConnectionResult(
                    conn_id="test_conn",
                    conn_type="mysql",
                    password="secret",
                    host=None,
                    schema=None,
                    login=None,
                    port=None,
                    extra=None,
                ),  # type: ignore[call-arg]
            ),
            mask_secret_args=("secret",),
        ),
        RequestCase(
            message=GetVariable(key="test_key"),
            test_id="get_variable",
            client_mock=ClientMock(
                method_path="variables.get",
                args=("test_key",),
                response=VariableResult(key="test_key", value="test_value"),
            ),
        ),
        RequestCase(
            message=GetVariableKeys(prefix="test_"),
            test_id="get_variable_keys",
            client_mock=ClientMock(
                method_path="variables.keys",
                kwargs={"prefix": "test_", "limit": 1000, "offset": 0},
                response=VariableKeysResult(keys=["test_key"], total_entries=1),
            ),
        ),
        RequestCase(
            message=GetXCom(
                key="return_value",
                dag_id="test_dag",
                run_id="test_run_1",
                task_id="upstream_task",
            ),
            test_id="get_xcom",
            client_mock=ClientMock(
                method_path="xcoms.get",
                args=("test_dag", "test_run_1", "upstream_task", "return_value", None, False),
                kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
                response=XComResponse(key="return_value", value="xcom_payload"),
            ),
        ),
        RequestCase(
            message=GetXCom(
                key="custom_key",
                dag_id="dag_a",
                run_id="run_42",
                task_id="task_b",
                map_index=3,
                include_prior_dates=True,
            ),
            test_id="get_xcom_with_map_index",
            client_mock=ClientMock(
                method_path="xcoms.get",
                args=("dag_a", "run_42", "task_b", "custom_key", 3, True),
                kwargs={"previous_iteration": False, "region_id": None, "region_index": None},
                response=XComResponse(key="custom_key", value={"nested": "data"}),
            ),
        ),
        RequestCase(
            message=MaskSecret(value="super_secret", name="api_key"),
            test_id="mask_secret",
            mask_secret_args=("super_secret", "api_key"),
        ),
        RequestCase(
            message=GetDagRun(dag_id="ctx_dag", run_id="ctx_run"),
            test_id="get_dag_run",
            client_mock=ClientMock(
                method_path="dag_runs.get_detail",
                args=("ctx_dag", "ctx_run"),
                response=DAG_RUN,
            ),
        ),
        RequestCase(
            message=PutVariable(key="k", value="v", description=None),
            test_id="put_variable",
            client_mock=ClientMock(method_path="variables.set", args=("k", "v", None), response=None),
        ),
        RequestCase(
            message=GetPrevSuccessfulDagRun(ti_id=uuid.UUID("12345678-1234-5678-1234-567812345678")),
            test_id="get_prev_successful_dag_run",
            client_mock=ClientMock(
                # The callback's own endpoint: the task-instance one knows no callback id.
                method_path="callbacks.get_previous_successful_dagrun",
                args=("12345678-1234-5678-1234-567812345678",),
                response=PrevSuccessfulDagRunResponse(),
            ),
        ),
    ]

    @pytest.fixture
    def callback_subprocess(self, mocker):
        read_end, write_end = socket.socketpair()
        proc = CallbackSubprocess(
            process_log=mocker.MagicMock(),
            id="12345678-1234-5678-1234-567812345678",
            pid=12345,
            stdin=write_end,
            client=mocker.Mock(),
            process=mocker.Mock(),
        )
        return proc, read_end

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret")
    @pytest.mark.parametrize("test_case", REQUEST_CASES, ids=lambda tc: tc.test_id)
    def test_handle_requests(
        self,
        mock_mask_secret,
        callback_subprocess,
        mocker,
        test_case,
    ):
        client_mock = test_case.client_mock

        proc, _read_end = callback_subprocess
        proc.is_dag_attribute = True

        if client_mock:
            mock_client_method = attrgetter(client_mock.method_path)(proc.client)
            mock_client_method.return_value = client_mock.response

        generator = proc.handle_requests(log=mocker.Mock())
        next(generator)

        req_frame = _RequestFrame(id=42, body=test_case.message.model_dump())
        generator.send(req_frame)

        if test_case.mask_secret_args is not None:
            mock_mask_secret.assert_called_with(*test_case.mask_secret_args)

        if client_mock:
            mock_client_method.assert_called_once_with(*client_mock.args, **client_mock.kwargs)

    @pytest.mark.parametrize("expires", [False, True], ids=["renew", "timeout"])
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    @patch.object(CallbackSubprocess, "_check_subprocess_exit", autospec=True)
    def test_supervises_blocked_variable_lookup(self, check_exit, kill, callback_subprocess, expires):
        process, peer = callback_subprocess
        lookup_started, release = Event(), Event()
        now = time.monotonic()
        process.execution_timeout = 0.25 if expires else 0
        process.heartbeat = _CallbackHeartbeat(timeout=1, last_success=now, last_attempt=now)

        def read_variable(key):
            lookup_started.set()
            assert release.wait(3), "the supervisor blocked on the Variable lookup"
            return VariableResponse(key=key, value="value")

        def heartbeat(*args, **kwargs):
            if lookup_started.is_set():
                release.set()

        def record_exit(proc, **kwargs):
            if release.is_set():
                proc._exit_code = 0
            return proc._exit_code

        process.client.variables.get.side_effect = read_variable
        process.client.callbacks.heartbeat.side_effect = heartbeat
        check_exit.side_effect = record_exit
        process.selector.register(
            process.stdin,
            selectors.EVENT_READ,
            length_prefixed_frame_reader(
                process.handle_requests(structlog.get_logger()), on_close=process._on_socket_closed
            ),
        )
        peer.sendall(_RequestFrame(id=1, body=GetVariable(key="key").model_dump()).as_bytes())
        try:
            process._monitor_subprocess()
            assert lookup_started.is_set()
            if expires:
                assert process.timed_out
                assert not release.is_set()
                kill.assert_called_once()
            else:
                assert release.is_set()
                process.client.callbacks.heartbeat.assert_called()
                assert not process.timed_out
        finally:
            release.set()
            process.selector.close()
            process.stdin.close()
            peer.close()

    def test_a_deadline_callback_can_read_the_dag_run_of_its_context(self, callback_subprocess, mocker):
        proc, _read_end = callback_subprocess
        proc.client.dag_runs.get_detail.return_value = DAG_RUN
        send_msg = mocker.patch.object(CallbackSubprocess, "send_msg", autospec=True)

        generator = proc.handle_requests(log=structlog.get_logger())
        next(generator)
        generator.send(_RequestFrame(id=7, body=GetDagRun(dag_id="ctx_dag", run_id="ctx_run").model_dump()))

        proc.client.dag_runs.get_detail.assert_called_once_with("ctx_dag", "ctx_run")
        assert send_msg.call_args.kwargs["error"] is None

    @pytest.mark.parametrize(
        "body", [{"type": "GetDag", "dag_id": "unrelated"}, {"type": "DeleteVariable", "key": "k"}]
    )
    def test_a_request_a_deadline_callback_cannot_make_gets_an_error(self, callback_subprocess, mocker, body):
        """The child waits for every response, so a dropped request would block it until its timeout."""
        proc, _read_end = callback_subprocess
        send_msg = mocker.patch.object(CallbackSubprocess, "send_msg", autospec=True)

        generator = proc.handle_requests(log=mocker.Mock())
        next(generator)
        generator.send(_RequestFrame(id=7, body=body))

        send_msg.assert_called_once_with(proc, None, request_id=7, error=ANY)
        assert send_msg.call_args.kwargs["error"].detail["message"] == "Unhandled request"


def test_callbacks_can_make_the_requests_a_dag_processor_answers():
    """A routed callback reaches the same context as one a Dag processor runs."""
    from airflow.dag_processing.processor import BaseDagFileProcessorProcess

    expected = {
        *BaseDagFileProcessorProcess._client_request_types,
        GetPrevSuccessfulDagRun,
        GetAssetsByAlias,
        MaskSecret,
    }
    assert set(_CALLBACK_REQUEST_TYPES) == expected
    # A deadline callback also reads the Dag run its context is built from.
    assert set(get_args(get_args(CallbackToSupervisor)[0])) == expected | {GetDagRun}
    assert set(CallbackSubprocess._request_handlers) == expected | {GetDagRun}


class TestConfigureLogging:
    """Tests for _configure_logging remote logging connection setup."""

    def test_configure_logging_uses_remote_logging_conn(self, tmp_path, mocker):
        """Verify that _remote_logging_conn is invoked with the client during logging setup."""
        from airflow.sdk.execution_time.callback_supervisor import _configure_logging

        mock_client = mocker.Mock()
        log_path = str(tmp_path / "callback.log")

        mock_remote_conn = mocker.patch(
            "airflow.sdk.execution_time.supervisor._remote_logging_conn",
        )

        logger, fd = _configure_logging(log_path, mock_client)
        fd.close()

        mock_remote_conn.assert_called_once_with(mock_client)


class TestUploadLogs:
    """Tests for CallbackSubprocess._upload_logs."""

    @pytest.fixture
    def callback_subprocess(self, mocker):
        read_end, write_end = socket.socketpair()
        proc = CallbackSubprocess(
            process_log=mocker.MagicMock(),
            id="12345678-1234-5678-1234-567812345678",
            pid=12345,
            stdin=write_end,
            client=mocker.Mock(),
            process=mocker.Mock(),
        )
        yield proc
        read_end.close()
        write_end.close()

    def test_upload_logs_delegates_to_upload_to_remote(self, callback_subprocess, mocker):
        """_upload_logs calls upload_to_remote with the process logger and no ti."""
        mock_upload = mocker.patch("airflow.sdk.log.upload_to_remote")
        mocker.patch("airflow.sdk.execution_time.supervisor._remote_logging_conn")

        callback_subprocess._upload_logs()

        mock_upload.assert_called_once_with(callback_subprocess.process_log)

    def test_upload_logs_failure_is_swallowed(self, callback_subprocess, mocker):
        """Upload failures must not propagate — callback exit code should still be returned."""
        mocker.patch(
            "airflow.sdk.log.upload_to_remote",
            side_effect=RuntimeError("S3 unreachable"),
        )
        mocker.patch("airflow.sdk.execution_time.supervisor._remote_logging_conn")

        callback_subprocess._upload_logs()

    def test_upload_logs_no_remote_logging_configured(self, callback_subprocess, mocker):
        """When remote logging is not configured, _upload_logs completes without error."""
        mock_load_handler = mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)
        mocker.patch("airflow.sdk.execution_time.supervisor._remote_logging_conn")

        callback_subprocess._upload_logs()

        mock_load_handler.assert_called_once()


class TestCallbackExecutionTimeout:
    """Tests for the callback_execution_timeout config enforcement."""

    @pytest.fixture
    def callback_subprocess(self, mocker, callback_client):
        mocker.patch.object(CallbackSubprocess, "_check_subprocess_exit", autospec=True, return_value=None)
        read_end, write_end = socket.socketpair()
        proc = CallbackSubprocess(
            process_log=mocker.MagicMock(spec=FilteringBoundLogger),
            id="12345678-1234-5678-1234-567812345678",
            pid=12345,
            stdin=write_end,
            client=callback_client,
            process=mocker.Mock(spec=ProcessTracker),
        )
        yield proc
        read_end.close()
        write_end.close()

    @pytest.mark.parametrize("lost", [False, True])
    @patch("airflow.sdk.execution_time.callback_supervisor.MIN_HEARTBEAT_INTERVAL", 5)
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_renews_through_transient_errors_until_the_worker_is_lost(
        self, kill, service, monotonic, callback_subprocess, lost
    ):
        proc = callback_subprocess
        proc.execution_timeout = 0
        proc.heartbeat = _CallbackHeartbeat(timeout=9, last_attempt=0, last_success=0)
        monotonic.return_value = 0
        proc.client.callbacks.heartbeat.side_effect = [OSError("unreachable"), None]

        def advance(proc, *, max_wait_time):
            monotonic.return_value += max_wait_time
            if proc.client.callbacks.heartbeat.call_count == 2:
                if lost:
                    monotonic.return_value += 9
                else:
                    proc._exit_code = 0

        service.side_effect = advance
        if lost:
            with pytest.raises(TimeoutError, match="Lost the callback worker heartbeat"):
                proc._monitor_subprocess()
            kill.assert_called_once_with(proc, signal.SIGTERM, escalation_delay=5.0, force=True)
        else:
            proc._monitor_subprocess()
            kill.assert_not_called()
        assert proc.client.callbacks.heartbeat.call_count == 2
        # Each renewal gets only what is left of the lease.
        assert [call.kwargs["timeout"] for call in proc.client.callbacks.heartbeat.call_args_list] == [6, 3]

    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True, return_value=3)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_settled_callback_rejects_renewal_and_stops_the_worker(self, kill, _clock, callback_subprocess):
        proc = callback_subprocess
        proc.execution_timeout = 0
        proc.heartbeat = _CallbackHeartbeat(timeout=9, last_attempt=0, last_success=0)
        error = ServerResponseError(
            "Callback is terminal",
            response=httpx2.Response(409),
            request=httpx2.Request("PUT", "http://test/heartbeat"),
        )
        proc.client.callbacks.heartbeat.side_effect = error
        with pytest.raises(ServerResponseError) as exc:
            proc._monitor_subprocess()
        assert exc.value is error
        kill.assert_called_once_with(proc, signal.SIGTERM, escalation_delay=5.0, force=True)

    @pytest.mark.parametrize(
        ("status_code", "body", "gone"),
        [
            pytest.param(409, {"detail": {"reason": "invalid_state"}}, True, id="settled"),
            pytest.param(404, {"detail": {"reason": "not_found"}}, True, id="callback-not-found"),
            # An API server older than the heartbeat route, reached during a rolling upgrade.
            pytest.param(404, {"detail": "Not Found"}, False, id="route-not-found"),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True, return_value=3)
    def test_only_a_gone_callback_stops_renewal(self, _clock, callback_client, status_code, body, gone):
        heartbeat = _CallbackHeartbeat(timeout=9, last_attempt=0, last_success=0)
        response = httpx2.Response(
            status_code, json=body, request=httpx2.Request("PUT", "http://test/heartbeat")
        )
        error = ServerResponseError.from_response(response)
        callback_client.callbacks.heartbeat.side_effect = error

        with pytest.raises(ServerResponseError) if gone else nullcontext():
            heartbeat.renew_if_due(callback_client, uuid.UUID(int=1))

        if not gone:
            # Kept for the next attempt, until the lease runs out.
            assert heartbeat.last_success == 0
            assert heartbeat.last_attempt == 3

    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_heartbeat_cannot_extend_the_execution_deadline(
        self, kill, service, monotonic, callback_subprocess
    ):
        proc = callback_subprocess
        proc.execution_timeout = 4
        proc.execution_deadline = 4
        proc.heartbeat = _CallbackHeartbeat(timeout=9, last_attempt=0, last_success=0)
        monotonic.return_value = 3

        def consume_timeout(callback_id, *, timeout):
            monotonic.return_value += timeout

        proc.client.callbacks.heartbeat.side_effect = consume_timeout
        proc._monitor_subprocess()

        proc.client.callbacks.heartbeat.assert_called_once_with(proc.id, timeout=1)
        service.assert_not_called()
        kill.assert_called_once_with(proc, signal.SIGTERM, escalation_delay=5.0, force=True)
        assert proc.timed_out

    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    def test_heartbeat_continues_while_draining_a_successful_child(self, service, callback_subprocess):
        proc = callback_subprocess
        now = time.monotonic()
        proc.execution_timeout = 0
        proc._exit_code = 0
        proc._open_sockets[proc.stdin] = "stdout"
        proc._process_exit_monotonic = now
        proc.heartbeat = _CallbackHeartbeat(timeout=3, last_success=now, last_attempt=now - 1)
        service.side_effect = lambda process, **kwargs: process._open_sockets.clear()

        proc._monitor_subprocess()
        proc.client.callbacks.heartbeat.assert_called_once()
        assert proc._exit_code == 0

    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    def test_waits_no_longer_than_the_next_renewal(self, service, callback_subprocess):
        proc = callback_subprocess
        proc.execution_timeout = 0
        proc.heartbeat = create_autospec(_CallbackHeartbeat, instance=True)
        proc.heartbeat.renew_if_due.return_value = 0.25
        service.side_effect = lambda process, **kwargs: setattr(process, "_exit_code", 0)

        proc._monitor_subprocess()

        proc.heartbeat.renew_if_due.assert_called_once_with(proc.client, proc.id, execution_deadline=None)
        service.assert_called_once_with(proc, max_wait_time=0.25)

    @patch("airflow.sdk.execution_time.callback_supervisor.os.killpg", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_kills_remaining_descendants_after_the_child_exits(self, kill, killpg, callback_subprocess):
        proc = callback_subprocess
        proc._new_process_group = True
        kill.side_effect = lambda child, *args, **kwargs: setattr(child, "_exit_code", -signal.SIGTERM)

        proc._terminate_callback()

        kill.assert_called_once_with(proc, signal.SIGTERM, escalation_delay=5.0, force=True)
        killpg.assert_called_once_with(proc.pid, signal.SIGKILL)

    @patch("airflow.sdk.execution_time.callback_supervisor.os.killpg", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor.os.getpgid", autospec=True)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    def test_heartbeat_loss_after_the_child_was_reaped_kills_its_descendants(
        self, service, getpgid, killpg, callback_subprocess
    ):
        # A descendant still holds the child's sockets after the child was reaped.
        proc = callback_subprocess
        proc._new_process_group = True
        proc._exit_code = 0
        proc._open_sockets[proc.stdin] = "stdout"
        proc.heartbeat = create_autospec(_CallbackHeartbeat, instance=True)
        proc.heartbeat.renew_if_due.side_effect = TimeoutError("Lost the callback worker heartbeat")
        getpgid.side_effect = ProcessLookupError

        with pytest.raises(TimeoutError, match="Lost the callback worker heartbeat"):
            proc._monitor_subprocess()

        killpg.assert_called_once_with(proc.pid, signal.SIGKILL)
        service.assert_not_called()

    def test_timeout_zero_does_not_kill(self, callback_subprocess, mocker):
        """When timeout=0, no kill is issued regardless of how long the subprocess runs."""
        proc = callback_subprocess

        call_count = 0

        def fake_service_subprocess(self_arg, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count >= 3:
                proc._exit_code = 0
            return proc._exit_code

        mocker.patch.object(
            CallbackSubprocess, "_service_subprocess", autospec=True, side_effect=fake_service_subprocess
        )
        mocker.patch.object(
            CallbackSubprocess, "_get_callback_execution_timeout", autospec=True, return_value=0
        )
        mock_kill = mocker.patch.object(CallbackSubprocess, "kill", autospec=True)

        proc._monitor_subprocess()

        mock_kill.assert_not_called()
        assert proc._exit_code == 0

    @pytest.mark.parametrize(
        ("execution_timeout", "expected"),
        [
            pytest.param(7.0, 7.0, id="stamped"),
            pytest.param(0, 0, id="stamped-no-timeout"),
            pytest.param(None, 3, id="config"),
        ],
    )
    def test_timeout_stamped_by_the_scheduler_overrides_the_config(
        self, callback_subprocess, execution_timeout, expected
    ):
        callback_subprocess.execution_timeout = execution_timeout

        with conf_vars({("callbacks", "callback_execution_timeout"): "3"}):
            assert callback_subprocess._get_callback_execution_timeout() == expected

    def test_timeout_kills_long_running_subprocess(self, callback_subprocess, mocker):
        """When timeout>0 and the subprocess exceeds the timeout, it is killed."""
        proc = callback_subprocess

        time_values = iter([100.0, 100.0, 106.0])
        mocker.patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", side_effect=time_values)

        mocker.patch.object(CallbackSubprocess, "_service_subprocess", autospec=True, return_value=None)
        mocker.patch.object(
            CallbackSubprocess, "_get_callback_execution_timeout", autospec=True, return_value=5
        )
        mock_kill = mocker.patch.object(CallbackSubprocess, "kill", autospec=True)

        proc._monitor_subprocess()

        mock_kill.assert_called_once_with(proc, signal.SIGTERM, escalation_delay=5.0, force=True)
        assert proc.timed_out is True

    @pytest.mark.parametrize("elapsed", [30, 31])
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_startup_does_not_reset_an_expired_deadline(
        self, kill, service, monotonic, callback_subprocess, elapsed
    ):
        process = callback_subprocess
        process.execution_timeout = 30
        process.execution_deadline = 130
        monotonic.return_value = 100 + elapsed

        process._monitor_subprocess()

        service.assert_not_called()
        kill.assert_called_once_with(process, signal.SIGTERM, escalation_delay=5.0, force=True)
        assert process.timed_out

    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_monitor_waits_only_for_the_remaining_budget(self, kill, service, monotonic, callback_subprocess):
        process = callback_subprocess
        process.execution_timeout = 30
        process.execution_deadline = 130
        monotonic.return_value = 129

        def consume_budget(*args, **kwargs):
            monotonic.return_value = 130

        service.side_effect = consume_budget

        process._monitor_subprocess()

        service.assert_called_once_with(process, max_wait_time=1)
        kill.assert_called_once_with(process, signal.SIGTERM, escalation_delay=5.0, force=True)
        assert process.timed_out

    @pytest.mark.parametrize("exit_code", [0, 1])
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True, return_value=130)
    @patch.object(CallbackSubprocess, "_service_subprocess", autospec=True)
    @patch.object(CallbackSubprocess, "kill", autospec=True)
    def test_an_exited_child_keeps_its_outcome_after_the_deadline(
        self, kill, service, monotonic, callback_subprocess, exit_code
    ):
        process = callback_subprocess
        process.execution_timeout = 30
        process.execution_deadline = 130

        def record_exit(proc, *args, **kwargs):
            proc._exit_code = exit_code
            return exit_code

        CallbackSubprocess._check_subprocess_exit.side_effect = record_exit

        process._monitor_subprocess()

        assert process._exit_code == exit_code
        assert not process.timed_out
        kill.assert_not_called()
        service.assert_not_called()


class TestCallbackSubprocessStart:
    """Verify that CallbackSubprocess.start() properly initializes and executes the callback target."""

    @pytest.fixture
    def mock_client(self):
        """Mock HTTP client."""
        return Mock()

    @pytest.fixture
    def base_start_kwargs(self, mock_client):
        """Base kwargs."""
        return {
            "id": str(uuid.uuid4()),
            "callback_path": "my_module.my_callback_function",
            "callback_kwargs": {"param1": "value1", "param2": 1},
            "dag_rel_path": Path("dags/my_test_dag.py"),
            "bundle_info": None,
            "client": mock_client,
        }

    @pytest.fixture(autouse=True)
    def base_mocks_setup(self, mock_supervisor_comms, monkeypatch):
        """Base mocks for all tests in this class."""
        monkeypatch.setattr("airflow.sdk.execution_time.callback_supervisor._should_use_exec", lambda: False)
        with (
            patch("airflow.sdk.execution_time.comms.CommsDecoder") as mock_comms,
            patch("airflow.sdk.execution_time.callback_supervisor.WatchedSubprocess.start") as mock_super,
            patch("airflow.sdk.execution_time.callback_supervisor.execute_callback") as mock_execute,
        ):
            mock_execute.return_value = (True, None)

            def send_startup(data):
                frame = msgspec.msgpack.decode(data[4:], type=_ResponseFrame)
                msg = TypeAdapter(CallbackStartupDetails).validate_python(frame.body)
                mock_comms.__getitem__.return_value.return_value._get_response.return_value = msg

            mock_super.return_value.stdin.sendall.side_effect = send_startup

            self.mock_comms_decoder = mock_comms
            self.mock_super_start = mock_super
            self.mock_execute_callback = mock_execute
            yield

    @pytest.fixture
    def mock_bundle_setup(self):
        """Setup bundle-related mocks."""
        with patch("airflow.dag_processing.bundles.manager.DagBundlesManager") as mock_manager_class:
            mock_bundle = Mock()
            bundle_path = Path("/path/to/bundle")
            mock_bundle.path = bundle_path
            mock_bundle.name = "test-bundle"

            mock_bundle_manager = Mock()
            mock_manager_class.return_value = mock_bundle_manager
            mock_bundle_manager.get_bundle.return_value = mock_bundle

            yield {
                "manager_class": mock_manager_class,
                "manager": mock_bundle_manager,
                "bundle": mock_bundle,
                "bundle_path": bundle_path,
            }

    @pytest.mark.parametrize("callback_kwargs_encoding", [None, "serde"])
    def test_execute_callback_receives_correct_parameters(self, base_start_kwargs, callback_kwargs_encoding):
        """Test that execute_callback receives the correct parameters."""
        CallbackSubprocess.start(**base_start_kwargs, callback_kwargs_encoding=callback_kwargs_encoding)
        self.mock_super_start.call_args.kwargs["target"]()

        self.mock_super_start.assert_called_with(
            id=uuid.UUID(base_start_kwargs["id"]),
            client=base_start_kwargs["client"],
            target=ANY,
            new_process_group=True,
            logger=None,
        )

        self.mock_execute_callback.assert_called_with(
            bundle_path=None,
            callback_kwargs=base_start_kwargs["callback_kwargs"],
            callback_path=base_start_kwargs["callback_path"],
            dag_rel_path=base_start_kwargs["dag_rel_path"],
            log=ANY,
            callback_kwargs_encoding=callback_kwargs_encoding,
            render_kwargs=False,
        )

    @patch("airflow.sdk.execution_time.callback_supervisor._parse_callback_dag", autospec=True)
    def test_builds_context_from_the_dag_run_and_the_parsed_dag(self, mock_parse, base_start_kwargs):
        dag = mock_parse.return_value = DAG("ctx_dag", params={"x": 1})
        comms = self.mock_comms_decoder.__getitem__.return_value.return_value
        comms.send.return_value = DAG_RUN

        CallbackSubprocess.start(
            **{**base_start_kwargs, "callback_kwargs": {"message": "{{ ds }}"}},
            dag_id="ctx_dag",
            run_id="ctx_run",
            deadline_id="abc",
            deadline_time="2024-06-15T13:00:00+00:00",
        )
        self.mock_super_start.call_args.kwargs["target"]()

        comms.send.assert_called_once_with(GetDagRun(dag_id="ctx_dag", run_id="ctx_run"))
        mock_parse.assert_called_once_with("ctx_dag", base_start_kwargs["dag_rel_path"], None, None, ANY)
        call = self.mock_execute_callback.call_args.kwargs
        # Rendered in execute_callback, after the kwargs are decoded.
        assert call["render_kwargs"] is True
        assert call["callback_kwargs"]["message"] == "{{ ds }}"
        context = call["callback_kwargs"]["context"]
        assert context["dag"] is dag
        assert context["params"] == {"x": 1}
        assert context["ds"] == "2024-06-15"
        assert context["callback"] == CallbackMeta(source=CallbackSource.DEADLINE)
        assert context["deadline"] == {"id": "abc", "deadline_time": timezone.datetime(2024, 6, 15, 13)}
        assert callable(context["xcom_pull"])

    @pytest.mark.parametrize(
        "send",
        [
            pytest.param(Mock(spec=CommsDecoder.send, side_effect=RuntimeError("API down")), id="error"),
            pytest.param(Mock(spec=CommsDecoder.send, return_value=object()), id="bad"),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor._parse_callback_dag", autospec=True)
    def test_exits_when_the_context_cannot_be_built(self, mock_parse, base_start_kwargs, send, captured_logs):
        mock_parse.return_value = DAG("ctx_dag", params={"x": Param(1, type="integer")})
        self.mock_comms_decoder.__getitem__.return_value.return_value.send = send
        CallbackSubprocess.start(**base_start_kwargs, dag_id="ctx_dag", run_id="ctx_run")

        with pytest.raises(SystemExit) as exc_info:
            self.mock_super_start.call_args.kwargs["target"]()

        assert exc_info.value.code == 1
        self.mock_execute_callback.assert_not_called()
        assert captured_logs[-1]["event"] == "Could not build the callback context"

    @patch("airflow.sdk.execution_time.callback_supervisor._parse_callback_dag", autospec=True)
    def test_runs_with_unvalidated_params_when_they_do_not_validate(
        self, mock_parse, base_start_kwargs, captured_logs
    ):
        mock_parse.return_value = DAG("ctx_dag", params={"x": Param(1, type="integer")})
        comms = self.mock_comms_decoder.__getitem__.return_value.return_value
        comms.send.return_value = DAG_RUN.model_copy(update={"conf": {"x": "a"}})
        self.mock_execute_callback.side_effect = execute_callback
        CallbackSubprocess.start(
            **{
                **base_start_kwargs,
                "callback_path": f"{__name__}.callback_recording_kwargs",
                "callback_kwargs": {"n": "{{ params.x }}"},
            },
            dag_id="ctx_dag",
            run_id="ctx_run",
        )

        self.mock_super_start.call_args.kwargs["target"]()

        assert received_kwargs["n"] == "a"
        assert received_kwargs["context"]["params"] == {"x": "a"}
        (warning,) = [
            log for log in captured_logs if log["event"].startswith("The Dag's params don't validate")
        ]
        assert warning["level"] == "warning"
        assert warning["error"].startswith("Invalid input for param x: 'a' is not of type 'integer'")

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "reachable"),
        [(True, "team-a", True), (True, None, False), (False, None, True)],
    )
    def test_context_macros_are_scoped_to_the_runs_team(
        self, base_start_kwargs, multi_team, team_name, reachable
    ):
        comms = self.mock_comms_decoder.__getitem__.return_value.return_value
        comms.send.return_value = DAG_RUN.model_copy(update={"team_name": team_name})

        with (
            # The worker's own setting is the opposite one, and must not be read.
            conf_vars({("core", "multi_team"): str(not multi_team)}),
            mock_plugin_manager(plugins=[TeamAPlugin]),
        ):
            CallbackSubprocess.start(
                **base_start_kwargs, dag_id="ctx_dag", run_id="ctx_run", multi_team=multi_team
            )
            self.mock_super_start.call_args.kwargs["target"]()
            context = self.mock_execute_callback.call_args.kwargs["callback_kwargs"]["context"]

            assert hasattr(context["macros"], "team_a_macros") is reachable

    def test_execute_callback_with_bundle_info_should_pass_correct_parameters(
        self, base_start_kwargs, mock_bundle_setup
    ):
        """Test that execute_callback receives the correct parameters when bundle_info is provided."""
        bundle_info = BundleInfo(name="test-bundle", version="1.0")
        adjusted_kwargs = {**base_start_kwargs, "bundle_info": bundle_info}

        CallbackSubprocess.start(**adjusted_kwargs)
        self.mock_super_start.call_args.kwargs["target"]()

        self.mock_super_start.assert_called_with(
            id=uuid.UUID(adjusted_kwargs["id"]),
            client=adjusted_kwargs["client"],
            target=ANY,
            new_process_group=True,
            logger=None,
        )

        mock_bundle_setup["manager"].get_bundle.assert_called_once_with(
            name=bundle_info.name,
            version=bundle_info.version,
            version_data=bundle_info.version_data,
        )
        mock_bundle_setup["bundle"].initialize.assert_called_once()

        self.mock_execute_callback.assert_called_with(
            bundle_path=str(mock_bundle_setup["bundle_path"]),
            callback_kwargs=adjusted_kwargs["callback_kwargs"],
            callback_path=adjusted_kwargs["callback_path"],
            dag_rel_path=adjusted_kwargs["dag_rel_path"],
            log=ANY,
            callback_kwargs_encoding=None,
            render_kwargs=False,
        )

    def test_callback_supervisor_with_bundle_info_should_adjust_sys_path(
        self, base_start_kwargs, mock_bundle_setup
    ):
        """Test that bundle_path is added to sys.path when bundle path is provided."""
        with patch("sys.path", new_callable=list) as mock_sys_path:
            bundle_info = BundleInfo(name="test-bundle", version="1.0")
            adjusted_kwargs = {**base_start_kwargs, "bundle_info": bundle_info}

            CallbackSubprocess.start(**adjusted_kwargs)
            self.mock_super_start.call_args.kwargs["target"]()

            assert str(mock_bundle_setup["bundle_path"]) in mock_sys_path

    @pytest.mark.parametrize(
        ("errors", "expected_exit"),
        [pytest.param([], None, id="succeeded"), pytest.param(["boom"], 1, id="failed")],
    )
    @pytest.mark.parametrize("platform_uses_exec", [True, False])
    @patch("airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True)
    def test_dag_attribute_callback_runs_from_the_parsed_dag(
        self, should_use_exec, base_start_kwargs, errors, expected_exit, platform_uses_exec
    ):
        should_use_exec.return_value = platform_uses_exec
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        bundle_info = BundleInfo(name="test-bundle", version="1.0", version_data={"manifest": ["dag.py"]})
        CallbackSubprocess.start(**{**base_start_kwargs, "bundle_info": bundle_info, "context": context})

        with patch(
            "airflow.sdk.execution_time.dag_attribute_callbacks.run_dag_attribute_callbacks",
            autospec=True,
            return_value=errors,
        ) as mock_run:
            if expected_exit is None:
                self.mock_super_start.call_args.kwargs["target"]()
            else:
                with pytest.raises(SystemExit) as exc_info:
                    self.mock_super_start.call_args.kwargs["target"]()
                assert exc_info.value.code == expected_exit

        mock_run.assert_called_once_with(
            context, dag_rel_path=base_start_kwargs["dag_rel_path"], bundle_info=bundle_info, log=ANY
        )
        self.mock_execute_callback.assert_not_called()

    @pytest.mark.parametrize("platform_uses_exec", [True, False])
    @patch("airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True)
    def test_dag_attribute_callback_without_a_bundle_fails(
        self, should_use_exec, base_start_kwargs, platform_uses_exec
    ):
        should_use_exec.return_value = platform_uses_exec
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        CallbackSubprocess.start(**{**base_start_kwargs, "context": context})

        with pytest.raises(SystemExit) as exc_info:
            self.mock_super_start.call_args.kwargs["target"]()

        assert exc_info.value.code == 1
        self.mock_execute_callback.assert_not_called()

    def test_callback_supervisor_should_exit_on_error(self, base_start_kwargs):
        """Test that callback supervisor exits if execute_callback returns an error."""
        self.mock_execute_callback.return_value = (False, "Some error occurred")

        CallbackSubprocess.start(**base_start_kwargs)

        with pytest.raises(SystemExit) as exc_info:
            self.mock_super_start.call_args.kwargs["target"]()

        assert exc_info.value.code == 1

    def _run_target_with_context(self, base_start_kwargs, context):
        CallbackSubprocess.start(**{**base_start_kwargs, "callback_kwargs": {"context": context}})
        self.mock_super_start.call_args.kwargs["target"]()
        return self.mock_execute_callback.call_args.kwargs["callback_kwargs"]["context"]

    @pytest.mark.parametrize(
        ("xcom_value", "expected"),
        [
            pytest.param("payload", "payload", id="value"),
            pytest.param(None, "fallback", id="missing"),
        ],
    )
    def test_context_xcom_pull_uses_dag_run_ids(self, base_start_kwargs, xcom_value, expected):
        comms = self.mock_comms_decoder.__getitem__.return_value.return_value
        comms.send.return_value = XComResult(key="out", value=xcom_value)

        context = self._run_target_with_context(
            base_start_kwargs, {"dag_run": {"dag_id": "dag_a", "dag_run_id": "run_1"}}
        )

        assert context["xcom_pull"]("upstream", key="out", map_index=2, default="fallback") == expected
        comms.send.assert_called_once_with(
            GetXCom(key="out", dag_id="dag_a", run_id="run_1", task_id="upstream", map_index=2)
        )

    def test_context_without_dag_run_has_no_xcom_pull(self, base_start_kwargs, caplog):
        context = self._run_target_with_context(base_start_kwargs, {"deadline": {"id": "x"}})

        assert "xcom_pull" not in context
        assert "Callback context has no Dag run, so xcom_pull is not available" in caplog

    def test_context_stored_before_the_upgrade_keeps_its_deadline(self, base_start_kwargs):
        deadline = {"id": "abc", "deadline_time": timezone.datetime(2024, 6, 15, 13)}

        context = self._run_target_with_context(base_start_kwargs, {"deadline": deadline})

        assert isinstance(context["deadline"], DeadlineContext)
        assert context["deadline"] == deadline
        assert context["deadline"].deadline_time == context["deadline"]["deadline_time"]

    @pytest.mark.parametrize("routed", [True, False])
    def test_worker_with_an_unfinished_callback_request_uses_exec(self, base_start_kwargs, routed):
        release = Event()
        unfinished = _CallbackIOThread(target=release.wait, args=(3,))
        unfinished.start()
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="run") if routed else None
        try:
            CallbackSubprocess.start(**base_start_kwargs, context=context)
            assert self.mock_super_start.call_args.kwargs["use_exec"]
            if not routed:
                _run_callback_entrypoint()
                assert (
                    self.mock_execute_callback.call_args.kwargs["callback_path"]
                    == base_start_kwargs["callback_path"]
                )
                assert (
                    self.mock_execute_callback.call_args.kwargs["callback_kwargs"]
                    == base_start_kwargs["callback_kwargs"]
                )
        finally:
            release.set()
            unfinished.join()

    @pytest.mark.parametrize("option_value", ["True", "False"])
    @patch(
        "airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True, return_value=True
    )
    def test_start_keeps_bare_fork_regardless_of_exec_option(
        self, _should_use_exec, base_start_kwargs, option_value
    ):
        """
        ``[core] execute_tasks_new_python_interpreter`` is a task-process opt-in and must not reach the
        callback child when no other callback I/O is in flight in the worker.
        """
        with conf_vars({("core", "execute_tasks_new_python_interpreter"): option_value}):
            CallbackSubprocess.start(**base_start_kwargs)

        assert self.mock_super_start.call_args.kwargs.get("use_exec", False) is False
        self.mock_super_start.return_value.stdin.sendall.assert_not_called()

    @pytest.mark.parametrize("use_exec", [True, False])
    def test_dag_callback_secrets_use_the_team_before_loading_the_bundle(
        self, base_start_kwargs, monkeypatch, mocker, use_exec
    ):
        from airflow.sdk.execution_time import context as runtime_context
        from airflow.secrets.environment_variables import EnvironmentVariablesBackend

        monkeypatch.setenv("_AIRFLOW__CURRENT_TEAM_NAME", "previous")
        monkeypatch.setattr(runtime_context, "_current_team_name", "previous")
        monkeypatch.setenv("AIRFLOW_VAR_CALLBACK_SECRET", "global")
        monkeypatch.setenv("AIRFLOW_VAR__TEAM_A___CALLBACK_SECRET", "local")
        monkeypatch.setenv("AIRFLOW_CONN_CALLBACK_CONN", "http://global.example")
        monkeypatch.setenv("AIRFLOW_CONN__TEAM_A___CALLBACK_CONN", "http://local.example")
        mocker.patch(
            "airflow.sdk.execution_time.supervisor.ensure_secrets_backend_loaded",
            autospec=True,
            return_value=[EnvironmentVariablesBackend()],
        )
        mocker.patch(
            "airflow.sdk.execution_time.callback_supervisor._should_use_exec",
            autospec=True,
            return_value=use_exec,
        )

        def check_secrets(*args, **kwargs):
            assert runtime_context._get_variable("callback_secret", deserialize_json=False) == "local"
            assert runtime_context._get_connection("callback_conn").host == "local.example"
            return []

        load = mocker.patch(
            "airflow.sdk.execution_time.dag_attribute_callbacks.run_dag_attribute_callbacks",
            autospec=True,
            side_effect=check_secrets,
        )
        CallbackSubprocess.start(
            **{
                **base_start_kwargs,
                "bundle_info": BundleInfo(name="testing"),
                "context": DagCallbackContext(type="DagCallback", dag_id="d", run_id="r"),
                "team_name": "team_a",
            }
        )
        self.mock_super_start.call_args.kwargs["target"]()
        load.assert_called_once()

    def test_start_imports_task_runner_before_forking(self, base_start_kwargs):
        """The callback child is forked from this process, so it inherits a task runner imported here."""
        calls = []
        self.mock_super_start.side_effect = lambda **kwargs: calls.append("fork")

        with patch(
            "airflow.sdk.execution_time.callback_supervisor._import_task_runner_before_fork",
            autospec=True,
            side_effect=lambda: calls.append("import task runner"),
        ):
            CallbackSubprocess.start(**base_start_kwargs)

        assert calls == ["import task runner", "fork"]

    @pytest.mark.parametrize("platform_uses_exec", [True, False])
    @pytest.mark.parametrize("option_value", ["True", "False"])
    @patch("airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._import_task_runner_before_fork", autospec=True)
    def test_routed_start_uses_the_platform_exec_guard(
        self, import_task_runner, should_use_exec, base_start_kwargs, option_value, platform_uses_exec
    ):
        should_use_exec.return_value = platform_uses_exec
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        with conf_vars({("core", "execute_tasks_new_python_interpreter"): option_value}):
            CallbackSubprocess.start(**base_start_kwargs, context=context)

        assert self.mock_super_start.call_args.kwargs["new_process_group"] is True
        assert self.mock_super_start.call_args.kwargs.get("use_exec", False) is platform_uses_exec
        assert import_task_runner.call_count == (0 if platform_uses_exec else 1)
        if platform_uses_exec:
            assert self.mock_super_start.call_args.kwargs["target"] is _run_callback_entrypoint
            comms = self.mock_comms_decoder.__getitem__.return_value.return_value
            assert comms._get_response.return_value == CallbackStartupDetails(
                dag_rel_path=base_start_kwargs["dag_rel_path"], context=context
            )
        else:
            self.mock_super_start.return_value.stdin.sendall.assert_not_called()

    @patch(
        "airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True, return_value=True
    )
    def test_invalid_startup_payload_does_not_spawn_a_child(self, _should_use_exec, base_start_kwargs):
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        bundle_info = BundleInfo(name="test-bundle", version_data={"unsupported": object()})

        with pytest.raises(NotImplementedError, match="are not supported"):
            CallbackSubprocess.start(**{**base_start_kwargs, "bundle_info": bundle_info}, context=context)

        self.mock_super_start.assert_not_called()

    @patch(
        "airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True, return_value=True
    )
    def test_failed_startup_send_terminates_the_child(self, _should_use_exec, base_start_kwargs):
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        process = self.mock_super_start.return_value
        process.stdin.sendall.side_effect = BrokenPipeError("child exited")

        with pytest.raises(BrokenPipeError, match="child exited"):
            CallbackSubprocess.start(**base_start_kwargs, context=context)

        process.kill.assert_called_once_with(signal.SIGKILL)
        process._cleanup_open_sockets.assert_called_once_with()
        process.selector.close.assert_called_once_with()

    @pytest.mark.parametrize("platform_uses_exec", [True, False], ids=["serialize", "import"])
    @patch("airflow.sdk.execution_time.callback_supervisor.stats", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True)
    @patch.object(_ResponseFrame, "as_bytes", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._import_task_runner_before_fork", autospec=True)
    def test_preparing_to_spawn_cannot_extend_the_deadline(
        self,
        import_task_runner,
        serialize,
        should_use_exec,
        monotonic,
        stats,
        base_start_kwargs,
        platform_uses_exec,
    ):
        should_use_exec.return_value = platform_uses_exec
        monotonic.return_value = 100

        def consume_budget(*args, **kwargs):
            monotonic.return_value = 130
            return b""

        (serialize if platform_uses_exec else import_task_runner).side_effect = consume_budget
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")

        with pytest.raises(TimeoutError, match="Callback timed out after 30 seconds during startup"):
            CallbackSubprocess.start(
                **base_start_kwargs, context=context, execution_timeout=30, execution_deadline=130
            )

        self.mock_super_start.assert_not_called()
        stats.incr.assert_called_once_with("callback.timeouts")

    def test_routed_entrypoint_requires_the_startup_message(self):
        comms = self.mock_comms_decoder.__getitem__.return_value.return_value
        comms._get_response.return_value = None

        with pytest.raises(RuntimeError, match="Required first message to be CallbackStartupDetails"):
            _run_callback_entrypoint()

        self.mock_execute_callback.assert_not_called()


@pytest.mark.parametrize("task_failure", [False, True], ids=["dag", "task-with-asset-alias"])
@pytest.mark.usefixtures("disable_capturing")
@patch("airflow.sdk.execution_time.callback_supervisor._should_use_exec", autospec=True, return_value=True)
@patch.object(CallbackSubprocess, "_upload_logs", autospec=True)
def test_routed_callback_runs_in_a_fresh_interpreter(
    _upload_logs, _should_use_exec, tmp_path, monkeypatch, task_failure
):
    # The spawned worker needs normal plugin initialization to build task template context.
    monkeypatch.delenv("_AIRFLOW__AS_LIBRARY", raising=False)
    output_path = tmp_path / "callback-ran"
    (tmp_path / "dag.py").write_text(
        textwrap.dedent(
            f"""
            from pathlib import Path
            from airflow.sdk import DAG, Asset, AssetAlias, BaseOperator, Variable

            def callback(context):
                value = Variable.get("callback_exec_test_value")
                Path({str(output_path)!r}).write_text(context["run_id"] + ":" + value)

            def task_callback(context):
                asset = Asset(name="resolved-inlet", uri="s3://bucket/resolved")
                assert context["asset_state_store"][asset] is not None
                callback(context)

            with DAG(dag_id="test_dag", on_success_callback=callback):
                BaseOperator(task_id="task", inlets=[AssetAlias("callback-inlet")], on_failure_callback=task_callback)
            """
        )
    )
    monkeypatch.setenv(
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST",
        json.dumps(
            [
                {
                    "name": "test-bundle",
                    "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                    "kwargs": {"path": str(tmp_path)},
                }
            ]
        ),
    )
    client = Mock(spec=Client)
    client.variables = create_autospec(VariableOperations, instance=True)
    client.variables.get.return_value = VariableResponse(
        key="callback_exec_test_value", value="from-supervisor"
    )
    client.assets = create_autospec(AssetOperations, instance=True)
    client.assets.get_by_alias.return_value = AssetsByAliasResult(
        assets=[AssetResult(name="resolved-inlet", uri="s3://bucket/resolved", group="asset")]
    )
    process = CallbackSubprocess.start(
        id=str(uuid.uuid4()),
        callback_path="",
        callback_kwargs={},
        dag_rel_path=Path("dag.py"),
        bundle_info=BundleInfo(name="test-bundle"),
        context=TaskCallbackContext(
            type="TaskCallback",
            ti=TaskInstance(
                id=uuid.uuid4(),
                task_id="task",
                dag_id="test_dag",
                run_id="test_run",
                try_number=1,
                dag_version_id=uuid.uuid4(),
            ),
            task_callback_type=TaskInstanceState.FAILED,
        )
        if task_failure
        else DagCallbackContext(
            type="DagCallback", dag_id="test_dag", run_id="test_run", is_failure_callback=False
        ),
        client=client,
        execution_timeout=15,
    )

    assert process.wait() == 0
    assert output_path.read_text() == "test_run:from-supervisor"
    client.variables.get.assert_called_once_with("callback_exec_test_value")
    if task_failure:
        client.assets.get_by_alias.assert_called_once_with(alias_name="callback-inlet")


@pytest.fixture
def callback_client():
    client = Mock(spec=Client)
    client.callbacks = Mock(spec=CallbackOperations)
    client.callbacks.run.return_value = None
    return client


class TestSuperviseCallbackExchangesTokenFirst:
    """No callback code may run until the single-use token has been exchanged."""

    CALLBACK_ID = "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be47"

    def _supervise(self, client):
        return supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="does.not.matter",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            client=client,
        )

    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_exchange_happens_before_the_subprocess_starts(self, mock_start, _nondumpable):
        calls: list[str] = []
        client = _make_client()
        client.callbacks.run.side_effect = lambda callback_id: calls.append("exchange")

        def record_start(**kwargs):
            calls.append("start")
            return _make_process()

        mock_start.side_effect = record_start

        assert self._supervise(client) == 0
        client.callbacks.run.assert_called_once_with(uuid.UUID(self.CALLBACK_ID))
        assert calls == ["exchange", "start"]

    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_rejected_exchange_prevents_the_subprocess_from_starting(self, mock_start, _nondumpable):
        client = _make_client()
        client.callbacks.run.side_effect = RuntimeError("409 Conflict: token already exchanged")

        with pytest.raises(RuntimeError, match="already exchanged"):
            self._supervise(client)

        mock_start.assert_not_called()
        # The row is still QUEUED, which the state endpoint rejects; the scheduler's
        # executor-event fallback is what fails it.
        client.callbacks.finish.assert_not_called()

    @patch("tenacity.nap.time.sleep")
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable")
    @patch.object(CallbackSubprocess, "start")
    def test_slow_exchange_still_runs_the_callback(self, mock_start, _nondumpable, _sleep):
        """The server uses up the token, then takes longer than the usual timeout to answer."""
        mock_start.return_value = _make_process()
        exchanges = 0

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith("/state"):
                return httpx2.Response(204)
            nonlocal exchanges
            exchanges += 1
            if exchanges > 1:
                return httpx2.Response(409, json={"detail": {"reason": "invalid_state"}})
            if request.extensions["timeout"]["read"] <= API_TIMEOUT:
                raise httpx2.ReadTimeout("timed out", request=request)
            return httpx2.Response(204, headers={"Refreshed-API-Token": "execution-token"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        assert self._supervise(client) == 0

        assert exchanges == 1
        mock_start.assert_called_once()

    @pytest.mark.parametrize("heartbeat_timeout", [None, 300])
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True, return_value=50.0)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_heartbeat_is_kept_only_when_the_server_enabled_it(
        self, mock_start, _nondumpable, _clock, heartbeat_timeout
    ):
        client = _make_client()
        client.callbacks.run.return_value = heartbeat_timeout
        mock_start.return_value = _make_process()

        self._supervise(client)

        heartbeat = mock_start.call_args.kwargs["heartbeat"]
        if heartbeat_timeout is None:
            assert heartbeat is None
        else:
            assert heartbeat == _CallbackHeartbeat(300, last_success=50.0, last_attempt=50.0)

    @pytest.mark.parametrize("callback_kwargs_encoding", [None, "serde"])
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_kwargs_encoding_is_passed_to_the_subprocess(
        self, mock_start, _nondumpable, callback_kwargs_encoding
    ):
        mock_start.return_value = _make_process()

        supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="does.not.matter",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            callback_kwargs_encoding=callback_kwargs_encoding,
            client=_make_client(),
        )

        assert mock_start.call_args.kwargs["callback_kwargs_encoding"] == callback_kwargs_encoding

    @pytest.mark.parametrize("multi_team", [True, False])
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_multi_team_is_passed_to_the_subprocess(self, mock_start, _nondumpable, multi_team):
        mock_start.return_value = _make_process()

        supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="does.not.matter",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            multi_team=multi_team,
            client=_make_client(),
        )

        assert mock_start.call_args.kwargs["multi_team"] is multi_team

    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    @pytest.mark.parametrize("slow_exchange", [False, True])
    def test_slow_startup_checks_ownership_before_running_user_code(
        self, start, _nondumpable, configure_logging, monotonic, slow_exchange
    ):
        client = _make_client()
        monotonic.return_value = 0

        def exchange(*args):
            monotonic.return_value = 40 if slow_exchange else 0
            return 30

        def configure(*args):
            monotonic.return_value = 40
            return structlog.get_logger(), BytesIO()

        client.callbacks.run.side_effect = exchange
        configure_logging.side_effect = configure
        start.return_value = _make_process()
        assert (
            supervise_callback(
                id=self.CALLBACK_ID,
                callback_path="does.not.matter",
                callback_kwargs={},
                dag_rel_path=Path("dag.py"),
                log_path="callback.log",
                client=client,
            )
            == 0
        )

        if slow_exchange:
            # A successful exchange retry renews the lease, regardless of how long exchange took.
            client.callbacks.heartbeat.assert_called_once_with(uuid.UUID(self.CALLBACK_ID), timeout=30)
            start.assert_called_once()
        else:
            start.assert_not_called()
            client.callbacks.heartbeat.assert_not_called()
            client.callbacks.finish.assert_called_once_with(
                uuid.UUID(self.CALLBACK_ID), state=CallbackTerminalState.FAILED, output=ANY
            )

    @patch("airflow.sdk.execution_time.supervisor._remote_logging_conn", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_exchange_happens_before_remote_logging_reads_its_connection(
        self, mock_start, _nondumpable, mock_remote_logging_conn, tmp_path
    ):
        calls: list[str] = []
        client = _make_client()
        client.callbacks.run.side_effect = lambda callback_id: calls.append("exchange")
        mock_remote_logging_conn.side_effect = lambda client: (
            calls.append("logging connection") or nullcontext()
        )
        mock_start.return_value = _make_process()

        supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="does.not.matter",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            log_path=str(tmp_path / "callback.log"),
            client=client,
        )

        assert calls == ["exchange", "logging connection"]

    @pytest.mark.parametrize("stage", ["logging", "finish"])
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_renews_during_slow_setup_and_reporting(self, start, configure, stage):
        client = _make_client()
        client.callbacks.run.return_value = 1
        blocked, renewed = Event(), Event()
        start.return_value = _make_process()

        def wait_for_renewal(*args, **kwargs):
            blocked.set()
            assert renewed.wait(3), f"heartbeat stopped during {stage}"
            return structlog.get_logger(), BytesIO()

        def renew(*args, **kwargs):
            if blocked.is_set():
                renewed.set()

        client.callbacks.heartbeat.side_effect = renew
        configure.return_value = structlog.get_logger(), BytesIO()
        if stage == "logging":
            configure.side_effect = wait_for_renewal
        else:
            client.callbacks.finish.side_effect = wait_for_renewal
        supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="some.callback",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            log_path="callback.log",
            client=client,
        )
        assert renewed.is_set()
        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID), state=CallbackTerminalState.SUCCESS, output=None
        )


class TestSuperviseCallbackReportsTerminalState:
    """Every path that starts the subprocess must report a terminal state to the API."""

    CALLBACK_ID = "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be47"

    def _supervise(self, client, **kwargs):
        return supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="does.not.matter",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            client=client,
            **kwargs,
        )

    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable")
    @patch.object(CallbackSubprocess, "start")
    def test_clean_exit_reports_success(self, mock_start, _nondumpable, callback_client):
        client = callback_client
        mock_start.return_value = Mock(spec=CallbackSubprocess, wait=Mock(return_value=0), timed_out=False)

        assert self._supervise(client) == 0

        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID),
            state=CallbackTerminalState.SUCCESS,
            output=None,
        )

    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable")
    @patch.object(CallbackSubprocess, "start")
    def test_nonzero_exit_is_acknowledged_without_an_executor_retry(
        self, mock_start, _nondumpable, callback_client
    ):
        client = callback_client
        mock_start.return_value = Mock(spec=CallbackSubprocess, wait=Mock(return_value=3), timed_out=False)

        assert self._supervise(client) == 0

        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID),
            state=CallbackTerminalState.FAILED,
            output="Callback subprocess exited with code 3",
        )

    @pytest.mark.parametrize("failure_stage", ["logging", "start"])
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_supervisor_error_reports_failed_with_the_cause(
        self, mock_start, _nondumpable, mock_logging, callback_client, failure_stage
    ):
        client = callback_client
        mock_logging.return_value = (structlog.get_logger(), None)
        failing_step = mock_logging if failure_stage == "logging" else mock_start
        failing_step.side_effect = ValueError("boom")

        assert self._supervise(client, log_path="callback.log") == 0

        if failure_stage == "logging":
            mock_start.assert_not_called()

        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID),
            state=CallbackTerminalState.FAILED,
            output="Callback supervisor error: ValueError: boom",
        )

    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable")
    @patch.object(CallbackSubprocess, "start")
    def test_a_failure_to_report_does_not_mask_the_outcome(self, mock_start, _nondumpable, callback_client):
        """The scheduler fallback still has the executor event, so a reporting blip is not fatal."""
        client = callback_client
        client.callbacks.finish.side_effect = RuntimeError("API unreachable")
        mock_start.return_value = Mock(spec=CallbackSubprocess, wait=Mock(return_value=0), timed_out=False)

        assert self._supervise(client) == 0


def _make_client() -> Mock:
    client = Mock(spec=Client)
    client.callbacks = create_autospec(CallbackOperations, instance=True)
    client.callbacks.run.return_value = None
    return client


def _make_process(exit_code: int = 0, timed_out: bool = False) -> Mock:
    process = create_autospec(CallbackSubprocess, instance=True)
    process.wait.return_value = exit_code
    process.timed_out = timed_out
    return process


class TestSuperviseRoutedCallback:
    """A routed callback reads its context after the exchange and reports its outcome."""

    CALLBACK_ID = "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be47"

    def _supervise(self, client, **kwargs):
        return supervise_callback(
            id=self.CALLBACK_ID,
            callback_path="",
            callback_kwargs={},
            dag_rel_path=Path("dag.py"),
            client=client,
            **kwargs,
        )

    @pytest.mark.parametrize(
        ("fetch_method", "reads_context"),
        [
            pytest.param("dag_attribute", True, id="dag-attribute"),
            pytest.param(None, False, id="import-path"),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_context_is_read_after_the_exchange(self, mock_start, _nondumpable, fetch_method, reads_context):
        calls: list[str] = []
        client = _make_client()
        client.callbacks.run.side_effect = lambda callback_id: calls.append("exchange")
        context = DagCallbackContext(type="DagCallback", dag_id="test_dag", run_id="test_run")
        client.callbacks.get_context.side_effect = lambda callback_id: (
            calls.append("context") or Mock(context=context, team_name="team_a")
        )
        mock_start.return_value = _make_process()

        self._supervise(client, fetch_method=fetch_method, execution_timeout=30)

        assert calls == (["exchange", "context"] if reads_context else ["exchange"])
        assert mock_start.call_args.kwargs["context"] == (context if reads_context else None)
        assert mock_start.call_args.kwargs["team_name"] == ("team_a" if reads_context else None)
        assert mock_start.call_args.kwargs["execution_timeout"] == 30

    @pytest.mark.parametrize("stage", ["exchange", "logging", "context"])
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor.stats", autospec=True)
    def test_deadline_interrupts_blocked_startup(self, stats, start, configure, stage):
        client = _make_client()
        entered, release, returned = Event(), Event(), Event()
        log_file = BytesIO()
        configure.return_value = structlog.get_logger(), log_file
        operation = {
            "exchange": client.callbacks.run,
            "logging": configure,
            "context": client.callbacks.get_context,
        }[stage]

        def block(*args, **kwargs):
            entered.set()
            release.wait(5)
            returned.set()
            return operation.return_value

        operation.side_effect = block
        kwargs = dict(fetch_method="dag_attribute", execution_timeout=0.25, log_path="callback.log")
        try:
            if stage == "exchange":
                with pytest.raises(
                    TimeoutError, match="Callback timed out after 0.25 seconds during startup"
                ):
                    self._supervise(client, **kwargs)
            else:
                assert self._supervise(client, **kwargs) == 0
                assert client.callbacks.finish.call_args.kwargs["state"] == CallbackTerminalState.FAILED
                assert (
                    "Callback timed out after 0.25 seconds during startup"
                    in client.callbacks.finish.call_args.kwargs["output"]
                )
            stats.incr.assert_called_once_with("callback.timeouts")
            assert entered.is_set()
            assert not returned.is_set()
            start.assert_not_called()
        finally:
            release.set()
            assert returned.wait(3)

    @pytest.mark.parametrize("stage", ["exchange", "logging", "context"])
    @pytest.mark.parametrize("elapsed", [30, 31])
    @patch("airflow.sdk.execution_time.callback_supervisor.stats", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_setup_cannot_start_a_callback_after_its_deadline(
        self, start, _nondumpable, configure_logging, monotonic, stats, stage, elapsed
    ):
        client = _make_client()
        start.return_value = _make_process()
        log_file = BytesIO()
        configure_logging.return_value = (structlog.get_logger(), log_file)
        monotonic.return_value = 100
        step = {
            "exchange": client.callbacks.run,
            "logging": configure_logging,
            "context": client.callbacks.get_context,
        }[stage]

        def consume_budget(*args, **kwargs):
            monotonic.return_value = 100 + elapsed
            return step.return_value

        step.side_effect = consume_budget

        assert (
            self._supervise(
                client, fetch_method="dag_attribute", execution_timeout=30, log_path="callback.log"
            )
            == 0
        )

        start.assert_not_called()
        assert configure_logging.called is (stage != "exchange")
        assert client.callbacks.get_context.called is (stage == "context")
        assert log_file.closed is (stage != "exchange")
        stats.incr.assert_called_once_with("callback.timeouts")
        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID),
            state=CallbackTerminalState.FAILED,
            output="Callback supervisor error: TimeoutError: Callback timed out after 30 seconds during startup",
        )

    @pytest.mark.parametrize(
        ("fetch_method", "timeout", "expected_deadline"),
        [
            pytest.param("dag_attribute", 30, 130, id="routed"),
            pytest.param("dag_attribute", 0, None, id="unlimited"),
            pytest.param("dag_attribute", None, None, id="configured"),
            pytest.param(None, 30, None, id="import-path"),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor.time.monotonic", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._configure_logging", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_setup_and_spawn_share_the_original_budget(
        self, start, _nondumpable, configure_logging, monotonic, fetch_method, timeout, expected_deadline
    ):
        client = _make_client()
        log_file = BytesIO()
        configure_logging.return_value = (structlog.get_logger(), log_file)
        monotonic.return_value = 100
        client.callbacks.run.side_effect = lambda *args: setattr(monotonic, "return_value", 103)

        def configure(*args):
            monotonic.return_value = 107
            return configure_logging.return_value

        configure_logging.side_effect = configure

        def fetch(*args):
            monotonic.return_value = 112
            return client.callbacks.get_context.return_value

        client.callbacks.get_context.side_effect = fetch

        def spawn(**kwargs):
            monotonic.return_value = 118
            return _make_process()

        start.side_effect = spawn

        assert (
            self._supervise(
                client, fetch_method=fetch_method, execution_timeout=timeout, log_path="callback.log"
            )
            == 0
        )

        assert start.call_args.kwargs.get("execution_deadline") == expected_deadline
        assert start.call_args.kwargs["execution_timeout"] == timeout
        assert log_file.closed

    @pytest.mark.parametrize(
        ("exit_code", "timed_out", "expected_state", "expected_output"),
        [
            pytest.param(0, False, CallbackTerminalState.SUCCESS, None, id="success"),
            pytest.param(
                1, False, CallbackTerminalState.FAILED, "Callback subprocess exited with code 1", id="failed"
            ),
            pytest.param(
                -15, True, CallbackTerminalState.FAILED, "Callback timed out after 30 seconds", id="timed-out"
            ),
            pytest.param(
                0,
                True,
                CallbackTerminalState.FAILED,
                "Callback timed out after 30 seconds",
                id="timed-out-with-clean-exit",
            ),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor.stats", autospec=True)
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_outcome_is_reported(
        self, mock_start, _nondumpable, mock_stats, exit_code, timed_out, expected_state, expected_output
    ):
        client = _make_client()
        process = _make_process(exit_code, timed_out)
        process._get_callback_execution_timeout.return_value = 30
        mock_start.return_value = process

        assert self._supervise(client, fetch_method="dag_attribute") == 0

        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID), state=expected_state, output=expected_output
        )
        if timed_out:
            mock_stats.incr.assert_called_once_with("callback.timeouts")
        else:
            mock_stats.incr.assert_not_called()

    @pytest.mark.parametrize("exit_code", [0, 1])
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_outcome_is_reported_before_the_logs_are_uploaded(self, mock_start, _nondumpable, exit_code):
        calls: list[str] = []
        client = _make_client()
        client.callbacks.finish.side_effect = lambda *args, **kwargs: calls.append("report")
        process = _make_process(exit_code)
        process._upload_logs.side_effect = lambda: calls.append("upload")
        mock_start.return_value = process

        assert self._supervise(client) == 0

        assert calls == ["report", "upload"]

    @pytest.mark.parametrize(
        ("stage", "error_type", "expected_output"),
        [
            pytest.param("context", ValueError, "Callback supervisor error: ValueError: cannot load context"),
            pytest.param("subprocess", RuntimeError, "Callback subprocess exited with code 3"),
            pytest.param("timeout", RuntimeError, "Callback timed out after 30 seconds"),
        ],
    )
    @patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True)
    @patch.object(CallbackSubprocess, "start", autospec=True)
    def test_unreported_failure_reaches_the_executor(
        self, mock_start, _nondumpable, stage, error_type, expected_output
    ):
        client = _make_client()
        client.callbacks.finish.side_effect = RuntimeError("API unavailable")
        if stage == "context":
            client.callbacks.get_context.side_effect = ValueError("cannot load context")
        process = _make_process(exit_code=3 if stage == "subprocess" else 0, timed_out=stage == "timeout")
        process._get_callback_execution_timeout.return_value = 30
        mock_start.return_value = process

        with pytest.raises(
            error_type, match="cannot load context" if stage == "context" else expected_output
        ):
            self._supervise(client, fetch_method="dag_attribute")

        client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID), state=CallbackTerminalState.FAILED, output=expected_output
        )


class TestParseCallbackDag:
    def test_parses_the_dag_file_in_the_bundle(self, tmp_path):
        (tmp_path / "dags").mkdir()
        (tmp_path / "dags" / "my_dag.py").write_text(
            "from airflow.sdk import DAG\n"
            "with DAG('my_dag', params={'x': 1}, user_defined_macros={'team': 'data'}):\n"
            "    pass\n"
        )

        dag = _parse_callback_dag(
            "my_dag", Path("dags/my_dag.py"), str(tmp_path), BundleInfo(name="b", version=None), LOG
        )

        assert dag is not None
        assert dag.dag_id == "my_dag"
        assert dag.user_defined_macros == {"team": "data"}

    def test_callback_uses_accepted_importers_when_bundle_source_disappears(self, tmp_path):
        (tmp_path / "my_dag.custom").write_text(
            "from airflow.sdk import DAG\nwith DAG('my_dag'):\n    pass\n"
        )
        config_file = tmp_path / "bundles.json"
        config = {
            "name": "callback-bundle",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(tmp_path)},
            "importers": [
                {"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".custom"]}
            ],
        }
        config_file.write_text(json.dumps([config]))
        with conf_vars(
            {
                ("core", "load_examples"): "False",
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
            }
        ):
            bundle = DagBundlesManager().get_bundle("callback-bundle")
            config_file.unlink()
            dag = _parse_callback_dag(
                "my_dag",
                Path("my_dag.custom"),
                str(bundle.path),
                BundleInfo(name=bundle.name, version=None),
                LOG,
            )
        assert dag is not None
        assert dag.dag_id == "my_dag"

    def test_missing_dag_returns_none(self, tmp_path, captured_logs):
        (tmp_path / "other.py").write_text("x = 1\n")

        assert _parse_callback_dag("my_dag", Path("other.py"), str(tmp_path), None, LOG) is None
        assert captured_logs[-1]["event"] == "Dag not found in its file, so the callback context has no Dag"


def team_a_macro():
    return "team-a"


class TeamAPlugin(AirflowPlugin):
    name = "team_a_macros"
    team_name = "team-a"
    macros = [team_a_macro]


class RecordingNotifier(BaseNotifier):
    template_fields = ("text",)
    seen: list[str] = []

    def __init__(self, text):
        super().__init__()
        RecordingNotifier.seen.append(text)
        self.text = text

    def notify(self, context):
        RecordingNotifier.seen.append(self.text)


def make_recording_notifier(text):
    return RecordingNotifier(text=text)


class TestExecuteCallbackRendering:
    @staticmethod
    def _context(conf=None, dag=None):
        return build_deadline_callback_context(
            DAG_RUN.model_copy(update={"conf": conf}),
            dag,
            deadline_id="abc",
            deadline_time="2024-06-15T13:00:00+00:00",
        )

    def _execute(self, path, kwargs, encoding=None, log=None):
        return execute_callback(
            callback_path=path,
            callback_kwargs=kwargs,
            dag_rel_path=Path("test.py"),
            bundle_path=None,
            log=log or LOG,
            callback_kwargs_encoding=encoding,
            render_kwargs=True,
        )

    def test_function_kwargs_are_rendered_after_decoding(self):
        from airflow.sdk.serde import serialize

        context = {**self._context(), "xcom_pull": lambda task_id: f"value-of-{task_id}"}
        kwargs = {
            "text": serialize("{{ run_id }} {{ deadline.deadline_time | ds }}"),
            "nested": serialize({"days": ["{{ ds }}"]}),
            "xcom": serialize("{{ xcom_pull('extract') }}"),
            "context": context,
        }

        assert self._execute(f"{__name__}.callback_recording_kwargs", kwargs, encoding="serde") == (
            True,
            None,
        )

        assert received_kwargs == {
            "text": "ctx_run 2024-06-15",
            "nested": {"days": ["2024-06-15"]},
            "xcom": "value-of-extract",
            "context": context,
        }

    @pytest.mark.parametrize(
        ("callback", "expected_seen"),
        [
            pytest.param("RecordingNotifier", ["{{ dag_run.conf['msg'] }}", "{{ 7*7 }}"], id="notifier"),
            pytest.param(
                "make_recording_notifier",
                ["{{ 7*7 }}", "{{ 7*7 }}"],
                id="returned-by-a-function-is-sent-once",
            ),
        ],
    )
    def test_a_conf_value_holding_braces_is_rendered_once(self, callback, expected_seen):
        """``seen`` holds the text given to the notifier, then the text it sends."""
        RecordingNotifier.seen = []
        context = self._context(conf={"msg": "{{ 7*7 }}"}, dag=DAG("ctx_dag"))

        result = self._execute(
            f"{__name__}.{callback}", {"text": "{{ dag_run.conf['msg'] }}", "context": context}
        )

        assert result == (True, None)
        assert RecordingNotifier.seen == expected_seen

    def test_a_notifier_returned_with_unrendered_kwargs_renders_them(self):
        """Callbacks queued before the upgrade are not rendered, so their notifier renders, as before."""
        RecordingNotifier.seen = []

        result = execute_callback(
            callback_path=f"{__name__}.make_recording_notifier",
            callback_kwargs={"text": "{{ ds }}", "context": {"ds": "2024-06-15"}},
            dag_rel_path=Path("test.py"),
            bundle_path=None,
            log=LOG,
        )

        assert result == (True, None)
        assert RecordingNotifier.seen == ["{{ ds }}", "2024-06-15"]

    def test_failure_is_logged_without_the_context(self, mock_supervisor_comms):
        """Rendering ``var`` into a JSON log line would look up a variable and fail the log call itself."""
        mock_supervisor_comms.send.return_value = ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND)
        out = io.StringIO()
        log = structlog.wrap_logger(
            structlog.PrintLogger(out), processors=[structlog.processors.JSONRenderer()]
        )

        result = self._execute(f"{__name__}.callback_that_raises", {"context": self._context()}, log=log)

        assert result == (False, "Callback execution failed: ValueError: something went wrong")
        assert "something went wrong" in out.getvalue()
