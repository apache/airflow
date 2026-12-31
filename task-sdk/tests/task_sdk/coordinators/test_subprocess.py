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
from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import pathlib
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Literal, cast
from unittest.mock import ANY, MagicMock, call, create_autospec, patch

import attrs
import httpx2
import msgspec
import psutil
import pytest
import structlog
from pydantic import BaseModel
from task_sdk import FAKE_BUNDLE, make_client
from uuid6 import uuid7

from airflow.dag_processing.bundles.base import BaseDagBundle, BundleVersion
from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.executors.workloads import BundleInfo as WorkloadBundleInfo
from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.sdk._shared.secrets_masker import mask_secret, reset_secrets_masker
from airflow.sdk.api.client import Client, ServerResponseError, TaskInstanceOperations
from airflow.sdk.api.datamodels._generated import (
    BundleInfo,
    TaskArgBinding,
    TaskInstance,
    TaskInstanceState,
    TaskParam,
    TIRunContext,
)
from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._dag_importer import CoordinatorDagImporter
from airflow.sdk.coordinators._sidecar.client import SidecarClient
from airflow.sdk.coordinators._sidecar.comms import (
    SidecarCall,
    SidecarCallDone,
    SidecarCallError,
    SidecarCallFailed,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.mapping import ResolveTaskArgs
from airflow.sdk.coordinators._sidecar.jobs.retry_policy import RetryPolicyError, SidecarEvaluateRetryPolicy
from airflow.sdk.coordinators._sidecar.jobs.xcom import LoadXCom, PurgeXCom, StoreXCom, XComBackendError
from airflow.sdk.coordinators._sidecar.process import PythonSidecar, answer_call, read_reply
from airflow.sdk.coordinators._sidecar.task import build_task_sidecar_app, run_task_sidecar
from airflow.sdk.coordinators._subprocess import (
    SubprocessCoordinator,
    _accept_connections,
    _connection_owned_by_process_tree,
    _create_sidecar_client,
    _is_connection_from_pid,
    _is_connection_from_process,
    _is_file_in_bundle,
    _PopenActivitySubprocess,
    _ResourceTracker,
    _start_server,
    log,
)
from airflow.sdk.definitions.retry_policy import (
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)
from airflow.sdk.exceptions import AirflowConfigException, ErrorType
from airflow.sdk.execution_time.comms import (
    ArgBindingsFailed,
    ArgBindingsResult,
    DeleteXCom,
    EvaluateRetryPolicy,
    GetXCom,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    LangSdkError,
    PythonRetryPolicyRef,
    ResolveArgBindings,
    RetryDecisionResult,
    RetryTask,
    SetTaskStateStore,
    SetXCom,
    SucceedTask,
    TaskState,
)
from airflow.sdk.execution_time.coordinator import BaseCoordinator, TaskLaunchError
from airflow.sdk.execution_time.supervisor import (
    MIN_HEARTBEAT_INTERVAL,
    SERVER_TERMINATED,
    ActivitySubprocess,
    ProcessTracker,
)
from airflow.sdk.importers import DagSourceCode, reset_importer_registry
from airflow.sdk.serde import serialize

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


def _make_ti(dag_id: str = "tutorial_dag", queue: str = "socket", map_index: int = -1) -> TaskInstance:
    return TaskInstance(
        id=uuid7(),
        dag_version_id=uuid7(),
        task_id="task_1",
        dag_id=dag_id,
        run_id="run_1",
        try_number=1,
        map_index=map_index,
        queue=queue,
    )


class TestStartServer:
    def test_returns_listening_socket(self):
        server = _start_server()
        try:
            host, port = server.getsockname()
        finally:
            server.close()
        assert host == "127.0.0.1"
        assert port > 0

    def test_two_calls_return_different_ports(self):
        s1 = _start_server()
        s2 = _start_server()
        try:
            _, port1 = s1.getsockname()
            _, port2 = s2.getsockname()
        finally:
            s1.close()
            s2.close()
        assert port1 != port2

    def test_accepts_connection(self):
        conn = client = None
        server = _start_server()
        try:
            _, port = server.getsockname()
            client = socket.socket()
            client.connect(("127.0.0.1", port))
            conn, _ = server.accept()
            conn.sendall(b"ping")
            received = client.recv(4)
        finally:
            if conn:
                conn.close()
            if client:
                client.close()
            server.close()
        assert received == b"ping"


class TestAcceptConnections:
    @pytest.fixture(autouse=True)
    def mock_child_connection_check(self):
        with patch(
            "airflow.sdk.coordinators._subprocess._is_connection_from_process",
            return_value=True,
        ) as mock_check:
            yield mock_check

    def _connect_after_delay(self, addr: tuple[str, int], delay: float = 0.0) -> None:
        def _connect():
            time.sleep(delay)
            c = socket.socket()
            with contextlib.suppress(OSError):
                c.connect(addr)

        threading.Thread(target=_connect, daemon=True).start()

    def test_accepts_single_server(self):
        server = _start_server()
        _, port = server.getsockname()
        self._connect_after_delay(("127.0.0.1", port))

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None

        try:
            accepted, _ = _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
            assert server in accepted
            accepted[server].close()
        finally:
            server.close()

    def test_accepts_multiple_servers_keyed_by_server_socket(self):
        comm_server = _start_server()
        logs_server = _start_server()
        _, comm_port = comm_server.getsockname()
        _, logs_port = logs_server.getsockname()

        self._connect_after_delay(("127.0.0.1", comm_port))
        self._connect_after_delay(("127.0.0.1", logs_port))

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None

        try:
            accepted, drained = _accept_connections(
                {"comm": comm_server, "logs": logs_server}, {}, mock_proc, target_loggers=(log,)
            )
            assert set(accepted) == {comm_server, logs_server}
            assert drained == {}
            for sock in accepted.values():
                sock.close()
        finally:
            comm_server.close()
            logs_server.close()

    def test_empty_drains_returns_empty_drained_dict(self):
        server = _start_server()
        _, port = server.getsockname()
        self._connect_after_delay(("127.0.0.1", port))

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None
        try:
            _, drained = _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
            assert drained == {}
        finally:
            server.close()

    def test_drain_socket_present_in_drained_dict(self):
        server = _start_server()
        drain_r, drain_w = socket.socketpair()
        _, port = server.getsockname()
        self._connect_after_delay(("127.0.0.1", port))

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None
        try:
            _, drained = _accept_connections(
                {"comm": server}, {"stdout": drain_r}, mock_proc, target_loggers=(log,)
            )
            assert drain_r in drained
        finally:
            drain_r.close()
            drain_w.close()
            server.close()

    def test_drain_captures_early_output(self):
        """Bytes written to the drain socket before the comm server accepts
        must be captured and returned in the drained dict."""
        server = _start_server()
        drain_r, drain_w = socket.socketpair()
        _, port = server.getsockname()

        drain_w.sendall(b"early output\n")
        drain_w.shutdown(socket.SHUT_WR)
        self._connect_after_delay(("127.0.0.1", port), delay=0.05)

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None
        try:
            _, drained = _accept_connections(
                {"comm": server}, {"stdout": drain_r}, mock_proc, target_loggers=(log,)
            )
            assert drained[drain_r] == b"early output\n"
        finally:
            drain_r.close()
            drain_w.close()
            server.close()

    def test_raises_timeout_when_no_connection(self):
        server = _start_server()
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None
        try:
            with pytest.raises(TaskLaunchError, match="^The runtime did not connect within 0.05 seconds$"):
                _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,), max_wait=0.05)
        finally:
            server.close()

    def test_raises_launch_error_if_process_exits_before_connecting(self):
        server = _start_server()
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = 1
        mock_proc.returncode = 1
        try:
            with pytest.raises(TaskLaunchError, match="^The runtime exited with 1 before connecting$"):
                _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
        finally:
            server.close()

    def test_returned_sockets_are_connected(self):
        """Accepted sockets should be real, usable connections."""
        server = _start_server()
        _, port = server.getsockname()

        client = socket.socket()
        client.connect(("127.0.0.1", port))

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None

        try:
            accepted, _ = _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
            accepted[server].sendall(b"hello")
            assert client.recv(5) == b"hello"
            accepted[server].close()
            client.close()
        finally:
            server.close()

    def test_accepted_dict_keyed_by_server_socket_object(self):
        """The returned accepted mapping must use server socket objects as keys,
        not the string names passed in the servers dict."""
        server = _start_server()
        _, port = server.getsockname()
        self._connect_after_delay(("127.0.0.1", port))
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.poll.return_value = None
        try:
            accepted, _ = _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
            # Key must be the socket object itself, not the string "comm"
            assert server in accepted
            assert "comm" not in accepted
            accepted[server].close()
        finally:
            server.close()

    def test_rejects_connections_not_owned_by_child_process(self, mock_child_connection_check):
        server = _start_server()
        _, port = server.getsockname()
        mock_child_connection_check.side_effect = [False, True]
        self._connect_after_delay(("127.0.0.1", port))
        self._connect_after_delay(("127.0.0.1", port), delay=0.05)

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 12345
        mock_proc.poll.return_value = None

        try:
            accepted, _ = _accept_connections({"comm": server}, {}, mock_proc, target_loggers=(log,))
            assert mock_child_connection_check.call_count == 2
            assert server in accepted
            accepted[server].close()
        finally:
            server.close()


class TestAcceptConnectionsProcessValidation:
    def _start_connector_process(self, addr: tuple[str, int], *, delay: float = 0.0) -> subprocess.Popen:
        script = """
import socket
import sys
import time

time.sleep(float(sys.argv[3]))
sock = socket.socket()
sock.connect((sys.argv[1], int(sys.argv[2])))
sock.recv(1)
"""
        return subprocess.Popen([sys.executable, "-c", script, addr[0], str(addr[1]), str(delay)])

    def test_rejects_racing_connection_from_other_process(self):
        server = _start_server()
        addr = server.getsockname()
        attacker = socket.socket()
        attacker.connect(addr)
        child_proc = self._start_connector_process(addr, delay=0.05)

        try:
            accepted, _ = _accept_connections({"comm": server}, {}, child_proc, target_loggers=(log,))
            accepted[server].sendall(b"x")
            accepted[server].close()
            assert child_proc.wait(timeout=5) == 0
            assert attacker.recv(1) == b""
        finally:
            attacker.close()
            server.close()
            if child_proc.poll() is None:
                child_proc.terminate()
                child_proc.wait(timeout=5)


class TestConnectionFromProcess:
    def test_matches_child_process_tcp_connection(self):
        server = _start_server()
        _, port = server.getsockname()
        client = socket.socket()
        client.connect(("127.0.0.1", port))
        conn, _ = server.accept()
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = os.getpid()

        try:
            assert _is_connection_from_process(conn, mock_proc) is True
        finally:
            conn.close()
            client.close()
            server.close()

    def test_matches_dual_stack_ipv4_mapped_connection(self):
        """A dual-stack (AF_INET6) client connecting to the IPv4 server is accepted.

        Regression test for the Java coordinator (#67781 / #68147): on an
        IPv6-enabled host the JVM connects back over a dual-stack socket, so the
        kernel records its loopback connection as the IPv4-mapped
        ``::ffff:127.0.0.1`` in ``/proc/net/tcp6``. The AF_INET supervisor socket's
        ``getpeername()`` reports plain ``127.0.0.1``, so the ownership check must
        treat the mapped and plain forms as the same address -- otherwise every
        Java task is rejected with "The runtime exited with 1 before connecting".
        """
        server = _start_server()
        _, port = server.getsockname()
        try:
            client = socket.socket(socket.AF_INET6)
            client.connect(("::ffff:127.0.0.1", port))
        except OSError as e:
            server.close()
            pytest.skip(f"IPv6 loopback unavailable: {e}")
        conn, _ = server.accept()
        # Sanity: the client really is using the IPv4-mapped form the JVM exhibits.
        assert client.getsockname()[0] == "::ffff:127.0.0.1"
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = os.getpid()

        try:
            assert _is_connection_from_process(conn, mock_proc) is True
        finally:
            conn.close()
            client.close()
            server.close()

    def test_matches_dual_stack_ipv4_compatible_connection(self):
        """A dual-stack child whose loopback is rendered in IPv4-compatible form is accepted.

        Companion to :meth:`test_matches_dual_stack_ipv4_mapped_connection` for macOS
        (#68938): there the JVM's loopback connection is reported by ``psutil`` as the
        deprecated IPv4-compatible ``::127.0.0.1`` rather than the IPv4-mapped
        ``::ffff:127.0.0.1`` seen on Linux. Both forms must canonicalize to plain
        ``127.0.0.1`` or the ownership check rejects the Java task. The OS will not
        reliably establish a routable ``::`` connection on demand, so ``psutil``'s view of
        the child's connections is mocked to the form macOS actually reports.
        """
        server = _start_server()
        _, server_port = server.getsockname()
        client = socket.socket()
        client.connect(("127.0.0.1", server_port))
        conn, _ = server.accept()
        child_port = conn.getpeername()[1]
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = os.getpid()

        # On macOS psutil reports the child's dual-stack loopback in IPv4-compatible form.
        compat_conn = MagicMock(
            laddr=("::127.0.0.1", child_port),
            raddr=("::127.0.0.1", server_port),
        )
        try:
            with patch("airflow.sdk.coordinators._subprocess.psutil.Process") as mock_process:
                mock_process.return_value.children.return_value = []
                mock_process.return_value.net_connections.return_value = [compat_conn]
                assert _is_connection_from_process(conn, mock_proc) is True
        finally:
            conn.close()
            client.close()
            server.close()

    def test_rejects_tcp_connection_not_owned_by_child_process(self):
        server = _start_server()
        _, port = server.getsockname()
        client = socket.socket()
        client.connect(("127.0.0.1", port))
        conn, _ = server.accept()
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = os.getpid()

        try:
            with patch("airflow.sdk.coordinators._subprocess.psutil.Process") as mock_process:
                mock_process.return_value.children.return_value = []
                mock_process.return_value.net_connections.return_value = []
                assert _is_connection_from_process(conn, mock_proc, verify_timeout=0.0) is False
        finally:
            conn.close()
            client.close()
            server.close()

    def test_matches_descendant_process_tcp_connection(self):
        """A connection owned by a *descendant* of the child process is accepted.

        Regression test for the Java coordinator (#67781): the launched process
        may itself spawn the runtime that connects back, so the peer can belong
        to a descendant of ``proc.pid`` rather than ``proc.pid`` directly.
        """
        server = _start_server()
        host, port = server.getsockname()
        # A real subprocess — a descendant of this test process — opens the connection.
        connector = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import socket, sys, time; s = socket.socket(); "
                "s.connect((sys.argv[1], int(sys.argv[2]))); time.sleep(30)",
                host,
                str(port),
            ],
        )
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = os.getpid()  # connector is a descendant of this process

        try:
            conn, _ = server.accept()
            try:
                assert _is_connection_from_process(conn, mock_proc) is True
            finally:
                conn.close()
        finally:
            connector.terminate()
            connector.wait(timeout=5)
            server.close()

    def test_retries_until_ownership_is_confirmed(self):
        """The lookup is retried while the connection is not yet visible in /proc."""
        conn = MagicMock()
        conn.getpeername.return_value = ("127.0.0.1", 5000)
        conn.getsockname.return_value = ("127.0.0.1", 6000)
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 999

        with patch(
            "airflow.sdk.coordinators._subprocess._connection_owned_by_process_tree",
            side_effect=[False, False, True],
        ) as mock_owned:
            assert _is_connection_from_process(conn, mock_proc, poll_interval=0.0) is True
        assert mock_owned.call_count == 3

    def test_rejects_when_ownership_never_confirmed(self):
        conn = MagicMock()
        conn.getpeername.return_value = ("127.0.0.1", 5000)
        conn.getsockname.return_value = ("127.0.0.1", 6000)
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 999

        with patch(
            "airflow.sdk.coordinators._subprocess._connection_owned_by_process_tree",
            return_value=False,
        ):
            assert (
                _is_connection_from_process(conn, mock_proc, verify_timeout=0.0, poll_interval=0.0) is False
            )

    def test_owned_by_tree_returns_false_when_process_gone(self):
        with patch(
            "airflow.sdk.coordinators._subprocess.psutil.Process",
            side_effect=psutil.NoSuchProcess(999999),
        ):
            assert _connection_owned_by_process_tree(("127.0.0.1", 1), ("127.0.0.1", 2), 999999) is False

    @pytest.mark.parametrize("owned", [True, False])
    @patch("airflow.sdk.coordinators._subprocess._connection_owned_by_process_tree", autospec=True)
    def test_is_connection_from_pid_checks_once(self, mock_owned, owned):
        conn = MagicMock(spec=socket.socket)
        conn.getpeername.return_value = ("127.0.0.1", 5000)
        conn.getsockname.return_value = ("127.0.0.1", 6000)
        mock_owned.return_value = owned

        assert _is_connection_from_pid(conn, 999) is owned
        mock_owned.assert_called_once_with(("127.0.0.1", 5000), ("127.0.0.1", 6000), 999)


_RUNTIME_PID = 6767


@pytest.fixture
def runtime_process_group(monkeypatch):
    """
    Resolve ``_RUNTIME_PID`` to its own group and any other pid to the supervisor's real group.

    ``os.killpg`` is mocked and returned so a test can assert what was signalled, and the runtime's
    pid is reported as still in use so the leftover sweep stays out of the way.
    """
    own_group = os.getpgid(0)
    killpg = MagicMock()
    monkeypatch.setattr(os, "getpgid", lambda pid: _RUNTIME_PID if pid == _RUNTIME_PID else own_group)
    monkeypatch.setattr(os, "killpg", killpg)
    monkeypatch.setattr(psutil, "pid_exists", lambda pid: True)
    return killpg


class TestResourceTracker:
    """
    Unit tests for the _ResourceTracker context manager.

    _ResourceTracker tracks sockets and Popen objects and ensures they are
    closed/terminated on context-manager exit, unless explicitly untracked
    beforehand.
    """

    def test_track_returns_passed_objects_as_tuple(self):
        tracker = _ResourceTracker(timeout=0.1)
        sock = MagicMock(spec=socket.socket)
        result = tracker.track(sock)
        assert result == (sock,)

    def test_track_multiple_objects_returns_all(self):
        tracker = _ResourceTracker(timeout=0.1)
        sock1 = MagicMock(spec=socket.socket)
        sock2 = MagicMock(spec=socket.socket)
        result = tracker.track(sock1, sock2)
        assert set(result) == {sock1, sock2}

    def test_untrack_returns_objects(self):
        tracker = _ResourceTracker(timeout=0.1)
        sock = MagicMock(spec=socket.socket)
        tracker.track(sock)
        result = tracker.untrack(sock)
        assert result == (sock,)

    def test_context_manager_closes_tracked_socket_on_exit(self):
        sock = MagicMock(spec=socket.socket)
        with _ResourceTracker(timeout=0.1) as tracker:
            tracker.track(sock)
        sock.close.assert_called_once()

    def test_context_manager_terminates_tracked_popen_on_exit(self, runtime_process_group):
        """A failed startup signals the runtime's whole process group, not just its pid."""
        proc = MagicMock(spec=subprocess.Popen)
        proc.pid = _RUNTIME_PID
        with _ResourceTracker(timeout=0.1) as tracker:
            tracker.track(proc)
        runtime_process_group.assert_called_once_with(_RUNTIME_PID, signal.SIGTERM)
        proc.send_signal.assert_not_called()

    def test_context_manager_kills_tracked_popen_group_on_timeout(self, runtime_process_group):
        """A runtime that ignores SIGTERM during startup has its group SIGKILLed."""
        proc = MagicMock(spec=subprocess.Popen)
        proc.pid = _RUNTIME_PID
        proc.wait.side_effect = subprocess.TimeoutExpired(cmd="runtime", timeout=0.1)
        with _ResourceTracker(timeout=0.1) as tracker:
            tracker.track(proc)
        assert runtime_process_group.call_args_list == [
            call(_RUNTIME_PID, signal.SIGTERM),
            call(_RUNTIME_PID, signal.SIGKILL),
        ]

    def test_untracked_socket_not_closed_on_exit(self):
        sock = MagicMock(spec=socket.socket)
        with _ResourceTracker(timeout=0.1) as tracker:
            tracker.track(sock)
            tracker.untrack(sock)
        sock.close.assert_not_called()

    def test_only_remaining_tracked_objects_cleaned_up(self):
        """After untracking one socket the other must still be closed."""
        sock_keep = MagicMock(spec=socket.socket)
        sock_release = MagicMock(spec=socket.socket)
        with _ResourceTracker(timeout=0.1) as tracker:
            tracker.track(sock_keep, sock_release)
            tracker.untrack(sock_release)
        sock_keep.close.assert_called_once()
        sock_release.close.assert_not_called()

    def test_untrack_unknown_object_does_not_raise(self):
        sock = MagicMock(spec=socket.socket)
        tracker = _ResourceTracker(timeout=0.1)
        # Untracking something never tracked must be a no-op, not an error
        tracker.untrack(sock)


@attrs.define(kw_only=True)
class _StubSubprocessCoordinator(SubprocessCoordinator):
    """Minimal SubprocessCoordinator subclass used to exercise the base machinery.

    Roots handed to the command builder are recorded in ``recorded_roots`` so
    wiring can be asserted.
    """

    command: list[str]
    schema_version: str | None = None
    recorded_roots: list[list[pathlib.Path]] = attrs.field(init=False, factory=list)

    def _build_execute_task_command(self, *, what):
        self.recorded_roots.append(list(self._get_scan_roots()))
        return list(self.command), self.schema_version


def _make_bundle(path: pathlib.Path, *, version: str | None = None, name: str = "dags") -> MagicMock:
    bundle = MagicMock(spec=BaseDagBundle, path=path, version=version)
    bundle.name = name
    return bundle


@pytest.fixture
def artifact_bundle(tmp_path):
    """Resolve every task's artifacts to an unversioned bundle at *tmp_path*, without the bundle machinery."""
    with patch.object(
        SubprocessCoordinator,
        "_resolve_artifact_bundle",
        autospec=True,
        return_value=_make_bundle(tmp_path),
    ) as mock_resolve:
        yield mock_resolve


@pytest.fixture
def mock_client(make_ti_context):
    client = MagicMock(spec=Client)
    client.task_instances = MagicMock(spec=TaskInstanceOperations)
    client.task_instances.start.return_value = make_ti_context()
    return client


class TestSubprocessCoordinatorAttributes:
    def test_default_startup_timeout(self):
        coordinator = _StubSubprocessCoordinator(command=["/bin/true"])
        assert coordinator.task_startup_timeout == 10.0

    def test_custom_startup_timeout(self):
        coordinator = _StubSubprocessCoordinator(command=["/bin/true"], task_startup_timeout=2.5)
        assert coordinator.task_startup_timeout == 2.5

    def test_build_execute_task_command_default_raises(self):
        class _Plain(SubprocessCoordinator):
            pass

        with pytest.raises(NotImplementedError):
            _Plain()._build_execute_task_command(what=_make_ti())

    def test_build_dag_file_command_default_raises(self, tmp_path):
        class _Plain(SubprocessCoordinator):
            pass

        with pytest.raises(NotImplementedError, match="_Plain cannot run the tasks of a native Dag"):
            _Plain()._build_dag_file_command(what=_make_ti(), path=tmp_path / "dag.native")


@pytest.mark.usefixtures("artifact_bundle")
class TestSubprocessCoordinatorExecuteTask:
    def _captured_popen_cmd(
        self,
        mock_client,
        *,
        command: list[str],
        schema_version: str | None = None,
    ) -> tuple[list[str], str | None]:
        ti = _make_ti()
        coordinator = _StubSubprocessCoordinator(command=command, schema_version=schema_version)

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 12345
        comm_sock = MagicMock(spec=socket.socket)
        logs_sock = MagicMock(spec=socket.socket)
        popen_calls: list = []
        cls_kwargs: dict = {}

        def capture_popen(cmd, **kwargs):
            popen_calls.append(cmd)
            return mock_proc

        original_start = _PopenActivitySubprocess.__dict__["start"].__func__

        def spy_start(cls, **kwargs):
            cls_kwargs.update(kwargs)
            return original_start(cls, **kwargs)

        with (
            patch(
                "airflow.sdk.coordinators._subprocess.subprocess.Popen",
                side_effect=capture_popen,
            ),
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {servers["comm"]: comm_sock, servers["logs"]: logs_sock},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers"),
            patch.object(ActivitySubprocess, "_on_child_started"),
            patch.object(ActivitySubprocess, "wait", return_value=0),
            patch.object(
                _PopenActivitySubprocess,
                "start",
                classmethod(spy_start),
            ),
        ):
            coordinator.execute_task(
                what=ti,
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert popen_calls, "subprocess.Popen was not called"
        return popen_calls[0], cls_kwargs.get("subprocess_schema_version")

    @pytest.mark.parametrize(
        ("worker_default", "expected"),
        [
            pytest.param("", None, id="unset"),
            pytest.param("10", 10.0, id="seconds"),
            pytest.param("1_000", 1000.0, id="as-python-reads-it"),
        ],
    )
    @patch.object(_PopenActivitySubprocess, "start", autospec=True)
    def test_passes_the_worker_default_execution_timeout(
        self, mock_start, mock_client, worker_default, expected
    ):
        coordinator = _StubSubprocessCoordinator(command=["/runtime"])

        with conf_vars({("core", "default_task_execution_timeout"): worker_default}):
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert mock_start.call_args.kwargs["default_execution_timeout"] == expected

    def test_command_prefix_preserved(self, mock_client):
        cmd, _ = self._captured_popen_cmd(mock_client, command=["/path/to/runtime", "arg1"])
        assert cmd[:2] == ["/path/to/runtime", "arg1"]

    def test_comm_and_logs_flags_appended(self, mock_client):
        cmd, _ = self._captured_popen_cmd(mock_client, command=["/path/to/runtime"])
        comm_args = [a for a in cmd if a.startswith("--comm=")]
        logs_args = [a for a in cmd if a.startswith("--logs=")]
        assert len(comm_args) == 1
        assert len(logs_args) == 1

    def test_comm_and_logs_contain_port(self, mock_client):
        cmd, _ = self._captured_popen_cmd(mock_client, command=["/path/to/runtime"])
        comm_arg = next(a for a in cmd if a.startswith("--comm="))
        logs_arg = next(a for a in cmd if a.startswith("--logs="))
        # format is host:port
        assert ":" in comm_arg.split("=", 1)[1]
        assert ":" in logs_arg.split("=", 1)[1]

    def test_comm_and_logs_after_user_command(self, mock_client):
        cmd, _ = self._captured_popen_cmd(mock_client, command=["/path/to/runtime", "user-arg"])
        user_idx = cmd.index("user-arg")
        comm_idx = next(i for i, a in enumerate(cmd) if a.startswith("--comm="))
        logs_idx = next(i for i, a in enumerate(cmd) if a.startswith("--logs="))
        assert user_idx < comm_idx
        assert user_idx < logs_idx

    def test_schema_version_forwarded(self, mock_client):
        _, schema = self._captured_popen_cmd(
            mock_client, command=["/path/to/runtime"], schema_version="2026-06-16"
        )
        assert schema == "2026-06-16"

    def test_returns_execution_result(self, mock_client):
        ti = _make_ti()
        coordinator = _StubSubprocessCoordinator(command=["/bin/true"])

        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 99999
        comm_sock = MagicMock(spec=socket.socket)
        logs_sock = MagicMock(spec=socket.socket)

        with (
            patch("subprocess.Popen", return_value=mock_proc),
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {servers["comm"]: comm_sock, servers["logs"]: logs_sock},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers"),
            patch.object(ActivitySubprocess, "_on_child_started"),
            patch.object(ActivitySubprocess, "wait", return_value=0),
        ):
            result = coordinator.execute_task(
                what=ti,
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert isinstance(result, BaseCoordinator.ExecutionResult)
        assert result.exit_code == 0


class TestPopenActivitySubprocessStart:
    def _start_with_mocks(self, mock_client, *, command: list[str], schema_version=None):
        ti = _make_ti()
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 12345
        comm_sock = MagicMock(spec=socket.socket)
        logs_sock = MagicMock(spec=socket.socket)

        with (
            patch(
                "airflow.sdk.coordinators._subprocess.subprocess.Popen",
                return_value=mock_proc,
            ) as popen_mock,
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {servers["comm"]: comm_sock, servers["logs"]: logs_sock},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers"),
            patch.object(ActivitySubprocess, "_on_child_started"),
        ):
            proc = _PopenActivitySubprocess.start(
                what=ti,
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                command=command,
                subprocess_schema_version=schema_version,
                subprocess_logs_to_stdout=False,
            )
        return proc, popen_mock, comm_sock

    def test_stdin_is_comm_socket(self, mock_client):
        proc, _, comm_sock = self._start_with_mocks(mock_client, command=["/bin/true"])
        assert proc.stdin is comm_sock

    def test_pid_taken_from_popen(self, mock_client):
        proc, _, _ = self._start_with_mocks(mock_client, command=["/bin/true"])
        assert proc.pid == 12345

    def test_on_child_started_called(self, mock_client):
        ti = _make_ti()
        with (
            patch("airflow.sdk.coordinators._subprocess.subprocess.Popen") as popen_mock,
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {soc: MagicMock(spec=socket.socket) for soc in servers.values()},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers"),
            patch.object(ActivitySubprocess, "_on_child_started") as mock_on_started,
        ):
            popen_mock.return_value.pid = 12345
            _PopenActivitySubprocess.start(
                what=ti,
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                command=["/bin/true"],
                subprocess_logs_to_stdout=False,
            )

        mock_on_started.assert_called_once()
        kwargs = mock_on_started.call_args.kwargs
        assert kwargs["ti"] is ti
        assert kwargs["dag_rel_path"] == "bundle"

    @conf_vars({("logging", "logging_level"): "DEBUG"})
    def test_resolved_log_level_passed_to_subprocess_env(self, mock_client):
        """A language SDK runtime gets the resolved task log level via the environment at launch."""
        _, popen_mock, _ = self._start_with_mocks(mock_client, command=["/bin/true"])
        env = popen_mock.call_args.kwargs["env"]
        assert env["AIRFLOW__LOGGING__LOGGING_LEVEL"] == "DEBUG"

    @conf_vars({("logging", "namespace_levels"): "sqlalchemy=INFO, botocore=WARNING"})
    def test_namespace_levels_passed_to_subprocess_env(self, mock_client):
        """Per-logger levels are propagated verbatim for the runtime to parse."""
        _, popen_mock, _ = self._start_with_mocks(mock_client, command=["/bin/true"])
        env = popen_mock.call_args.kwargs["env"]
        assert env["AIRFLOW__LOGGING__NAMESPACE_LEVELS"] == "sqlalchemy=INFO, botocore=WARNING"

    @conf_vars({("logging", "namespace_levels"): ""})
    def test_namespace_levels_omitted_when_unset(self, mock_client):
        """An empty value has no pairs to parse, so the variable is left out."""
        _, popen_mock, _ = self._start_with_mocks(mock_client, command=["/bin/true"])
        env = popen_mock.call_args.kwargs["env"]
        assert env["AIRFLOW__LOGGING__NAMESPACE_LEVELS"] == ""

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            pytest.param(
                {("api", "base_url"): None},
                {
                    "AIRFLOW__API__BASE_URL": "/",
                    "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS": "30",
                    "AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE": "False",
                    "AIRFLOW__TRIGGERER__QUEUES_ENABLED": "False",
                    "AIRFLOW__CORE__DEFAULT_TASK_RETRIES": "0",
                    "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY": "300",
                },
                id="defaults",
            ),
            pytest.param(
                {
                    ("api", "base_url"): "https://airflow.example.com/sub/",
                    ("operators", "default_deferrable"): "true",
                    ("triggerer", "queues_enabled"): "1",
                    ("state_store", "default_retention_days"): "7",
                    ("core", "default_task_retries"): "3",
                    ("core", "default_task_retry_delay"): "45",
                },
                {
                    "AIRFLOW__API__BASE_URL": "https://airflow.example.com/sub/",
                    "AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE": "True",
                    "AIRFLOW__TRIGGERER__QUEUES_ENABLED": "True",
                    "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS": "7",
                    "AIRFLOW__CORE__DEFAULT_TASK_RETRIES": "3",
                    "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY": "45",
                },
                id="set",
            ),
        ],
    )
    def test_resolved_options_passed_to_subprocess_env(self, mock_client, config, expected):
        """The runtime gets the options as Python reads them, and each boolean as True or False."""
        with conf_vars(config):
            _, popen_mock, _ = self._start_with_mocks(mock_client, command=["/bin/true"])
        env = popen_mock.call_args.kwargs["env"]
        assert {key: env[key] for key in expected} == expected

    def test_register_pipe_readers_called_with_four_sockets(self, mock_client):
        """Both socketpair read-ends and both TCP sockets must be registered, with a data kwarg."""
        with (
            patch("airflow.sdk.coordinators._subprocess.subprocess.Popen") as popen_mock,
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {soc: MagicMock(spec=socket.socket) for soc in servers.values()},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers") as mock_register,
            patch.object(ActivitySubprocess, "_on_child_started"),
        ):
            popen_mock.return_value.pid = 12345
            _PopenActivitySubprocess.start(
                what=_make_ti(),
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                command=["/bin/true"],
                subprocess_logs_to_stdout=False,
            )
        assert mock_register.mock_calls == [call(ANY, ANY, ANY, ANY, data=ANY)]


class TestPopenActivitySubprocessSetTaskStateStore:
    @pytest.mark.parametrize(
        ("limit", "value", "warns"),
        [
            # json.dumps gives '{"a": "\\u00e9"}', 15 bytes; Go's encoding/json gives 11.
            pytest.param("14", {"a": "é"}, True, id="over-limit"),
            pytest.param("15", {"a": "é"}, False, id="at-limit"),
            pytest.param("0", {"a": "é"}, False, id="limit-disabled"),
        ],
    )
    def test_warns_when_value_exceeds_max_value_storage_bytes(self, limit, value, warns):
        client = MagicMock(spec=Client)
        process_log = MagicMock()
        proc = _PopenActivitySubprocess(
            process_log=process_log,
            id=uuid7(),
            pid=12345,
            stdin=MagicMock(),
            process=MagicMock(),
            client=client,
            comm_server=MagicMock(spec=socket.socket),
            logs_server=MagicMock(spec=socket.socket),
        )
        msg = SetTaskStateStore(ti_id=proc.id, key="k", value=value, expires_at=None)

        with (
            conf_vars({("state_store", "max_value_storage_bytes"): limit}),
            patch.object(_PopenActivitySubprocess, "send_msg", autospec=True),
        ):
            proc._handle_request(msg, log=MagicMock(), req_id=1)

        client.task_state_store.set.assert_called_once_with(proc.id, "k", value, expires_at=None)
        if warns:
            process_log.warning.assert_called_once_with(
                "Task store value exceeds configured max_value_storage_bytes",
                key="k",
                max_value_storage_bytes=14,
            )
        else:
            process_log.warning.assert_not_called()


# This script connects back to the supervisor the way a language SDK runtime does, then waits for
# StartupDetails. It exits with code 0 as soon as the supervisor sends anything or closes the
# connection. It exits with code 3 if 10 seconds pass and neither has happened.
_RUNTIME_AWAITING_STARTUP = """
import socket
import sys

def connect(flag):
    host, _, port = next(arg for arg in sys.argv if arg.startswith(flag)).split("=", 1)[1].rpartition(":")
    return socket.create_connection((host, int(port)))

comm = connect("--comm=")
logs = connect("--logs=")
comm.settimeout(10)
try:
    comm.recv(1)
except TimeoutError:
    sys.exit(3)
"""


class TestPopenActivitySubprocessClearXComs:
    @pytest.mark.parametrize(
        ("map_index", "query"),
        [
            pytest.param(-1, "", id="unmapped"),
            pytest.param(0, "map_index=0", id="map-index-0"),
            pytest.param(2, "map_index=2", id="map-index-2"),
        ],
    )
    @pytest.mark.log_level(logging.DEBUG)
    @patch.object(
        SidecarClient,
        "call",
        autospec=True,
        side_effect=lambda client, call, finish: finish(
            ArgBindingsResult.model_validate(
                {"bindings": [{"name": "country", "kind": "literal", "value": "uk"}]}
            )
        ),
    )
    @patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess.subprocess.Popen", autospec=True)
    def test_deletes_listed_xcoms_before_the_runtime_gets_the_task(
        self,
        mock_popen,
        mock_accept,
        mock_register,
        mock_sidecar_call,
        make_ti_context_dict,
        captured_logs,
        map_index,
        query,
    ):
        ti = _make_ti(map_index=map_index)
        ti_context = {
            **make_ti_context_dict(),
            "xcom_keys_to_clear": ["return_value", "skipmixin_key"],
            "start_date": "2024-12-01T00:30:00Z",
            "arg_bindings": [{"name": "country", "kind": "literal", "value": "uk"}],
        }
        events: list = []

        def logged_keys() -> list[tuple[str, str, str]]:
            return [
                (log["logger"], log["level"], log["key"])
                for log in captured_logs
                if log.get("event") == "Clearing XCom with key"
            ]

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            events.append((request.method, request.url.path, request.url.query.decode(), logged_keys()))
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=ti_context)
            return httpx2.Response(200, json={})

        def record_frame(frame: bytearray) -> None:
            body = msgspec.msgpack.decode(frame[4:])[1]
            events.append((body["type"], TIRunContext.model_validate(body["ti_context"])))

        comm_sock = MagicMock(spec=socket.socket)
        comm_sock.sendall.side_effect = record_frame
        mock_popen.return_value.pid = 12345
        mock_accept.side_effect = lambda servers, drains, proc, **kw: (
            {servers["comm"]: comm_sock, servers["logs"]: MagicMock(spec=socket.socket)},
            {soc: b"" for soc in drains.values()},
        )

        _PopenActivitySubprocess.start(
            what=ti,
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            command=["/bin/true"],
            subprocess_logs_to_stdout=False,
        )

        first = ("task", "debug", "return_value")
        second = ("task", "debug", "skipmixin_key")
        assert events == [
            ("PATCH", f"/task-instances/{ti.id}/run", "", []),
            ("DELETE", "/xcoms/tutorial_dag/run_1/task_1/return_value", query, [first]),
            ("DELETE", "/xcoms/tutorial_dag/run_1/task_1/skipmixin_key", query, [first, second]),
            ("StartupDetails", TIRunContext.model_validate({**ti_context, "xcom_keys_to_clear": []})),
        ]

    @pytest.mark.parametrize(
        ("delete_error", "should_retry", "state", "error_text"),
        [
            pytest.param("forbidden", True, "up_for_retry", "Forbidden", id="forbidden-retry"),
            pytest.param("forbidden", False, "failed", "Forbidden", id="forbidden-no-retry"),
            pytest.param("unreachable", True, "up_for_retry", "Connection refused", id="unreachable-retry"),
        ],
    )
    # The patch turns off the API client's retry policy, so the case where the API server is
    # unreachable fails at once instead of after the client's retries and their waits.
    @patch.object(Client, "_request_with_retry", Client._request_without_retry)
    @patch.object(ActivitySubprocess, "send_msg", autospec=True)
    def test_fails_the_try_without_starting_the_task_when_an_xcom_cannot_be_deleted(
        self,
        mock_send_msg,
        make_ti_context_dict,
        captured_logs,
        time_machine,
        delete_error,
        should_retry,
        state,
        error_text,
    ):
        time_machine.move_to(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), tick=False)
        ti = _make_ti()
        ti_context = {
            **make_ti_context_dict(),
            "xcom_keys_to_clear": ["return_value", "skipmixin_key", "summary"],
            "should_retry": should_retry,
        }
        requests: list[tuple[str, str]] = []
        reports: list[tuple[str, str, str]] = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append((request.method, request.url.path))
            if request.url.path.endswith("/run"):
                return httpx2.Response(200, json=ti_context)
            if request.method == "DELETE":
                if not request.url.path.endswith("/skipmixin_key"):
                    return httpx2.Response(200, json={})
                if delete_error == "unreachable":
                    raise httpx2.ConnectError("Connection refused", request=request)
                return httpx2.Response(403, json={"detail": "Forbidden"})
            report = json.loads(request.content)
            reports.append((report["state"], report["end_date"], report["retry_reason"]))
            return httpx2.Response(204)

        proc = _PopenActivitySubprocess.start(
            what=ti,
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            command=[sys.executable, "-c", _RUNTIME_AWAITING_STARTUP],
            subprocess_logs_to_stdout=False,
        )

        assert proc.wait() == -signal.SIGKILL
        mock_send_msg.assert_not_called()
        assert requests == [
            ("PATCH", f"/task-instances/{ti.id}/run"),
            ("DELETE", "/xcoms/tutorial_dag/run_1/task_1/return_value"),
            ("DELETE", "/xcoms/tutorial_dag/run_1/task_1/skipmixin_key"),
            ("PATCH", f"/task-instances/{ti.id}/state"),
        ]
        assert reports == [
            (state, "2026-01-02T03:04:05Z", f"Failed to clear XCom 'skipmixin_key': {error_text}"),
        ]
        assert proc.final_state == state
        assert {
            "event": "Failed to clear XCom; not running the task",
            "key": "skipmixin_key",
            "level": "error",
            "logger": "task",
            "timestamp": ANY,
            "exc_info": ANY,
            "loc": ANY,
        } in captured_logs


_RUNTIME_SPAWNING_A_CHILD = """
import socket
import subprocess
import sys

def connect(flag):
    host, _, port = next(arg for arg in sys.argv if arg.startswith(flag)).split("=", 1)[1].rpartition(":")
    return socket.create_connection((host, int(port)))

comm = connect("--comm=")
logs = connect("--logs=")
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
with open(sys.argv[1], "w") as handle:
    handle.write(str(child.pid))
comm.settimeout(30)
try:
    comm.recv(1)
except TimeoutError:
    sys.exit(3)
"""


_RUNTIME_SPAWNING_A_CHILD_THEN_DYING = """
import subprocess
import sys

child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
with open(sys.argv[1], "w") as handle:
    handle.write(str(child.pid))
sys.exit(1)
"""


def _wait_until_gone(pid: int, timeout: float = 10.0) -> bool:
    """Return whether *pid* has stopped running, treating a not-yet-reaped zombie as gone."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            if psutil.Process(pid).status() == psutil.STATUS_ZOMBIE:
                return True
        except psutil.NoSuchProcess:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


class TestPopenActivitySubprocessProcessGroup:
    """A language SDK runtime runs in its own process group so a stop reaches what it spawned."""

    def test_popen_asks_for_a_new_process_group(self, mock_client):
        mock_proc = MagicMock(spec=subprocess.Popen)
        mock_proc.pid = 12345
        with (
            patch(
                "airflow.sdk.coordinators._subprocess.subprocess.Popen", return_value=mock_proc
            ) as popen_mock,
            patch(
                "airflow.sdk.coordinators._subprocess._accept_connections",
                side_effect=lambda servers, drains, proc, **kw: (
                    {soc: MagicMock(spec=socket.socket) for soc in servers.values()},
                    {soc: b"" for soc in drains.values()},
                ),
            ),
            patch.object(ActivitySubprocess, "_register_pipe_readers"),
            patch.object(ActivitySubprocess, "_on_child_started"),
        ):
            proc = _PopenActivitySubprocess.start(
                what=_make_ti(),
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=mock_client,
                command=["/bin/true"],
                subprocess_logs_to_stdout=False,
            )

        assert popen_mock.call_args.kwargs["process_group"] == 0
        assert proc._new_process_group is True

    def test_a_runtime_that_dies_before_connecting_does_not_leave_its_child(self, tmp_path):
        """The runtime is reaped before start() fails, so its group is swept by the leader's pid."""
        pid_file = tmp_path / "child.pid"
        with pytest.raises(TaskLaunchError, match="before connecting"):
            _PopenActivitySubprocess.start(
                what=_make_ti(),
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=MagicMock(),
                command=[
                    sys.executable,
                    "-c",
                    _RUNTIME_SPAWNING_A_CHILD_THEN_DYING,
                    str(pid_file),
                ],
                subprocess_logs_to_stdout=False,
            )

        spawned_pid = int(pid_file.read_text())
        try:
            assert _wait_until_gone(spawned_pid), "the process the runtime spawned outlived the failure"
        finally:
            with contextlib.suppress(OSError):
                os.kill(spawned_pid, signal.SIGKILL)

    def test_stopping_the_task_also_stops_what_the_runtime_spawned(self, tmp_path):
        """Regression for #75533: SIGTERM reaches the CLI the task started, not only the runtime."""
        pid_file = tmp_path / "child.pid"
        with patch.object(ActivitySubprocess, "_on_child_started"):
            proc = _PopenActivitySubprocess.start(
                what=_make_ti(),
                dag_rel_path="bundle",
                bundle_info=FAKE_BUNDLE,
                client=MagicMock(),
                command=[sys.executable, "-c", _RUNTIME_SPAWNING_A_CHILD, str(pid_file)],
                subprocess_logs_to_stdout=False,
            )

        deadline = time.monotonic() + 10.0
        while not (reported := pid_file.read_text().strip() if pid_file.exists() else ""):
            assert time.monotonic() < deadline, "the runtime did not report the pid it spawned"
            time.sleep(0.05)
        spawned_pid = int(reported)

        try:
            proc.kill(signal.SIGTERM, force=True, escalation_delay=5.0)
            assert _wait_until_gone(proc.pid), "the runtime outlived the stop"
            assert _wait_until_gone(spawned_pid), "the process the task spawned outlived the stop"
        finally:
            with contextlib.suppress(OSError):
                os.kill(spawned_pid, signal.SIGKILL)


class TestPopenActivitySubprocessExecutionTimeout:
    @pytest.mark.parametrize(
        ("execution_timeout", "worker_default", "elapsed", "sent", "killed"),
        [
            pytest.param(30.0, None, 35, 30.0, True, id="with-timeout"),
            pytest.param(None, None, 35, None, False, id="without-timeout"),
            pytest.param(0.0, None, 35, 0.0, False, id="zero-means-no-timeout"),
            pytest.param(-30.0, None, 3, -30.0, False, id="negative-keeps-grace-period"),
            pytest.param(-30.0, None, 6, -30.0, True, id="negative-has-elapsed"),
            pytest.param(None, 10.0, 14, 10.0, False, id="worker-default-keeps-grace-period"),
            pytest.param(None, 10.0, 16, 10.0, True, id="worker-default-has-elapsed"),
            pytest.param(30.0, 10.0, 16, 30.0, False, id="run-context-over-worker-default"),
            pytest.param(0.0, 10.0, 35, 0.0, False, id="zero-does-not-fall-back"),
        ],
    )
    @patch("airflow.sdk.execution_time.supervisor.KILLED_TASK_CLEANUP_TIME", 5.0)
    @patch("airflow.sdk.execution_time.supervisor.WatchedSubprocess.kill", autospec=True)
    @patch.object(_PopenActivitySubprocess, "send_msg", autospec=True)
    @patch("time.monotonic", autospec=True, return_value=1.0)
    def test_arms_execution_timeout_from_run_context(
        self,
        mock_monotonic,
        mock_send_msg,
        mock_kill,
        execution_timeout,
        worker_default,
        elapsed,
        sent,
        killed,
    ):
        client = MagicMock()
        client.task_instances.start.return_value = TIRunContext.model_construct(
            should_retry=False, execution_timeout=execution_timeout, xcom_keys_to_clear=[]
        )
        proc = _PopenActivitySubprocess(
            process_log=MagicMock(),
            id=uuid7(),
            pid=12345,
            stdin=MagicMock(spec=socket.socket),
            process=MagicMock(),
            client=client,
            comm_server=MagicMock(spec=socket.socket),
            logs_server=MagicMock(spec=socket.socket),
            default_execution_timeout=worker_default,
        )

        proc._on_child_started(
            ti=_make_ti(),
            dag_rel_path="d.py",
            bundle_info=BundleInfo(name="my-bundle", version=None),
            sentry_integration="",
        )

        startup = mock_send_msg.call_args.args[1]
        assert startup.ti_context.execution_timeout == sent
        mock_monotonic.return_value += elapsed
        proc._handle_execution_timeout_if_needed()
        assert mock_kill.called is killed


class TestPopenActivitySubprocessParams:
    @pytest.fixture
    def proc(self):
        proc = _PopenActivitySubprocess(
            process_log=structlog.get_logger(logger_name="task"),
            id=uuid7(),
            pid=12345,
            stdin=MagicMock(spec=socket.socket),
            process=MagicMock(spec=ProcessTracker),
            client=MagicMock(spec=Client),
            comm_server=MagicMock(spec=socket.socket),
            logs_server=MagicMock(spec=socket.socket),
        )
        yield proc
        proc.selector.close()

    @staticmethod
    def _context(make_ti_context, params, conf=None, **kwargs):
        return make_ti_context(conf=conf, **kwargs).model_copy(update={"params": params})

    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    def test_sends_the_runtime_the_resolved_params(self, proc, make_ti_context):
        ti_context = self._context(
            make_ti_context,
            {
                "region": TaskParam(value="us", json_schema={"enum": ["us", "eu"]}),
                "owner": TaskParam(required=True, json_schema={"type": "string"}),
            },
            conf={"owner": "jason", "region": "eu"},
        )

        prepared = proc._prepare_ti_context(_make_ti(), ti_context)

        assert prepared is not None
        assert {name: param.value for name, param in prepared.params.items()} == {
            "region": "eu",
            "owner": "jason",
        }
        assert not any(param.required for param in prepared.params.values())
        assert ti_context.params["owner"].required is True

    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess.subprocess.Popen", autospec=True)
    def test_startup_details_carry_the_resolved_params(
        self, mock_popen, mock_accept, mock_register, make_ti_context_dict
    ):
        ti = _make_ti()
        ti_context = {
            **make_ti_context_dict(conf={"owner": "jason"}),
            "params": {
                "owner": {"required": True, "json_schema": {"type": "string"}, "source": "dag"},
                "days": {"value": 7, "json_schema": {"type": "integer"}, "source": "task"},
            },
        }
        sent: list[dict] = []
        comm_sock = MagicMock(spec=socket.socket)
        comm_sock.sendall.side_effect = lambda frame: sent.append(msgspec.msgpack.decode(frame[4:])[1])
        mock_popen.return_value.pid = 12345
        mock_accept.side_effect = lambda servers, drains, proc, **kw: (
            {servers["comm"]: comm_sock, servers["logs"]: MagicMock(spec=socket.socket)},
            {soc: b"" for soc in drains.values()},
        )

        _PopenActivitySubprocess.start(
            what=ti,
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(
                transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=ti_context))
            ),
            command=["/bin/true"],
            subprocess_logs_to_stdout=False,
        )

        [startup] = [body for body in sent if body["type"] == "StartupDetails"]
        assert startup["ti_context"]["params"] == {
            "owner": {
                "value": "jason",
                "required": False,
                "description": None,
                "json_schema": {"type": "string"},
                "source": "dag",
            },
            "days": {
                "value": 7,
                "required": False,
                "description": None,
                "json_schema": {"type": "integer"},
                "source": "task",
            },
        }

    def test_leaves_a_context_without_params_alone(self, proc, make_ti_context):
        prepared = proc._prepare_ti_context(_make_ti(), make_ti_context())

        assert prepared is not None
        assert prepared.params is None

    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [
            pytest.param(True, RetryTask, id="retry"),
            pytest.param(False, TaskState, id="failed"),
        ],
    )
    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(_PopenActivitySubprocess, "_delete_xcom", autospec=True)
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_invalid_params_fail_the_try_before_anything_is_cleared(
        self, mock_kill, mock_delete_xcom, proc, make_ti_context, should_retry, report
    ):
        ti_context = self._context(
            make_ti_context,
            {"limit": TaskParam(value=5, json_schema={"type": "integer"})},
            conf={"limit": "many"},
            should_retry=should_retry,
        ).model_copy(update={"xcom_keys_to_clear": ["return_value"]})

        prepared = proc._prepare_ti_context(_make_ti(), ti_context)

        assert prepared is None
        mock_delete_xcom.assert_not_called()
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == "Invalid params: param 'limit' failed 'type'"
        if report is TaskState:
            assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED

    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [
            pytest.param(True, RetryTask, id="retry"),
            pytest.param(False, TaskState, id="failed"),
        ],
    )
    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_an_invalid_param_schema_fails_the_try(
        self, mock_kill, proc, make_ti_context, should_retry, report
    ):
        ti_context = self._context(
            make_ti_context,
            {"count": TaskParam(required=True, json_schema={"type": "int"})},
            conf={"count": 1},
            should_retry=should_retry,
        )

        prepared = proc._prepare_ti_context(_make_ti(), ti_context)

        assert prepared is None
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason.startswith(
            "Invalid params: param 'count' has an invalid schema: "
        )
        if report is TaskState:
            assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED

    @pytest.mark.parametrize(
        ("param", "conf"),
        [
            pytest.param(
                TaskParam(required=True), {"credential": "synthetic\\secret"}, id="conf-with-backslash"
            ),
            pytest.param(TaskParam(required=True), {"credential": "synthetic secret " * 10}, id="long-conf"),
            pytest.param(TaskParam(value="synthetic\\secret"), None, id="invalid-default"),
        ],
    )
    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_the_failure_reason_leaves_out_the_value(self, mock_kill, proc, make_ti_context, param, conf):
        """The secrets masker cannot catch every form jsonschema quotes a value in, so it is left out."""
        schema = {"type": "string", "format": "password", "minLength": 500}
        ti_context = self._context(
            make_ti_context, {"credential": param.model_copy(update={"json_schema": schema})}, conf=conf
        )

        assert proc._prepare_ti_context(_make_ti(), ti_context) is None

        reason = proc._pending_terminal_state_msg.retry_reason
        assert reason == "Invalid params: param 'credential' failed 'minLength'"

    @pytest.mark.parametrize(
        "ref",
        [
            pytest.param("#/$defs/missing", id="missing-pointer"),
            pytest.param("#missing", id="missing-anchor"),
        ],
    )
    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_param_whose_schema_cannot_be_resolved_fails_the_try(
        self, mock_kill, proc, make_ti_context, ref
    ):
        ti_context = self._context(
            make_ti_context, {"region": TaskParam(value="us", json_schema={"$ref": ref})}
        )

        assert proc._prepare_ti_context(_make_ti(), ti_context) is None

        mock_kill.assert_called_once_with(proc, signal.SIGKILL)
        reason = proc._pending_terminal_state_msg.retry_reason
        assert reason == "Invalid params: param 'region' has a $ref that cannot be resolved"

    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    def test_a_stub_without_params_still_gets_the_conf(self, proc, make_ti_context):
        ti_context = self._context(make_ti_context, {}, conf={"region": "eu"})

        prepared = proc._prepare_ti_context(_make_ti(), ti_context)

        assert prepared is not None
        assert {name: param.value for name, param in prepared.params.items()} == {"region": "eu"}

    @conf_vars({("core", "dag_run_conf_overrides_params"): "True"})
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_runtime_on_an_older_schema_skips_params(self, mock_kill, proc, make_ti_context):
        """A runtime that never reads params runs as it did before they were sent."""
        proc._subprocess_schema_version = "2026-10-30"
        params = {"owner": TaskParam(required=True, json_schema={"type": "string"})}

        prepared = proc._prepare_ti_context(_make_ti(), self._context(make_ti_context, params))

        assert prepared is not None
        assert prepared.params == params
        mock_kill.assert_not_called()


class _RefXCom(BaseXCom):
    """Keeps values in ``stored``, and a reference to each in the XCom row."""

    stored: ClassVar[dict[str, Any]] = {}
    purged: ClassVar[list[Any]] = []

    @classmethod
    def store_value(cls, coordinate, key, value):
        ref = f"ref://{coordinate.task_id}/{coordinate.ti_id}/{key}"
        cls.stored[ref] = value
        return ref

    @classmethod
    def load_value(cls, stored):
        if isinstance(stored, str) and stored.startswith("ref://"):
            return cls.stored[stored]
        return super().load_value(stored)

    @classmethod
    def purge(cls, xcom, *args):
        cls.purged.append(xcom.value)


class _FailingPurgeXCom(_RefXCom):
    @classmethod
    def purge(cls, xcom, *args):
        raise PermissionError("purge refused")


class _PurgeOnlyXCom(BaseXCom):
    @classmethod
    def purge(cls, xcom, *args):
        pass


class _LegacyXCom(BaseXCom):
    @staticmethod
    def serialize_value(value, *, key=None, task_id=None, dag_id=None, run_id=None, map_index=None):
        return f"legacy:{value}"


class _ProbeError(SidecarCallError):
    pass


class _ProbeReply(BaseModel):
    value: int = 0


class _ProbeBaseCall(SidecarCall[_ProbeReply]):
    """A call that is not an XCom call, with a code of its own for the failures it fails a request with."""

    error_type: ClassVar[type[SidecarCallError]] = _ProbeError
    error_code: ClassVar[ErrorType] = ErrorType.API_SERVER_ERROR


class _ProbeCall(_ProbeBaseCall):
    seconds: float | None = None
    type: Literal["ProbeCall"] = "ProbeCall"

    def get_timeout(self) -> float | None:
        return self.seconds


def _answer_in_test_process(xcom: type[BaseXCom], call: Any) -> Any:
    """Run ``call`` with ``xcom``, and return what the Python sidecar would pass to the call's ``finish``."""
    outcome = answer_call(build_task_sidecar_app().handlers[type(call)], call, SidecarContext(xcom=xcom))
    return read_reply(call, outcome) if isinstance(outcome, SidecarCallDone) else outcome


@attrs.define
class _InProcessXComBackend:
    """Runs XCom backend calls in the test process, the way the Python sidecar runs them."""

    xcom: type[BaseXCom]
    calls: list[SidecarCall[Any]] = attrs.field(factory=list)

    def call(self, call, finish):
        self.calls.append(call)
        finish(_answer_in_test_process(self.xcom, call))

    def has_pending(self, call_type):
        return False

    def cancel_all(self, call_type, failure):
        pass

    def check_deadlines(self):
        pass

    def cancel(self, call, failure):
        pass

    def close(self):
        pass

    def service(self, max_wait_time):
        pass


@attrs.define
class _DeferredXComBackend:
    """Holds every call until the test answers it, the way the Python sidecar runs one call at a time."""

    xcom: type[BaseXCom]
    calls: list[tuple[SidecarCall[Any], Callable[[Any], None]]] = attrs.field(factory=list)

    def call(self, call, finish):
        self.calls.append((call, finish))

    def has_pending(self, call_type):
        return any(isinstance(call, call_type) for call, _ in self.calls)

    def answer_next(self) -> None:
        """Answer the oldest call that is still waiting."""
        call, finish = self.calls.pop(0)
        finish(_answer_in_test_process(self.xcom, call))

    def check_deadlines(self):
        pass

    def fail_all(self, error: str) -> None:
        """Fail every call that is still waiting, as the Python sidecar client does when it closes."""
        calls, self.calls = self.calls, []
        for _, finish in calls:
            finish(SidecarCallFailed(error=error))

    def cancel(self, call, failure):
        for waiting in self.calls:
            if waiting[0] is call:
                self.calls.remove(waiting)
                waiting[1](failure)
                return

    def close(self):
        self.fail_all("The Python sidecar was stopped")

    def service(self, max_wait_time):
        """Answer the oldest call, as the sidecar would while the supervisor services it alone."""
        if self.calls:
            self.answer_next()


@attrs.define
class _FakeApi:
    """Records Execution API requests, and answers each with ``responses`` by method and path."""

    responses: dict[tuple[str, str], tuple[int, Any]] = attrs.field(factory=dict)
    requests: list[tuple[str, str, Any]] = attrs.field(factory=list)
    queries: list[str] = attrs.field(factory=list)
    api_version: str | None = None

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content) if request.content else None
        self.requests.append((request.method, request.url.path, body))
        self.queries.append(request.url.query.decode())
        status, content = self.responses.get((request.method, request.url.path), (200, {}))
        # json=None would send an empty body, but a null XCom item is the body "null".
        headers = {"content-type": "application/json"}
        if self.api_version is not None:
            headers["Airflow-API-Version"] = self.api_version
        return httpx2.Response(status, content=json.dumps(content), headers=headers)


def _sent_body(proc: _PopenActivitySubprocess) -> Any:
    frame = cast("MagicMock", proc.stdin).sendall.call_args.args[0]
    return msgspec.msgpack.decode(frame[4:])[1]


def _sent_error(proc: _PopenActivitySubprocess) -> Any:
    """The error of the frame most recently sent to the runtime."""
    frame = cast("MagicMock", proc.stdin).sendall.call_args.args[0]
    return msgspec.msgpack.decode(frame[4:])[2]


_XCOM_PATH = "/xcoms/tutorial_dag/run_1/task_1/summary"
_MAP_INDEX_UNRESOLVED_API_VERSION = "2026-10-30"


_STORED_SUMMARY = {("GET", _XCOM_PATH): (200, {"key": "summary", "value": "ref://task_1/None/summary"})}
_SERVER_STOP = {"_terminal_state": SERVER_TERMINATED, "_exit_code": -signal.SIGTERM}
_STOPPED_BEFORE_ANSWER = "The task was stopped before the Python sidecar answered"


def _stop_the_task(stop: dict[str, Any]) -> Callable[[_PopenActivitySubprocess], None]:
    """Return a heartbeat that sets ``stop`` on the supervisor, as a real one does when it stops the task."""

    def heartbeat(supervisor: _PopenActivitySubprocess) -> None:
        for name, value in stop.items():
            setattr(supervisor, name, value)

    return heartbeat


class TestPopenActivitySubprocessXComBackend:
    @pytest.fixture(autouse=True)
    def _clear_ref_xcom(self):
        yield
        _RefXCom.stored.clear()
        _RefXCom.purged.clear()

    @pytest.fixture
    def make_proc(self, monkeypatch):
        procs: list[_PopenActivitySubprocess] = []

        def make(
            xcom: type[BaseXCom], api: _FakeApi, ti: TaskInstance | None = None
        ) -> _PopenActivitySubprocess:
            monkeypatch.setattr("airflow.sdk.execution_time.xcom.XCom", xcom)
            ti = ti or _make_ti()
            process = MagicMock(spec=ProcessTracker)
            process.pid = 12345
            proc = _PopenActivitySubprocess(
                id=ti.id,
                pid=12345,
                process=process,
                process_log=structlog.get_logger(logger_name="task"),
                stdin=MagicMock(spec=socket.socket),
                client=make_client(transport=httpx2.MockTransport(api)),
                comm_server=MagicMock(spec=socket.socket),
                logs_server=MagicMock(spec=socket.socket),
            )
            proc.ti = ti  # type: ignore[assignment]
            proc._open_sockets[proc.stdin] = "requests"
            proc._sidecar_client = _InProcessXComBackend(xcom)  # type: ignore[assignment]
            procs.append(proc)
            return proc

        yield make
        for proc in procs:
            proc.selector.close()

    @pytest.mark.parametrize(
        ("task_id", "map_index", "is_own"),
        [
            pytest.param("task_1", None, True, id="own"),
            pytest.param("task_1", 0, False, id="other-map-index"),
            pytest.param("other", None, False, id="other-task"),
        ],
    )
    def test_set_xcom_stores_the_value_through_the_backend(self, make_proc, task_id, map_index, is_own):
        api = _FakeApi()
        proc = make_proc(_RefXCom, api)
        msg = SetXCom(
            key="summary",
            value={"orders": 12},
            dag_id="tutorial_dag",
            run_id="run_1",
            task_id=task_id,
            map_index=map_index,
        )

        proc._handle_request(msg, log, 1)

        ref = f"ref://{task_id}/{proc.ti.id if is_own else None}/summary"
        assert api.requests == [("POST", f"/xcoms/tutorial_dag/run_1/{task_id}/summary", ref)]
        assert _RefXCom.stored == {ref: {"orders": 12}}

    @pytest.mark.parametrize(
        ("xcom", "key"),
        [
            pytest.param(BaseXCom, "summary", id="default-backend"),
            pytest.param(_RefXCom, "skipmixin_key", id="skipmixin-key"),
            pytest.param(_RefXCom, "_link_TriggerDagRunLink", id="extra-link-key"),
        ],
    )
    def test_set_xcom_sends_the_value_as_it_is(self, make_proc, xcom, key):
        api = _FakeApi()
        proc = make_proc(xcom, api)
        value = {"skipped": ["load"]}

        proc._handle_request(
            SetXCom(key=key, value=value, dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert api.requests == [("POST", f"/xcoms/tutorial_dag/run_1/task_1/{key}", value)]
        assert proc._sidecar_client.calls == []

    def test_set_xcom_sends_the_null_a_mapped_instance_returns(self, make_proc):
        api = _FakeApi()
        proc = make_proc(BaseXCom, api, ti=_make_ti(map_index=1))

        proc._handle_request(
            SetXCom(
                key="return_value",
                value=None,
                dag_id="tutorial_dag",
                run_id="run_1",
                task_id="task_1",
                map_index=1,
            ),
            log,
            1,
        )

        assert api.requests == [("POST", "/xcoms/tutorial_dag/run_1/task_1/return_value", None)]
        assert api.queries == ["map_index=1"]

    def test_set_xcom_fails_when_the_backend_cannot_be_given_the_value(self, make_proc):
        """Sending it to the API server instead would put the payload in the database."""
        api = _FakeApi()
        proc = make_proc(_RefXCom, api)
        value = {"__classname__": "not.importable.Thing", "__version__": 1, "__data__": {}}

        proc._handle_request(
            SetXCom(key="summary", value=value, dag_id="tutorial_dag", run_id="run_1", task_id="task_1"),
            log,
            1,
        )

        assert api.requests == []
        assert _RefXCom.stored == {}
        error = _sent_error(proc)
        assert error["error"] == ErrorType.XCOM_BACKEND_ERROR.value
        assert error["detail"]["exception_type"] == "XComBackendError"
        assert "not.importable.Thing" in error["detail"]["message"]

    def test_set_xcom_reports_an_api_rejection_as_an_api_server_error(self, make_proc):
        """The backend has stored the value, so the failure is the API server's."""
        api = _FakeApi({("POST", _XCOM_PATH): (422, {"detail": "rejected"})})
        proc = make_proc(_RefXCom, api)

        proc._handle_request(
            SetXCom(key="summary", value=1, dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        error = _sent_error(proc)
        assert error["error"] == ErrorType.API_SERVER_ERROR.value
        assert error["detail"]["status_code"] == 422
        assert error["detail"]["detail"] == {"detail": "rejected"}

    def test_set_xcom_rejects_a_loop_task_when_the_backend_cannot_tell_iterations_apart(self, make_proc):
        api = _FakeApi()
        proc = make_proc(
            _LegacyXCom, api, ti=_make_ti().model_copy(update={"region_id": uuid7(), "region_index": 0})
        )

        proc._handle_request(
            SetXCom(key="summary", value=1, dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert api.requests == []
        error = _sent_error(proc)
        assert error["error"] == ErrorType.XCOM_BACKEND_ERROR.value
        assert "uses a loop" in error["detail"]["message"]

    def test_set_xcom_stores_a_mapped_task_through_a_backend_that_cannot_tell_iterations_apart(
        self, make_proc
    ):
        api = _FakeApi()
        ti = _make_ti(map_index=0).model_copy(update={"region_id": uuid7(), "region_index": 0})
        proc = make_proc(_LegacyXCom, api, ti=ti)

        proc._handle_request(
            SetXCom(
                key="summary",
                value=1,
                dag_id="tutorial_dag",
                run_id="run_1",
                task_id="task_1",
                map_index=0,
            ),
            log,
            1,
        )

        assert api.requests == [("POST", _XCOM_PATH, "legacy:1")]

    @pytest.mark.parametrize(
        ("xcom", "response", "expected"),
        [
            pytest.param(
                _RefXCom,
                (200, {"key": "summary", "value": "ref://task_1/None/summary"}),
                serialize((12, 3402.0)),
                id="loaded",
            ),
            pytest.param(
                BaseXCom,
                (200, {"key": "summary", "value": "ref://task_1/None/summary"}),
                "ref://task_1/None/summary",
                id="default-backend",
            ),
        ],
    )
    def test_get_xcom_loads_the_value_through_the_backend(self, make_proc, xcom, response, expected):
        _RefXCom.stored["ref://task_1/None/summary"] = (12, 3402.0)
        proc = make_proc(xcom, _FakeApi({("GET", _XCOM_PATH): response}))

        proc._handle_request(
            GetXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert _sent_body(proc).get("value") == expected

    def test_get_xcom_missing_reads_the_slice_and_sends_none(self, make_proc):
        """With no map index, a missing value is looked for in the slice too, as a mapped task's values."""
        api = _FakeApi(
            {("GET", _XCOM_PATH): (404, {"detail": "not found"}), ("GET", f"{_XCOM_PATH}/slice"): (200, [])},
            api_version=_MAP_INDEX_UNRESOLVED_API_VERSION,
        )
        proc = make_proc(_RefXCom, api)
        proc._handle_request(
            GetXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )
        assert [(method, path) for method, path, _ in api.requests] == [
            ("GET", _XCOM_PATH),
            ("GET", f"{_XCOM_PATH}/slice"),
        ]
        assert _sent_body(proc).get("value") is None

    @pytest.mark.parametrize(
        ("xcom", "expected"),
        [
            pytest.param(_RefXCom, [serialize((12, 3402.0)), 5], id="loaded"),
            pytest.param(BaseXCom, ["ref://task_1/None/summary", 5], id="default-backend"),
        ],
    )
    def test_get_xcom_of_a_mapped_task_loads_each_value_through_the_backend(self, make_proc, xcom, expected):
        _RefXCom.stored["ref://task_1/None/summary"] = (12, 3402.0)
        api = _FakeApi(
            {
                ("GET", _XCOM_PATH): (404, {"detail": "not found"}),
                ("GET", f"{_XCOM_PATH}/slice"): (200, ["ref://task_1/None/summary", 5]),
            },
            api_version=_MAP_INDEX_UNRESOLVED_API_VERSION,
        )
        proc = make_proc(xcom, api)

        proc._handle_request(
            GetXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        # The lang SDK gets the values as one XCom.
        assert _sent_body(proc) == {"key": "summary", "value": expected, "type": "XComResult"}

    @pytest.mark.parametrize(
        ("item", "expected"),
        [
            pytest.param("ref://task_1/None/summary", serialize((12, 3402.0)), id="loaded"),
            pytest.param(None, None, id="none-item"),
        ],
    )
    def test_get_xcom_sequence_item_loads_the_value_through_the_backend(self, make_proc, item, expected):
        _RefXCom.stored["ref://task_1/None/summary"] = (12, 3402.0)
        proc = make_proc(_RefXCom, _FakeApi({("GET", f"{_XCOM_PATH}/item/0"): (200, item)}))

        proc._handle_request(
            GetXComSequenceItem(
                key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1", offset=0
            ),
            log,
            1,
        )

        assert _sent_body(proc)["root"] == expected
        assert proc._sidecar_client.calls == [LoadXCom(key="summary", row=item)]

    @pytest.mark.parametrize("xcom", [_RefXCom, BaseXCom], ids=["backend", "default-backend"])
    def test_get_xcom_of_a_stored_null_sends_null_and_loads_nothing(self, make_proc, xcom):
        proc = make_proc(xcom, _FakeApi({("GET", _XCOM_PATH): (200, {"key": "summary", "value": None})}))

        proc._handle_request(
            GetXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert _sent_body(proc) == {"key": "summary", "value": None, "type": "XComResult"}
        assert proc._sidecar_client.calls == []

    @pytest.mark.parametrize("xcom", [_RefXCom, BaseXCom], ids=["backend", "default-backend"])
    def test_get_xcom_sequence_item_tells_a_stored_null_from_a_missing_row(self, make_proc, xcom):
        api = _FakeApi(
            {
                ("GET", f"{_XCOM_PATH}/item/0"): (200, None),
                ("GET", f"{_XCOM_PATH}/item/1"): (404, {"detail": {"reason": "not_found"}}),
            }
        )
        proc = make_proc(xcom, api)
        request = {"key": "summary", "dag_id": "tutorial_dag", "run_id": "run_1", "task_id": "task_1"}

        proc._handle_request(GetXComSequenceItem(**request, offset=0), log, 1)
        stored_null = _sent_body(proc)
        proc._handle_request(GetXComSequenceItem(**request, offset=1), log, 2)
        missing = _sent_body(proc)

        assert stored_null == {"root": None, "type": "XComSequenceIndexResult"}
        assert (missing["type"], missing["error"]) == ("ErrorResponse", ErrorType.XCOM_NOT_FOUND.value)

    @pytest.mark.parametrize(
        ("xcom", "expected"),
        [
            pytest.param(_RefXCom, [serialize((12, 3402.0)), None, 5], id="backend"),
            pytest.param(BaseXCom, ["ref://task_1/None/summary", None, 5], id="default-backend"),
        ],
    )
    def test_a_stored_null_stays_an_element_of_a_mapped_task_values(self, make_proc, xcom, expected):
        _RefXCom.stored["ref://task_1/None/summary"] = (12, 3402.0)
        rows = ["ref://task_1/None/summary", None, 5]
        api = _FakeApi(
            {
                ("GET", _XCOM_PATH): (404, {"detail": "not found"}),
                ("GET", f"{_XCOM_PATH}/slice"): (200, rows),
            },
            api_version=_MAP_INDEX_UNRESOLVED_API_VERSION,
        )
        proc = make_proc(xcom, api)
        request = {"key": "summary", "dag_id": "tutorial_dag", "run_id": "run_1", "task_id": "task_1"}

        proc._handle_request(GetXComSequenceSlice(**request, start=None, stop=None, step=None), log, 1)
        sliced = _sent_body(proc)["root"]
        proc._handle_request(GetXCom(**request), log, 2)

        assert sliced == expected
        assert _sent_body(proc)["value"] == expected

    def test_requests_that_overlap_each_get_their_own_response(self, make_proc):
        """A runtime can send several XCom requests at once, so a request may start while another runs."""
        _RefXCom.stored["ref://task_1/None/summary"] = "first"
        _RefXCom.stored["ref://task_1/None/other"] = "second"
        proc = make_proc(
            _RefXCom,
            _FakeApi(
                {
                    ("GET", _XCOM_PATH): (200, {"key": "summary", "value": "ref://task_1/None/summary"}),
                    ("GET", _XCOM_PATH.replace("summary", "other")): (
                        200,
                        {"key": "other", "value": "ref://task_1/None/other"},
                    ),
                }
            ),
        )
        backend = _DeferredXComBackend(_RefXCom)
        proc._sidecar_client = backend  # type: ignore[assignment]

        for req_id, key in enumerate(("summary", "other")):
            proc._handle_request(
                GetXCom(key=key, dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, req_id
            )

        # Both requests wait on the backend, and neither has been answered.
        assert [call.key for call, _ in backend.calls] == ["summary", "other"]
        assert cast("MagicMock", proc.stdin).sendall.call_count == 0

        backend.answer_next()
        backend.answer_next()

        sent = [
            msgspec.msgpack.decode(frame.args[0][4:])
            for frame in cast("MagicMock", proc.stdin).sendall.call_args_list
        ]
        assert [request_id for request_id, _, _ in sent] == [0, 1]
        assert [body["value"] for _, body, _ in sent] == [serialize("first"), serialize("second")]

    def test_get_xcom_sequence_slice_loads_the_values_through_the_backend(self, make_proc):
        _RefXCom.stored["ref://task_1/None/summary"] = (12, 3402.0)
        proc = make_proc(
            _RefXCom, _FakeApi({("GET", f"{_XCOM_PATH}/slice"): (200, ["ref://task_1/None/summary", 5])})
        )

        proc._handle_request(
            GetXComSequenceSlice(
                key="summary",
                dag_id="tutorial_dag",
                run_id="run_1",
                task_id="task_1",
                start=None,
                stop=None,
                step=None,
            ),
            log,
            1,
        )

        assert _sent_body(proc)["root"] == [serialize((12, 3402.0)), 5]

    @pytest.mark.parametrize(
        ("xcom", "requests", "purged"),
        [
            pytest.param(BaseXCom, [("DELETE", _XCOM_PATH, None)], [], id="default-backend"),
            pytest.param(
                _RefXCom,
                [("GET", _XCOM_PATH, None), ("DELETE", _XCOM_PATH, None)],
                ["ref://task_1/None/summary"],
                id="purged",
            ),
        ],
    )
    def test_delete_xcom_purges_it_from_the_backend(self, make_proc, xcom, requests, purged):
        api = _FakeApi(_STORED_SUMMARY)
        proc = make_proc(xcom, api)

        proc._handle_request(
            DeleteXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert api.requests == requests
        assert _RefXCom.purged == purged

    def test_prepared_context_keeps_returns_dag_result(self, make_proc, make_ti_context):
        proc = make_proc(BaseXCom, _FakeApi())
        ti_context = make_ti_context().model_copy(update={"returns_dag_result": True})

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is not None
        assert prepared.model_dump()["returns_dag_result"] is True

    def test_clearing_purges_the_xcoms_from_the_backend(self, make_proc, make_ti_context):
        api = _FakeApi(_STORED_SUMMARY)
        proc = make_proc(_RefXCom, api)
        ti_context = make_ti_context().model_copy(update={"xcom_keys_to_clear": ["summary"]})

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is not None
        assert prepared.xcom_keys_to_clear == []
        assert api.requests == [("GET", _XCOM_PATH, None), ("DELETE", _XCOM_PATH, None)]
        assert _RefXCom.purged == ["ref://task_1/None/summary"]

    @pytest.mark.parametrize(
        ("xcom", "read_status", "deleted"),
        [
            pytest.param(_FailingPurgeXCom, 200, True, id="purge-fails"),
            pytest.param(_RefXCom, 500, False, id="read-fails"),
        ],
    )
    # The patch turns off the API client's retry policy, so the read that fails fails at once.
    @patch.object(Client, "_request_with_retry", Client._request_without_retry)
    def test_clearing_fails_the_task_when_an_xcom_cannot_be_purged(
        self, make_proc, make_ti_context, captured_logs, xcom, read_status, deleted
    ):
        # A Python task fails here: XCom.delete guards neither the read nor the purge, and the task
        # runner clears its XComs inside the block that fails the task.
        api = _FakeApi(
            {("GET", _XCOM_PATH): (read_status, {"key": "summary", "value": "ref://task_1/None/summary"})}
        )
        proc = make_proc(xcom, api)
        ti_context = make_ti_context().model_copy(update={"xcom_keys_to_clear": ["summary"]})

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is None
        assert (("DELETE", _XCOM_PATH, None) in api.requests) is deleted
        assert _RefXCom.purged == []
        assert isinstance(proc._pending_terminal_state_msg, TaskState)
        assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED
        assert "Failed to clear XCom 'summary'" in (proc._pending_terminal_state_msg.retry_reason or "")
        assert {
            "event": "Failed to clear XCom; not running the task",
            "key": "summary",
            "level": "error",
            "logger": "task",
            "timestamp": ANY,
            "exc_info": ANY,
            "loc": ANY,
        } in captured_logs

    @pytest.mark.parametrize(
        ("stop", "xcom", "answers", "error"),
        [
            pytest.param(_SERVER_STOP, _RefXCom, False, _STOPPED_BEFORE_ANSWER, id="unanswered"),
            pytest.param(_SERVER_STOP, _RefXCom, True, None, id="answered"),
            pytest.param(_SERVER_STOP, _FailingPurgeXCom, True, "purge refused", id="purge-failed"),
            # kill() can give up on a process that does not exit.
            pytest.param(
                {"_terminal_state": SERVER_TERMINATED},
                _RefXCom,
                False,
                _STOPPED_BEFORE_ANSWER,
                id="kill-failed",
            ),
        ],
    )
    # Without the stop, the test waits out this timeout and then fails the try.
    @patch("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 1.0)
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    @patch.object(_PopenActivitySubprocess, "_service_subprocess", autospec=True)
    @patch.object(_PopenActivitySubprocess, "_send_heartbeat_if_needed", autospec=True)
    def test_clearing_leaves_the_outcome_to_the_server_once_it_stops_the_task(
        self,
        mock_heartbeat,
        mock_service,
        mock_kill,
        make_proc,
        make_ti_context,
        captured_logs,
        stop,
        xcom,
        answers,
        error,
    ):
        proc = make_proc(xcom, _FakeApi(_STORED_SUMMARY))
        backend = proc._sidecar_client = _DeferredXComBackend(xcom)  # type: ignore[assignment]
        if answers:
            mock_service.side_effect = lambda _, max_wait_time: backend.answer_next()
        mock_heartbeat.side_effect = _stop_the_task(stop)
        ti_context = make_ti_context().model_copy(update={"xcom_keys_to_clear": ["summary"]})

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is None
        assert proc._pending_terminal_state_msg is None
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)
        [stopped] = [
            e for e in captured_logs if e["event"] == "Stopped clearing XComs; the server stopped the task"
        ]
        assert stopped["key"] == "summary"
        assert stopped["error"] is None if error is None else error in stopped["error"]

    @pytest.mark.parametrize(
        ("xcom", "answers"),
        [
            pytest.param(_RefXCom, False, id="unanswered"),
            pytest.param(_RefXCom, True, id="answered"),
            # The exit, not the purge that failed as it happened, is why the task did not run.
            pytest.param(_FailingPurgeXCom, True, id="purge-failed"),
        ],
    )
    @patch("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 1.0)
    @patch.object(_PopenActivitySubprocess, "_service_subprocess", autospec=True)
    @patch.object(
        _PopenActivitySubprocess,
        "_send_heartbeat_if_needed",
        autospec=True,
        side_effect=_stop_the_task({"_exit_code": 1}),
    )
    def test_clearing_fails_the_try_once_the_task_process_exits(
        self, mock_heartbeat, mock_service, make_proc, make_ti_context, xcom, answers
    ):
        # The runtime crashed, or was killed after too many failed heartbeats, so it never ran.
        proc = make_proc(xcom, _FakeApi(_STORED_SUMMARY))
        backend = proc._sidecar_client = _DeferredXComBackend(xcom)  # type: ignore[assignment]
        if answers:
            mock_service.side_effect = lambda _, max_wait_time: backend.answer_next()
        ti_context = make_ti_context().model_copy(update={"xcom_keys_to_clear": ["summary"]})

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is None
        assert isinstance(proc._pending_terminal_state_msg, TaskState)
        assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED
        assert proc._pending_terminal_state_msg.retry_reason == (
            "The task process exited with code 1 before the task started"
        )

    def test_delete_request_fails_when_the_xcom_cannot_be_purged(self, make_proc):
        # Same reason: a Python task that calls XCom.delete fails when purge raises.
        api = _FakeApi(_STORED_SUMMARY)
        proc = make_proc(_FailingPurgeXCom, api)

        proc._handle_request(
            DeleteXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"), log, 1
        )

        assert ("DELETE", _XCOM_PATH, None) in api.requests
        error = _sent_error(proc)
        assert error["error"] == ErrorType.XCOM_BACKEND_ERROR.value
        assert error["detail"]["exception_type"] == "XComBackendError"
        assert "purge refused" in error["detail"]["message"]

    @pytest.mark.parametrize(
        ("xcom", "msg", "api_request"),
        [
            pytest.param(
                _RefXCom,
                SetXCom(key="summary", value=1, dag_id="tutorial_dag", run_id="run_1", task_id="other"),
                ("POST", "/xcoms/tutorial_dag/run_1/other/summary", "ref://other/None/summary"),
                id="result",
            ),
            pytest.param(
                _FailingPurgeXCom,
                DeleteXCom(key="summary", dag_id="tutorial_dag", run_id="run_1", task_id="task_1"),
                ("DELETE", _XCOM_PATH, None),
                id="error",
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("stdin_open", "send_error"),
        [
            pytest.param(False, None, id="exit-handled"),
            pytest.param(True, BrokenPipeError("Broken pipe"), id="exit-not-yet-handled"),
        ],
    )
    def test_a_runtime_that_has_exited_is_not_answered(
        self, make_proc, captured_logs, xcom, msg, api_request, stdin_open, send_error
    ):
        """The runtime can exit while its call runs, such as when its task is killed."""
        api = _FakeApi(_STORED_SUMMARY)
        proc = make_proc(xcom, api)
        if not stdin_open:
            del proc._open_sockets[proc.stdin]
        cast("MagicMock", proc.stdin).sendall.side_effect = send_error

        proc._handle_request(msg, log, 1)

        assert api_request in api.requests
        assert {
            "event": "The runtime exited before its request was answered",
            "request_id": 1,
            "level": "warning",
            "logger": "task",
            "timestamp": ANY,
            "loc": ANY,
        } in captured_logs

    def test_a_failed_call_tells_the_runtime_its_error_code(self, make_proc):
        """A call that is not an XCom call fails its request with its own code."""
        proc = make_proc(_RefXCom, _FakeApi())
        backend = proc._sidecar_client = _DeferredXComBackend(_RefXCom)  # type: ignore[assignment]

        proc._call_sidecar(_ProbeCall(), lambda reply: (reply, {}), req_id=1)
        _, finish = backend.calls.pop()
        finish(SidecarCallFailed(error="probe refused"))

        error = _sent_error(proc)
        assert error["error"] == ErrorType.API_SERVER_ERROR.value
        assert error["detail"]["exception_type"] == "_ProbeError"
        assert "probe refused" in error["detail"]["message"]

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_leaves_the_timeout_of_a_waited_call_to_the_client(self, mock_service, make_proc, monkeypatch):
        """The client counts a call's timeout from when it is sent, so the sidecar's startup does not count."""
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 100.0)
        checks: list[int] = []

        class _StuckBackend(_DeferredXComBackend):
            def check_deadlines(self):
                checks.append(len(checks))
                if len(checks) == 2:
                    self.fail_all("_ProbeCall ran past its timeout")

        proc = make_proc(_RefXCom, _FakeApi())
        proc._sidecar_client = _StuckBackend(_RefXCom)  # type: ignore[assignment]

        with pytest.raises(_ProbeError, match="ran past its timeout"):
            proc._run_sidecar_call(_ProbeCall(seconds=0.0))

        assert len(checks) == 2

    def test_cancels_a_waited_call_that_is_not_answered_in_time(self, make_proc, monkeypatch):
        """The process is still running the call, so what it does next is unknown."""
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 0.0)
        proc = make_proc(_RefXCom, _FakeApi())
        backend = proc._sidecar_client = _DeferredXComBackend(_RefXCom)  # type: ignore[assignment]

        with pytest.raises(XComBackendError, match="did not answer in time"):
            proc._run_sidecar_call(PurgeXCom(key="summary", row=1))

        assert backend.calls == []

    @pytest.mark.parametrize(
        ("exit_code", "checks"),
        [
            pytest.param(None, 1, id="alive"),
            pytest.param(0, 0, id="exited"),
        ],
    )
    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True)
    def test_checks_the_sidecar_deadlines_whenever_it_services_the_task(
        self, mock_service, make_proc, exit_code, checks
    ):
        proc = make_proc(_RefXCom, _FakeApi())
        mock_service.return_value = exit_code
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        client.has_pending.return_value = False

        assert proc._service_subprocess(max_wait_time=0.1) == exit_code

        assert client.check_deadlines.call_count == checks

    @patch.object(ActivitySubprocess, "kill", autospec=True)
    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_stops_checking_the_sidecar_deadlines_once_the_task_is_being_stopped(
        self, mock_service, mock_kill, make_proc
    ):
        """A restart now would run the queued calls of a task that is being stopped."""
        proc = make_proc(_RefXCom, _FakeApi())
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        client.has_pending.return_value = False

        proc.kill(signal.SIGTERM, force=True)
        proc._service_subprocess(max_wait_time=0.1)

        mock_kill.assert_called_once_with(proc, signal.SIGTERM, 5.0, True)
        client.check_deadlines.assert_not_called()

    @patch.object(_PopenActivitySubprocess, "_send_heartbeat_if_needed", autospec=True)
    def test_heartbeats_while_it_waits_for_a_call(self, mock_heartbeat, make_proc):
        """The server already runs the task, so a slow call must not let its heartbeat lapse."""
        proc = make_proc(_RefXCom, _FakeApi())
        backend = proc._sidecar_client = _DeferredXComBackend(_RefXCom)  # type: ignore[assignment]
        waits: list[float] = []

        def service(self, max_wait_time):
            waits.append(max_wait_time)
            if len(waits) == 2:
                backend.answer_next()

        with patch.object(
            _PopenActivitySubprocess, "_service_subprocess", autospec=True, side_effect=service
        ):
            proc._run_sidecar_call(PurgeXCom(key="summary", row=1))

        assert waits == [MIN_HEARTBEAT_INTERVAL, MIN_HEARTBEAT_INTERVAL]
        assert mock_heartbeat.call_count == 2

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_a_failed_deadline_check_does_not_stop_the_task_loop(
        self, mock_service, make_proc, captured_logs
    ):
        proc = make_proc(_RefXCom, _FakeApi())
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        client.has_pending.return_value = False
        client.check_deadlines.side_effect = PermissionError("not allowed")

        assert proc._service_subprocess(max_wait_time=0.1) is None

        assert {
            "event": "Failed to check the Python sidecar's deadlines",
            "level": "error",
            "logger": "task",
            "timestamp": ANY,
            "exc_info": ANY,
            "loc": ANY,
        } in captured_logs

    @pytest.mark.parametrize(
        "error", [pytest.param(None, id="exited"), pytest.param(RuntimeError("boom"), id="raised")]
    )
    @patch.object(ActivitySubprocess, "_monitor_subprocess", autospec=True)
    def test_closes_the_sidecar_once_its_process_is_monitored(self, mock_monitor, make_proc, error):
        """``wait()`` closes the selector next, which the sidecar shares."""
        proc = make_proc(_RefXCom, _FakeApi())
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        mock_monitor.side_effect = error

        with pytest.raises(RuntimeError) if error else contextlib.nullcontext():
            proc._monitor_subprocess()

        client.close.assert_called_once_with()

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_waits_for_a_call_as_long_as_its_timeout_and_the_cap(self, mock_service, make_proc, monkeypatch):
        """A call may run longer than the cap, so the cap is added to its timeout."""
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 0.0)
        proc = make_proc(_RefXCom, _FakeApi())
        backend = proc._sidecar_client = _DeferredXComBackend(_RefXCom)  # type: ignore[assignment]

        def answer_later(*args, **kwargs):
            _, finish = backend.calls.pop()
            finish(_ProbeReply(value=7))

        mock_service.side_effect = answer_later

        assert proc._run_sidecar_call(_ProbeCall(seconds=100.0)) == _ProbeReply(value=7)

    @pytest.mark.parametrize(
        "seconds", [pytest.param(None, id="no-timeout"), pytest.param(0.0, id="timeout")]
    )
    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_waits_without_a_limit_only_for_a_call_with_no_timeout(
        self, mock_service, make_proc, monkeypatch, seconds
    ):
        """A call with a timeout keeps the cap, so the client still notices a stuck process."""
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess._SIDECAR_CALL_TIMEOUT", 0.0)
        proc = make_proc(_RefXCom, _FakeApi())
        backend = proc._sidecar_client = _DeferredXComBackend(_RefXCom)  # type: ignore[assignment]

        def answer_on_the_second_wait(*args, **kwargs):
            if mock_service.call_count == 2:
                _, finish = backend.calls.pop()
                finish(_ProbeReply(value=7))

        mock_service.side_effect = answer_on_the_second_wait

        with pytest.raises(_ProbeError) if seconds is not None else contextlib.nullcontext():
            assert proc._run_sidecar_call(
                _ProbeCall(seconds=seconds), wait_without_limit=True
            ) == _ProbeReply(value=7)

    def test_creates_a_client_that_runs_the_task_sidecar(self, make_proc):
        proc = make_proc(_RefXCom, _FakeApi())

        client = _create_sidecar_client(proc)

        assert client.app == build_task_sidecar_app()
        assert client.target is run_task_sidecar
        assert client.selector is proc.selector

    @patch.object(
        ActivitySubprocess,
        "_monitor_subprocess",
        autospec=True,
        side_effect=lambda self: self._cleanup_open_sockets(),
    )
    @patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    )
    def test_the_sidecar_closes_cleanly_after_the_stuck_task_sockets_are_closed(
        self, _, mock_monitor, make_proc
    ):
        """Closing the task's stuck sockets leaves its selector open, so the sidecar can still exit when told."""
        proc = make_proc(_RefXCom, _FakeApi())
        client = proc._sidecar_client = _create_sidecar_client(proc)
        answer: list[Any] = []
        client.call(PurgeXCom(key="summary", row="ref://task_1/None/summary"), answer.append)
        sidecar = client._current
        assert sidecar is not None
        deadline = time.monotonic() + 10
        while not answer and time.monotonic() < deadline:
            sidecar.service(0.1)
        assert answer, "the Python sidecar did not answer the call"

        proc._monitor_subprocess()

        # The sidecar was told to exit, not killed.
        assert sidecar._exit_code == 0


class TestPopenActivitySubprocessMappedLength:
    """The supervisor measures what a mapped task expands over, so the runtimes need not."""

    @pytest.fixture
    def make_proc(self, monkeypatch, make_ti_context):
        procs: list[_PopenActivitySubprocess] = []

        def make(
            *,
            needs_mapped_length: bool | None = True,
            xcom: type[BaseXCom] = BaseXCom,
            should_retry=False,
            map_index: int = -1,
            api: _FakeApi | None = None,
        ) -> tuple[_PopenActivitySubprocess, _FakeApi]:
            monkeypatch.setattr("airflow.sdk.execution_time.xcom.XCom", xcom)
            api = api or _FakeApi()
            ti = _make_ti(map_index=map_index)
            process = MagicMock(spec=ProcessTracker)
            process.pid = 12345
            proc = _PopenActivitySubprocess(
                id=ti.id,
                pid=12345,
                process=process,
                process_log=structlog.get_logger(logger_name="task"),
                stdin=MagicMock(spec=socket.socket),
                client=make_client(transport=httpx2.MockTransport(api)),
                comm_server=MagicMock(spec=socket.socket),
                logs_server=MagicMock(spec=socket.socket),
            )
            proc.ti = ti  # type: ignore[assignment]
            proc._open_sockets[proc.stdin] = "requests"
            proc._sidecar_client = _InProcessXComBackend(xcom)  # type: ignore[assignment]
            proc._should_retry = should_retry
            ti_context = make_ti_context(should_retry=should_retry).model_copy(
                update={"needs_mapped_length": needs_mapped_length}
            )
            assert proc._prepare_ti_context(ti, ti_context) is not None
            procs.append(proc)
            return proc, api

        yield make
        for proc in procs:
            proc.selector.close()

    @staticmethod
    def _set(value, *, key="return_value", task_id="task_1", map_index=None):
        return SetXCom(
            key=key, value=value, dag_id="tutorial_dag", run_id="run_1", task_id=task_id, map_index=map_index
        )

    @staticmethod
    def _succeed():
        return SucceedTask(end_date=datetime.now(tz=UTC))

    def test_clears_the_flag_from_the_context_the_runtime_gets(self, make_ti_context):
        proc = _PopenActivitySubprocess(
            process_log=structlog.get_logger(logger_name="task"),
            id=uuid7(),
            pid=12345,
            stdin=MagicMock(spec=socket.socket),
            process=MagicMock(spec=ProcessTracker),
            client=MagicMock(spec=Client),
            comm_server=MagicMock(spec=socket.socket),
            logs_server=MagicMock(spec=socket.socket),
        )
        ti_context = make_ti_context().model_copy(update={"needs_mapped_length": True})

        try:
            prepared = proc._prepare_ti_context(_make_ti(), ti_context)
        finally:
            proc.selector.close()

        assert prepared is not None
        assert prepared.needs_mapped_length is None
        assert "needs_mapped_length" not in prepared.model_fields_set
        assert "needs_mapped_length" not in prepared.model_dump(exclude_unset=True)
        assert ti_context.needs_mapped_length is True

    @patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess.subprocess.Popen", autospec=True)
    def test_startup_details_do_not_carry_the_flag(
        self, mock_popen, mock_accept, mock_register, make_ti_context_dict
    ):
        sent: list[dict] = []
        comm_sock = MagicMock(spec=socket.socket)
        comm_sock.sendall.side_effect = lambda frame: sent.append(msgspec.msgpack.decode(frame[4:])[1])
        mock_popen.return_value.pid = 12345
        mock_accept.side_effect = lambda servers, drains, proc, **kw: (
            {servers["comm"]: comm_sock, servers["logs"]: MagicMock(spec=socket.socket)},
            {soc: b"" for soc in drains.values()},
        )
        ti_context = {**make_ti_context_dict(), "needs_mapped_length": True}

        proc = _PopenActivitySubprocess.start(
            what=_make_ti(),
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(
                transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=ti_context))
            ),
            command=["/bin/true"],
            subprocess_logs_to_stdout=False,
        )

        [startup] = [body for body in sent if body["type"] == "StartupDetails"]
        assert not startup["ti_context"].get("needs_mapped_length")
        assert proc._needs_mapped_length is True

    @patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess.subprocess.Popen", autospec=True)
    def test_startup_details_send_a_param_default_only_when_it_is_set(
        self, mock_popen, mock_accept, mock_register, make_ti_context_dict
    ):
        sent: list[dict] = []
        comm_sock = MagicMock(spec=socket.socket)
        comm_sock.sendall.side_effect = lambda frame: sent.append(msgspec.msgpack.decode(frame[4:])[1])
        mock_popen.return_value.pid = 12345
        mock_accept.side_effect = lambda servers, drains, proc, **kw: (
            {servers["comm"]: comm_sock, servers["logs"]: MagicMock(spec=socket.socket)},
            {soc: b"" for soc in drains.values()},
        )
        bindings = [
            {"name": "x", "kind": "param"},
            {"name": "y", "kind": "param", "default": None},
            {"name": "z", "kind": "literal", "value": 1},
        ]
        ti_context = {**make_ti_context_dict(), "arg_bindings": bindings}

        _PopenActivitySubprocess.start(
            what=_make_ti(),
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(
                transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=ti_context))
            ),
            command=["/bin/true"],
            subprocess_logs_to_stdout=False,
        )

        [startup] = [body for body in sent if body["type"] == "StartupDetails"]
        param_x, param_y, literal = startup["ti_context"]["arg_bindings"]
        assert param_x == {"name": "x", "kind": "param"}
        assert param_y == {"name": "y", "kind": "param", "default": None}
        assert literal["value"] == 1

    @pytest.mark.parametrize(
        ("value", "length"),
        [
            pytest.param([1, 2, 3], 3, id="list"),
            pytest.param([], 0, id="empty-list"),
            pytest.param([None, "a"], 2, id="null-element"),
            pytest.param({"a": 1, "b": 2}, 2, id="dict"),
        ],
    )
    def test_forwards_the_length_of_the_return_value(self, make_proc, value, length):
        proc, api = make_proc()

        proc._handle_request(self._set(value), log, 1)

        assert api.requests == [("POST", "/xcoms/tutorial_dag/run_1/task_1/return_value", value)]
        assert api.queries == [f"mapped_length={length}"]

    def test_measures_the_return_value_at_the_map_index_of_a_task_in_a_mapped_group(self, make_proc):
        proc, api = make_proc(map_index=1)

        proc._handle_request(self._set([1, 2], map_index=1), log, 1)
        proc._handle_request(self._succeed(), log, 2)

        assert api.queries[0] == "map_index=1&mapped_length=2"
        assert proc._terminal_state == TaskInstanceState.SUCCESS

    def test_a_return_value_the_api_server_rejects_still_fails_the_task(self, make_proc):
        api = _FakeApi(responses={("POST", "/xcoms/tutorial_dag/run_1/task_1/return_value"): (400, {})})
        proc, _ = make_proc(api=api)

        with pytest.raises(ServerResponseError):
            proc._handle_request(self._set([1, 2]), log, 1)
        # A runtime that ignores the failed store and reports success still fails the try.
        proc._handle_request(self._succeed(), log, 2)

        assert isinstance(proc._pending_terminal_state_msg, TaskState)
        assert proc._pending_terminal_state_msg.retry_reason == (
            "Cannot map over the return value: did not push XCom for task mapping"
        )

    def test_measures_the_value_before_the_xcom_backend_stores_it(self, make_proc):
        proc, api = make_proc(xcom=_RefXCom)
        _RefXCom.stored.clear()

        proc._handle_request(self._set([1, 2]), log, 1)

        # The row holds a string reference, so only the value the runtime sent has a length of 2.
        assert [type(call).__name__ for call in proc._sidecar_client.calls] == ["StoreXCom"]
        assert api.requests[0][2].startswith("ref://")
        assert api.queries == ["mapped_length=2"]
        _RefXCom.stored.clear()

    @pytest.mark.parametrize(
        ("value", "message"),
        [
            pytest.param("abc", "unmappable return type 'str'", id="string"),
            pytest.param(7, "unmappable return type 'int'", id="number"),
            pytest.param(None, "did not push XCom for task mapping", id="null"),
        ],
    )
    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [
            pytest.param(True, RetryTask, id="retry"),
            pytest.param(False, TaskState, id="failed"),
        ],
    )
    def test_fails_a_return_value_that_cannot_be_mapped_over(
        self, make_proc, value, message, should_retry, report
    ):
        proc, api = make_proc(should_retry=should_retry)

        proc._handle_request(self._set(value), log, 1)

        assert api.requests == []
        error = _sent_error(proc)
        assert error["error"] == ErrorType.GENERIC_ERROR.value
        assert error["detail"]["message"] == message

        # A runtime that ignores the error and reports success still fails the try.
        proc._handle_request(self._succeed(), log, 2)

        assert api.requests == []
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == f"Cannot map over the return value: {message}"
        if report is TaskState:
            assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED

    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [
            pytest.param(True, RetryTask, id="retry"),
            pytest.param(False, TaskState, id="failed"),
        ],
    )
    def test_fails_a_task_that_pushes_no_return_value(self, make_proc, should_retry, report):
        proc, api = make_proc(should_retry=should_retry)

        proc._handle_request(self._succeed(), log, 1)

        assert api.requests == []
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == (
            "Cannot map over the return value: did not push XCom for task mapping"
        )

    def test_keeps_the_rendered_map_index_of_the_outcome_it_replaces(self, make_proc):
        proc, _ = make_proc()

        proc._handle_request(SucceedTask(end_date=datetime.now(tz=UTC), rendered_map_index="label"), log, 1)

        assert proc._rendered_map_index == "label"

    def test_reports_success_once_the_return_value_is_pushed(self, make_proc):
        proc, api = make_proc()

        proc._handle_request(self._set([1, 2]), log, 1)
        proc._handle_request(self._succeed(), log, 2)

        assert ("PATCH", f"/task-instances/{proc.id}/state") in [(m, path) for m, path, _ in api.requests]
        assert proc._pending_terminal_state_msg is None
        assert proc._terminal_state == TaskInstanceState.SUCCESS

    def test_the_last_return_value_pushed_decides(self, make_proc):
        proc, api = make_proc()

        proc._handle_request(self._set("abc"), log, 1)
        proc._handle_request(self._set([1]), log, 2)
        proc._handle_request(self._succeed(), log, 3)

        assert api.queries[0] == "mapped_length=1"
        assert proc._terminal_state == TaskInstanceState.SUCCESS

    @pytest.mark.parametrize("needs_mapped_length", [False, None])
    def test_leaves_a_task_that_nothing_expands_over_alone(self, make_proc, needs_mapped_length):
        proc, api = make_proc(needs_mapped_length=needs_mapped_length)

        proc._handle_request(self._set("abc"), log, 1)
        proc._handle_request(self._succeed(), log, 2)

        assert api.requests[0] == ("POST", "/xcoms/tutorial_dag/run_1/task_1/return_value", "abc")
        assert api.queries[0] == ""
        assert proc._terminal_state == TaskInstanceState.SUCCESS

    @pytest.mark.parametrize(
        "msg",
        [
            pytest.param(_set("abc", key="summary"), id="other-key"),
            pytest.param(_set("abc", task_id="other"), id="other-task"),
            pytest.param(_set("abc", map_index=0), id="other-map-index"),
        ],
    )
    def test_leaves_an_xcom_that_is_not_the_return_value_of_the_task_alone(self, make_proc, msg):
        proc, api = make_proc()

        proc._handle_request(msg, log, 1)

        assert api.requests == [("POST", f"/xcoms/tutorial_dag/run_1/{msg.task_id}/{msg.key}", "abc")]
        assert api.queries == [f"map_index={msg.map_index}" if msg.map_index is not None else ""]


@attrs.define
class _ScriptedSidecar:
    """Answers every call with ``reply``, and records the calls."""

    reply: Any
    calls: list[SidecarCall[Any]] = attrs.field(factory=list)

    def call(self, call, finish):
        self.calls.append(call)
        finish(self.reply)

    def has_pending(self, call_type):
        return False

    def cancel_all(self, call_type, failure):
        pass

    def check_deadlines(self):
        pass

    def cancel(self, call, failure):
        pass

    def close(self):
        pass

    def service(self, max_wait_time):
        pass


_PATH_PARAM = {"name": "path", "kind": "param"}
_TOTALS_PARAM = {"name": "totals", "kind": "param"}
_MAPPED_BUNDLE = BundleInfo(name="dags", version="v1")


def _build_bindings(*entries: dict[str, Any]) -> list[TaskArgBinding]:
    return [TaskArgBinding.model_validate(entry) for entry in entries]


def _dump_bindings(bindings: list[TaskArgBinding] | None) -> list[dict[str, Any]]:
    return [binding.model_dump(mode="json", exclude_unset=True) for binding in bindings or ()]


class TestPopenActivitySubprocessMappedArguments:
    """The supervisor has the Python sidecar resolve a mapped stub task's arguments, in both modes."""

    @pytest.fixture
    def make_proc(self):
        procs: list[_PopenActivitySubprocess] = []

        def make(
            reply: Any = None,
            *,
            is_dag_definition: bool = False,
            map_index: int = 1,
            schema_version: str | None = None,
        ) -> tuple[_PopenActivitySubprocess, _ScriptedSidecar]:
            ti = _make_ti(map_index=map_index)
            process = MagicMock(spec=ProcessTracker)
            process.pid = 12345
            proc = _PopenActivitySubprocess(
                id=ti.id,
                pid=12345,
                process=process,
                process_log=structlog.get_logger(logger_name="task"),
                stdin=MagicMock(spec=socket.socket),
                client=MagicMock(spec=Client),
                comm_server=MagicMock(spec=socket.socket),
                logs_server=MagicMock(spec=socket.socket),
                is_dag_definition=is_dag_definition,
                subprocess_schema_version=schema_version,
            )
            proc.ti = ti  # type: ignore[assignment]
            proc._open_sockets[proc.stdin] = "requests"
            proc._bundle_info = _MAPPED_BUNDLE
            proc._dag_rel_path = "dag.py"
            sidecar = _ScriptedSidecar(reply)
            proc._sidecar_client = sidecar  # type: ignore[assignment]
            procs.append(proc)
            return proc, sidecar

        yield make
        for proc in procs:
            proc.selector.close()

    @staticmethod
    def _context(make_ti_context, *entries: dict[str, Any], should_retry: bool = False) -> TIRunContext:
        return make_ti_context(should_retry=should_retry).model_copy(
            update={"arg_bindings": _build_bindings(*entries), "expanded_ti_count": 2}
        )

    def test_gives_the_runtime_the_arguments_the_sidecar_resolved(self, make_proc, make_ti_context):
        resolved = {
            "bindings": [
                {"name": "path", "kind": "literal", "value": "b.csv"},
                {"name": "totals", "kind": "sequence", "task_id": "rows"},
            ]
        }
        proc, sidecar = make_proc(ArgBindingsResult.model_validate(resolved))
        ti_context = self._context(make_ti_context, _PATH_PARAM, _TOTALS_PARAM)

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is not None
        assert _dump_bindings(prepared.arg_bindings) == resolved["bindings"]
        assert _dump_bindings(ti_context.arg_bindings) == [_PATH_PARAM, _TOTALS_PARAM]
        [call] = sidecar.calls
        assert isinstance(call, ResolveTaskArgs)
        assert (call.bundle_info, call.dag_rel_path, call.dag) == (_MAPPED_BUNDLE, "dag.py", None)
        assert call.ti_context is ti_context

    def test_gives_the_sidecar_the_models_of_the_executors_workload(self, make_proc, make_ti_context):
        proc, sidecar = make_proc(ArgBindingsResult.model_validate({"bindings": []}))
        cast("MagicMock", proc.client).task_instances.start.return_value = self._context(
            make_ti_context, _PATH_PARAM
        )
        ti = cast("TaskInstance", proc.ti)

        proc._on_child_started(
            ti=TaskInstanceDTO(**ti.model_dump(), pool_slots=1, priority_weight=1),
            dag_rel_path="dag.py",
            bundle_info=WorkloadBundleInfo(name="dags", version="v1"),
            sentry_integration="",
        )

        [call] = sidecar.calls
        assert (call.ti, call.bundle_info) == (ti, _MAPPED_BUNDLE)

    def test_waits_for_the_sidecar_without_a_limit(self, make_proc, make_ti_context):
        """An import timeout of 0 or less means no limit, as it does for a Python task."""
        proc, _ = make_proc(ArgBindingsResult.model_validate({"bindings": []}))
        ti_context = self._context(make_ti_context, _PATH_PARAM)

        with patch.object(
            _PopenActivitySubprocess,
            "_run_sidecar_call",
            autospec=True,
            return_value=ArgBindingsResult(bindings=[]),
        ) as mock_call:
            proc._prepare_ti_context(proc.ti, ti_context)

        assert mock_call.call_args.kwargs == {"wait_without_limit": True}

    def test_the_runtime_starts_with_the_resolved_arguments_of_the_dag_file_it_runs(
        self, make_proc, make_ti_context
    ):
        resolved = [{"name": "path", "kind": "literal", "value": "b.csv"}]
        proc, sidecar = make_proc(ArgBindingsResult.model_validate({"bindings": resolved}))
        proc._bundle_info = proc._dag_rel_path = None  # type: ignore[assignment]
        cast("MagicMock", proc.client).task_instances.start.return_value = self._context(
            make_ti_context, _PATH_PARAM
        )

        proc._on_child_started(
            ti=proc.ti, dag_rel_path="dags/etl.py", bundle_info=_MAPPED_BUNDLE, sentry_integration=""
        )

        [call] = sidecar.calls
        assert (call.bundle_info, call.dag_rel_path) == (_MAPPED_BUNDLE, "dags/etl.py")
        [sent] = _sent_body(proc)["ti_context"]["arg_bindings"]
        assert {key: sent[key] for key in resolved[0]} == resolved[0]

    @pytest.mark.parametrize(
        ("map_index", "entries"),
        [
            pytest.param(-1, [_PATH_PARAM], id="not-mapped"),
            pytest.param(1, [], id="no-bindings"),
        ],
    )
    def test_starts_no_sidecar_for_an_instance_with_nothing_to_resolve(
        self, make_proc, make_ti_context, map_index, entries
    ):
        proc, sidecar = make_proc(map_index=map_index)
        ti_context = self._context(make_ti_context, *entries)

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is not None
        assert _dump_bindings(prepared.arg_bindings) == entries
        assert sidecar.calls == []

    def test_a_dag_definition_resolves_nothing_before_its_runtime_asks(self, make_proc, make_ti_context):
        proc, sidecar = make_proc(is_dag_definition=True)
        ti_context = self._context(make_ti_context, _PATH_PARAM)

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is not None
        assert _dump_bindings(prepared.arg_bindings) == [_PATH_PARAM]
        assert sidecar.calls == []
        assert proc._started_task is not None
        assert proc._started_task.ti_context is ti_context

    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_skipping_map_callable_skips_the_task_without_starting_it(
        self, mock_kill, make_proc, make_ti_context
    ):
        proc, _ = make_proc(ArgBindingsFailed(outcome="skip", error="not today"))

        prepared = proc._prepare_ti_context(proc.ti, self._context(make_ti_context, _PATH_PARAM))

        assert prepared is None
        assert isinstance(proc._pending_terminal_state_msg, TaskState)
        assert proc._pending_terminal_state_msg.state == TaskInstanceState.SKIPPED
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)

    @pytest.mark.parametrize(
        ("outcome", "should_retry", "report"),
        [
            pytest.param("fail", True, RetryTask, id="retry"),
            pytest.param("fail", False, TaskState, id="no-retries-left"),
            pytest.param("fail_without_retry", True, TaskState, id="mismatch-never-retries"),
        ],
    )
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_failed_resolution_fails_the_try_as_the_sidecar_says(
        self, mock_kill, make_proc, make_ti_context, outcome, should_retry, report
    ):
        proc, _ = make_proc(ArgBindingsFailed(outcome=outcome, error="boom"))
        ti_context = self._context(make_ti_context, _PATH_PARAM, should_retry=should_retry)

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert prepared is None
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == "Failed to resolve the task's arguments: boom"
        if report is TaskState:
            assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)

    @pytest.mark.enable_redact
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_masks_a_secret_in_the_reason(self, mock_kill, make_proc, make_ti_context):
        """A map() callable's error can carry a secret the task read."""
        proc, _ = make_proc(ArgBindingsFailed(outcome="fail", error="cannot reach db with hunter2-hunter2"))
        reset_secrets_masker()
        mask_secret("hunter2-hunter2")
        try:
            proc._prepare_ti_context(proc.ti, self._context(make_ti_context, _PATH_PARAM))
        finally:
            reset_secrets_masker()

        assert proc._pending_terminal_state_msg.retry_reason == (
            "Failed to resolve the task's arguments: cannot reach db with ***"
        )

    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [pytest.param(True, RetryTask, id="retry"), pytest.param(False, TaskState, id="failed")],
    )
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_sidecar_call_that_fails_fails_the_try(
        self, mock_kill, make_proc, make_ti_context, should_retry, report
    ):
        proc, _ = make_proc(SidecarCallFailed(error="The Python sidecar exited"))
        ti_context = self._context(make_ti_context, _PATH_PARAM, should_retry=should_retry)

        assert proc._prepare_ti_context(proc.ti, ti_context) is None

        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == (
            "Failed to resolve the task's arguments: The Python sidecar exited"
        )

    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_task_the_server_stops_while_resolving_is_left_to_the_server(
        self, mock_kill, make_proc, make_ti_context
    ):
        proc, _ = make_proc(ArgBindingsResult(bindings=[]))
        for name, value in _SERVER_STOP.items():
            setattr(proc, name, value)

        prepared = proc._prepare_ti_context(proc.ti, self._context(make_ti_context, _PATH_PARAM))

        assert prepared is None
        assert proc._pending_terminal_state_msg is None
        mock_kill.assert_called_once_with(proc, signal.SIGKILL)

    @pytest.mark.parametrize(
        ("should_retry", "report"),
        [pytest.param(True, RetryTask, id="retry"), pytest.param(False, TaskState, id="failed")],
    )
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_task_process_that_exits_while_resolving_fails_the_try(
        self, mock_kill, make_proc, make_ti_context, should_retry, report
    ):
        proc, _ = make_proc(ArgBindingsResult(bindings=[]))
        proc._exit_code = 1

        prepared = proc._prepare_ti_context(
            proc.ti, self._context(make_ti_context, _PATH_PARAM, should_retry=should_retry)
        )

        assert prepared is None
        assert isinstance(proc._pending_terminal_state_msg, report)
        assert proc._pending_terminal_state_msg.retry_reason == (
            "The task process exited with code 1 before the task started"
        )

    @pytest.mark.parametrize(
        ("schema_version", "fails"),
        [
            pytest.param("2026-10-30", True, id="before"),
            pytest.param("2027-02-28", False, id="from"),
            pytest.param(None, False, id="no-migration"),
        ],
    )
    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_a_runtime_before_the_new_binding_kinds_fails_the_try_without_a_retry(
        self, mock_kill, make_proc, make_ti_context, schema_version, fails
    ):
        proc, _ = make_proc(is_dag_definition=True, schema_version=schema_version)
        ti_context = self._context(make_ti_context, _PATH_PARAM, should_retry=True)

        prepared = proc._prepare_ti_context(proc.ti, ti_context)

        assert (prepared is None) is fails
        if fails:
            assert isinstance(proc._pending_terminal_state_msg, TaskState)
            assert proc._pending_terminal_state_msg.state == TaskInstanceState.FAILED
            assert (
                "supervisor schema version 2027-02-28 or later"
                in proc._pending_terminal_state_msg.retry_reason
            )
            mock_kill.assert_called_once_with(proc, signal.SIGKILL)

    def test_a_runtime_before_the_new_binding_kinds_still_gets_the_old_ones(self, make_proc, make_ti_context):
        proc, _ = make_proc(is_dag_definition=True, schema_version="2026-10-30")
        entries = [{"name": "path", "kind": "literal", "value": "a.csv"}]

        prepared = proc._prepare_ti_context(proc.ti, self._context(make_ti_context, *entries))

        assert prepared is not None
        assert _dump_bindings(prepared.arg_bindings) == entries

    def test_answers_a_dag_definitions_request_from_the_dag_it_sent(self, make_proc, make_ti_context):
        reply = ArgBindingsResult.model_validate(
            {
                "bindings": [
                    {
                        "name": "path",
                        "kind": "literal",
                        "value": {"p": 1},
                        "apply_map": True,
                        "kwarg": "path",
                    },
                    {
                        "name": "minimum",
                        "kind": "literal",
                        "value": {"p": 1},
                        "kwarg": "minimum",
                        "fallback": None,
                    },
                ]
            }
        )
        proc, sidecar = make_proc(reply, is_dag_definition=True)
        ti_context = self._context(
            make_ti_context, _PATH_PARAM, {"name": "minimum", "kind": "param", "default": None}
        )
        proc._prepare_ti_context(proc.ti, ti_context)
        dag = {"__version": 3, "dag": {"tasks": [], "task_group": {"_group_id": None, "children": {}}}}

        proc._handle_request(ResolveArgBindings(dag=dag), log, 7)

        [call] = sidecar.calls
        assert isinstance(call, ResolveTaskArgs)
        assert call.dag == dag
        assert (call.bundle_info, call.dag_rel_path) == (None, None)
        assert call.ti_context is ti_context
        body = _sent_body(proc)
        assert body["type"] == "ArgBindingsResult"
        minimum = body["bindings"][1]
        assert (minimum["name"], minimum["value"], minimum["kwarg"]) == ("minimum", {"p": 1}, "minimum")
        assert minimum["fallback"] is None
        assert "fallback" not in body["bindings"][0]

    def test_forwards_a_stored_null_a_dag_definition_resolved_as_a_null_value(
        self, make_proc, make_ti_context
    ):
        reply = ArgBindingsResult.model_validate(
            {"bindings": [{"name": "path", "kind": "literal", "value": None}]}
        )
        proc, _ = make_proc(reply, is_dag_definition=True)
        proc._prepare_ti_context(proc.ti, self._context(make_ti_context, _PATH_PARAM))

        proc._handle_request(ResolveArgBindings(dag={}), log, 7)

        [binding] = _sent_body(proc)["bindings"]
        assert (binding["name"], binding["value"]) == ("path", None)
        assert "fallback" not in binding

    def test_forwards_what_the_sidecar_says_about_a_failed_resolution(self, make_proc, make_ti_context):
        proc, _ = make_proc(ArgBindingsFailed(outcome="skip", error="not today"), is_dag_definition=True)
        proc._prepare_ti_context(proc.ti, self._context(make_ti_context, _PATH_PARAM))

        proc._handle_request(ResolveArgBindings(dag={}), log, 7)

        assert _sent_body(proc) == {"type": "ArgBindingsFailed", "outcome": "skip", "error": "not today"}

    @pytest.mark.parametrize(
        ("is_dag_definition", "map_index", "entries"),
        [
            pytest.param(False, 1, [_PATH_PARAM], id="python-dag"),
            pytest.param(True, -1, [_PATH_PARAM], id="not-mapped"),
            pytest.param(True, 1, [], id="no-bindings"),
        ],
    )
    def test_refuses_the_request_of_a_task_with_nothing_to_resolve(
        self, make_proc, make_ti_context, is_dag_definition, map_index, entries
    ):
        proc, sidecar = make_proc(
            ArgBindingsResult(bindings=[]), is_dag_definition=is_dag_definition, map_index=map_index
        )
        proc._prepare_ti_context(proc.ti, self._context(make_ti_context, *entries))
        sidecar.calls.clear()

        proc._handle_request(ResolveArgBindings(dag={}), log, 7)

        assert sidecar.calls == []
        body = _sent_body(proc)
        assert (body["type"], body["outcome"]) == ("ArgBindingsFailed", "fail_without_retry")


@pytest.fixture
def clean_secrets_masker():
    reset_secrets_masker()
    yield
    reset_secrets_masker()


def slow_down_policy() -> RetryPolicy:
    return ExceptionRetryPolicy(
        rules=[
            RetryRule(
                exception=Exception,
                action=RetryAction.RETRY,
                retry_delay=timedelta(seconds=2),
                reason="slow down",
            )
        ]
    )


class _SleepyRetryPolicy(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        time.sleep(30)
        return RetryDecision.default()


class _DeafRetryPolicy(RetryPolicy):
    """Ignores the alarm that stops a call at its timeout, so that only the client's kill can stop it."""

    def evaluate(self, exception, try_number, max_tries, context=None):
        signal.signal(signal.SIGALRM, signal.SIG_IGN)
        time.sleep(30)
        return RetryDecision.default()


@attrs.define
class _FallbackSidecar(_DeferredXComBackend):
    """Holds each call until the test answers it, and answers a cancelled call with its fallback."""

    deadline: float = math.inf

    def next_deadline(self):
        return self.deadline

    def cancel_all(self, call_type, failure):
        cancelled = [waiting for waiting in self.calls if isinstance(waiting[0], call_type)]
        self.calls = [waiting for waiting in self.calls if waiting not in cancelled]
        for pending_call, finish in cancelled:
            finish(pending_call.get_fallback(failure) or failure)


def _service_until_answered(
    proc: _PopenActivitySubprocess, client: SidecarClient, seconds: float = 15
) -> None:
    """Run the Python sidecar, as the task's request loop does, until the supervisor has answered the runtime."""
    answered = cast("MagicMock", proc.stdin).sendall
    deadline = time.monotonic() + seconds
    while not answered.called and time.monotonic() < deadline:
        if (sidecar := client._current) is not None:
            sidecar.service(0.1)
        client.check_deadlines()
        proc._cut_retry_calls_if_due()
    assert answered.called, "The supervisor did not answer the runtime"


class TestPopenActivitySubprocessRetryPolicy:
    """The supervisor has the Python sidecar evaluate the Python retry policy that a runtime's Dag names."""

    _REF = PythonRetryPolicyRef(path="my_dags.policies.slow_down", kwargs={"limit": 3})
    _ERROR = LangSdkError(
        language="typescript",
        error_types=["RateLimitError", "HttpError", "Error"],
        message="429 from the model",
        stack="RateLimitError: 429\n    at run (task.ts:3)",
    )

    @pytest.fixture
    def make_proc(self, make_ti_context):
        procs: list[_PopenActivitySubprocess] = []

        def make(
            sidecar: Any = None, *, started: bool = True, max_tries: int = 2, **ti_context_fields: Any
        ) -> tuple[_PopenActivitySubprocess, Any, TIRunContext]:
            ti = _make_ti()
            process = MagicMock(spec=ProcessTracker)
            process.pid = 12345
            proc = _PopenActivitySubprocess(
                id=ti.id,
                pid=12345,
                process=process,
                process_log=structlog.get_logger(logger_name="task"),
                stdin=MagicMock(spec=socket.socket),
                client=MagicMock(spec=Client),
                comm_server=MagicMock(spec=socket.socket),
                logs_server=MagicMock(spec=socket.socket),
                is_dag_definition=True,
            )
            proc.ti = ti  # type: ignore[assignment]
            proc._open_sockets[proc.stdin] = "requests"
            if sidecar is None:
                sidecar = _InProcessXComBackend(BaseXCom)
            proc._sidecar_client = sidecar  # type: ignore[assignment]
            ti_context = make_ti_context(dag_id=ti.dag_id, run_id=ti.run_id, max_tries=max_tries).model_copy(
                update=ti_context_fields
            )
            if started:
                proc._prepare_ti_context(ti, ti_context)
            procs.append(proc)
            return proc, sidecar, ti_context

        yield make
        for proc in procs:
            proc.selector.close()

    def _request(self, proc: _PopenActivitySubprocess, req_id: int = 7, **fields: Any) -> None:
        proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=self._REF, **fields), log, req_id)

    def test_asks_the_sidecar_to_evaluate_the_policy_on_the_error(self, make_proc):
        reply = RetryDecisionResult(action=RetryAction.RETRY, retry_delay_seconds=2.0, reason="slow down")
        proc, sidecar, ti_context = make_proc(_ScriptedSidecar(reply), max_tries=2)

        self._request(proc)

        assert _sent_body(proc) == {
            "type": "RetryDecisionResult",
            "action": "retry",
            "retry_delay_seconds": 2.0,
            "reason": "slow down",
            "max_reschedules": None,
            "reschedule_timeout_seconds": None,
        }
        [call] = sidecar.calls
        assert isinstance(call, SidecarEvaluateRetryPolicy)
        assert (call.error, call.ref) == (self._ERROR, self._REF)
        assert (call.max_tries, call.ti, call.dag_run) == (2, proc.ti, ti_context.dag_run)
        assert call.timeout_seconds == 60.0

    @pytest.mark.parametrize(
        ("resumed_from", "expected"),
        [
            pytest.param(None, datetime(2026, 1, 2, 3, 0, tzinfo=UTC), id="first-start"),
            pytest.param(
                datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 1, tzinfo=UTC), id="resumed-task"
            ),
        ],
    )
    def test_the_policy_gets_the_start_of_the_task_not_the_time_of_the_failure(
        self, make_proc, time_machine, resumed_from, expected
    ):
        time_machine.move_to(datetime(2026, 1, 2, 3, 0, tzinfo=UTC), tick=False)
        proc, sidecar, _ = make_proc(
            _ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)), start_date=resumed_from
        )
        time_machine.move_to(datetime(2026, 1, 2, 5, 0, tzinfo=UTC), tick=False)

        self._request(proc)

        assert sidecar.calls[0].start_date == expected

    @pytest.mark.parametrize("multi_team", [True, False, None])
    def test_the_policy_is_told_whether_the_deployment_has_teams(self, make_proc, multi_team):
        proc, sidecar, _ = make_proc(
            _ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)), multi_team=multi_team
        )

        self._request(proc)

        assert sidecar.calls[0].multi_team is bool(multi_team)

    def test_takes_the_task_instance_of_the_executors_workload(self, make_proc):
        proc, sidecar, ti_context = make_proc(
            _ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)), started=False
        )
        ti = cast("TaskInstance", proc.ti)
        workload_ti = TaskInstanceDTO(**ti.model_dump(), pool_slots=1, priority_weight=1)
        proc._prepare_ti_context(workload_ti, ti_context)

        self._request(proc)

        [call] = sidecar.calls
        assert type(call.ti) is TaskInstance
        assert call.ti == ti

    def test_evaluates_a_real_policy_in_the_sidecar(self, make_proc):
        proc, _, _ = make_proc()
        ref = PythonRetryPolicyRef(path=f"{__name__}.slow_down_policy")

        proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=ref), log, 7)

        body = _sent_body(proc)
        assert (body["action"], body["retry_delay_seconds"], body["reason"]) == ("retry", 2.0, "slow down")

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            pytest.param({("sdk", "retry_policy_timeout"): "7"}, 7.0, id="set"),
            pytest.param({}, 60.0, id="default"),
        ],
    )
    def test_the_sidecar_gets_the_timeout_from_the_config(self, make_proc, config, expected):
        proc, sidecar, _ = make_proc(_ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)))

        with conf_vars(config):
            self._request(proc)

        assert sidecar.calls[0].timeout_seconds == expected

    @pytest.mark.parametrize("timeout", ["0", "-1", "nan", "inf"])
    def test_a_timeout_that_is_not_valid_answers_an_error(self, make_proc, timeout):
        proc, sidecar, _ = make_proc(_ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)))

        with conf_vars({("sdk", "retry_policy_timeout"): timeout}):
            self._request(proc)

        error = _sent_error(proc)
        assert error["error"] == ErrorType.GENERIC_ERROR.value
        assert error["detail"]["message"] == (
            f"[sdk] retry_policy_timeout must be a positive number of seconds, not {float(timeout)}"
        )
        assert sidecar.calls == []

    @pytest.mark.enable_redact
    @pytest.mark.usefixtures("clean_secrets_masker")
    def test_masks_the_error_before_the_sidecar_sees_it(self, make_proc):
        mask_secret("hunter2")
        proc, sidecar, _ = make_proc(_ScriptedSidecar(RetryDecisionResult(action=RetryAction.DEFAULT)))
        error = LangSdkError(
            language="go",
            error_types=["*errors.errorString"],
            message="login hunter2 refused",
            stack="at login(hunter2)",
        )

        proc._handle_request(EvaluateRetryPolicy(error=error, ref=self._REF), log, 7)

        [call] = sidecar.calls
        assert call.error == LangSdkError(
            language="go",
            error_types=["*errors.errorString"],
            message="login *** refused",
            stack="at login(***)",
        )

    @pytest.mark.enable_redact
    @pytest.mark.usefixtures("clean_secrets_masker")
    def test_masks_the_reason_of_the_decision(self, make_proc):
        mask_secret("hunter2")
        reply = RetryDecisionResult(action=RetryAction.FAIL, reason="login hunter2 refused")
        proc, _, _ = make_proc(_ScriptedSidecar(reply))

        self._request(proc)

        assert _sent_body(proc)["reason"] == "login *** refused"

    def test_a_decision_without_a_reason_is_sent_as_it_is(self, make_proc):
        proc, _, _ = make_proc(_ScriptedSidecar(RetryDecisionResult(action=RetryAction.FAIL)))

        self._request(proc)

        assert _sent_body(proc)["reason"] is None

    def test_a_sidecar_that_fails_answers_an_error(self, make_proc):
        proc, _, _ = make_proc(_ScriptedSidecar(SidecarCallFailed(error="ZeroDivisionError: boom")))

        self._request(proc)

        error = _sent_error(proc)
        assert error["error"] == ErrorType.GENERIC_ERROR.value
        assert error["detail"]["exception_type"] == RetryPolicyError.__name__
        assert error["detail"]["message"] == "ZeroDivisionError: boom"

    @pytest.mark.enable_redact
    @pytest.mark.usefixtures("clean_secrets_masker")
    def test_masks_the_error_of_a_policy_that_fails(self, make_proc):
        mask_secret("hunter2")
        failure = SidecarCallFailed(error="RuntimeError: 401 for https://user:hunter2@llm.example.com")
        proc, _, _ = make_proc(_ScriptedSidecar(failure))

        self._request(proc)

        assert _sent_error(proc)["detail"]["message"] == (
            "RuntimeError: 401 for https://user:***@llm.example.com"
        )

    def test_refuses_a_request_before_the_task_has_started(self, make_proc):
        proc, sidecar, _ = make_proc(started=False)

        self._request(proc)

        error = _sent_error(proc)
        assert error["error"] == ErrorType.GENERIC_ERROR.value
        assert error["detail"]["message"] == (
            "The task has not started, so its retry policy cannot be evaluated"
        )
        assert sidecar.calls == []

    def test_only_a_language_sdk_supervisor_takes_the_request(self):
        assert EvaluateRetryPolicy in _PopenActivitySubprocess._request_handlers
        assert EvaluateRetryPolicy not in ActivitySubprocess._request_handlers

    @patch.object(PythonSidecar, "start", autospec=True)
    def test_a_request_that_the_sidecar_never_gets_to_answers_default(self, mock_start, make_proc):
        """An XCom upload that hangs has no timeout, so a policy call behind it would wait forever."""
        upload = StoreXCom.build(XComCoordinate("d", "r", "t"), -1, "k", "v")
        busy = create_autospec(PythonSidecar, instance=True)
        busy.is_idle, busy.has_started, busy.running_call = False, True, upload
        mock_start.return_value = busy
        proc, _, _ = make_proc()
        client = proc._sidecar_client = _create_sidecar_client(proc)
        self._request(proc)

        with (
            patch("time.monotonic", autospec=True, return_value=time.monotonic() + 60.0),
            patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None),
        ):
            proc._service_subprocess(max_wait_time=0.1)

        body = _sent_body(proc)
        assert (body["action"], body["reason"]) == ("default", "retry policy timed out")
        assert client.has_pending(StoreXCom)

    @patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    )
    def test_a_policy_that_runs_past_its_timeout_answers_default_and_the_sidecar_serves_on(
        self, _, make_proc
    ):
        proc, _, _ = make_proc()
        client = proc._sidecar_client = _create_sidecar_client(proc)
        sleepy = PythonRetryPolicyRef(path=f"{__name__}._SleepyRetryPolicy")
        try:
            with conf_vars({("sdk", "retry_policy_timeout"): "0.5"}):
                proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=sleepy), log, 7)
            _service_until_answered(proc, client)
            timed_out = _sent_body(proc)

            cast("MagicMock", proc.stdin).sendall.reset_mock()
            fast = PythonRetryPolicyRef(path=f"{__name__}.slow_down_policy")
            proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=fast), log, 8)
            _service_until_answered(proc, client)
            decided = _sent_body(proc)
        finally:
            client.close()

        assert (timed_out["action"], timed_out["reason"]) == ("default", "retry policy timed out")
        assert (decided["action"], decided["reason"]) == ("retry", "slow down")

    @patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    )
    def test_a_policy_that_gets_the_sidecar_stuck_answers_default_and_a_new_sidecar_serves_on(
        self, _, make_proc, monkeypatch
    ):
        monkeypatch.setattr("airflow.sdk.coordinators._sidecar.client._TIMEOUT_MARGIN", 0.2)
        proc, _, _ = make_proc()
        client = proc._sidecar_client = _create_sidecar_client(proc)
        deaf = PythonRetryPolicyRef(path=f"{__name__}._DeafRetryPolicy")
        try:
            with conf_vars({("sdk", "retry_policy_timeout"): "2"}):
                proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=deaf), log, 7)
            first_sidecar = client._current
            _service_until_answered(proc, client)
            stuck = _sent_body(proc)

            cast("MagicMock", proc.stdin).sendall.reset_mock()
            fast = PythonRetryPolicyRef(path=f"{__name__}.slow_down_policy")
            proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=fast), log, 8)
            _service_until_answered(proc, client)
            decided = _sent_body(proc)
            second_sidecar = client._current
        finally:
            client.close()

        assert (stuck["action"], stuck["reason"]) == ("default", "retry policy timed out")
        assert decided["action"] == "retry"
        assert second_sidecar is not first_sidecar

    @patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    )
    def test_a_real_policy_that_execution_timeout_cuts_short_answers_default(self, _, make_proc):
        proc, _, _ = make_proc()
        client = proc._sidecar_client = _create_sidecar_client(proc)
        sleepy = PythonRetryPolicyRef(path=f"{__name__}._SleepyRetryPolicy")
        try:
            with conf_vars({("sdk", "retry_policy_timeout"): "30"}):
                proc._handle_request(EvaluateRetryPolicy(error=self._ERROR, ref=sleepy), log, 7)
            proc._execution_timeout_enforce_at = time.monotonic() + 2.0
            _service_until_answered(proc, client)
        finally:
            client.close()

        body = _sent_body(proc)
        assert (body["action"], body["reason"]) == ("default", "retry policy cut short by execution_timeout")


# This script acts as a language SDK runtime whose task fails: it has the supervisor evaluate the policy named in
# its first argument, then reports the retry that the decision asks for, with a secret added to the reason.
_RUNTIME_WITH_A_RETRY_POLICY = """
import socket
import sys

import msgspec

def connect(flag):
    host, _, port = next(arg for arg in sys.argv if arg.startswith(flag)).split("=", 1)[1].rpartition(":")
    return socket.create_connection((host, int(port)))

comm = connect("--comm=")
logs = connect("--logs=")
comm.settimeout(30)

def receive():
    size = int.from_bytes(comm.recv(4, socket.MSG_WAITALL), "big")
    return msgspec.msgpack.decode(comm.recv(size, socket.MSG_WAITALL))

def send(req_id, body):
    frame = msgspec.msgpack.encode([req_id, body])
    comm.sendall(len(frame).to_bytes(4, "big") + frame)

receive()
error = {"language": "go", "error_types": ["*net.OpError"], "message": "refused"}
send(1, {"type": "MaskSecret", "value": "hunter2-hunter2"})
receive()
send(2, {"type": "EvaluateRetryPolicy", "error": error, "ref": {"path": sys.argv[1]}})
decision = receive()[1]
send(3, {
    "type": "RetryTask",
    "state": "up_for_retry",
    "end_date": "2026-01-02T03:04:05Z",
    "retry_delay_seconds": decision["retry_delay_seconds"],
    "retry_reason": decision["reason"] + " hunter2-hunter2",
})
receive()
"""


@pytest.mark.enable_redact
@patch("airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False)
def test_a_runtime_retries_as_its_python_retry_policy_decides(_, make_ti_context_dict):
    ti = _make_ti()
    reports: list[dict[str, Any]] = []

    def handle_request(request: httpx2.Request) -> httpx2.Response:
        if request.url.path.endswith("/run"):
            return httpx2.Response(200, json={**make_ti_context_dict(), "should_retry": True})
        if request.url.path.endswith("/state"):
            reports.append(json.loads(request.content))
        return httpx2.Response(204)

    reset_secrets_masker()
    try:
        proc = _PopenActivitySubprocess.start(
            what=ti,
            dag_rel_path="bundle",
            bundle_info=FAKE_BUNDLE,
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            command=[sys.executable, "-c", _RUNTIME_WITH_A_RETRY_POLICY, f"{__name__}.slow_down_policy"],
            subprocess_logs_to_stdout=False,
        )
        exit_code = proc.wait()
    finally:
        reset_secrets_masker()

    assert exit_code == 0
    [report] = reports
    assert (report["state"], report["retry_delay_seconds"]) == ("up_for_retry", 2.0)
    assert report["retry_reason"] == "slow down ***"


class TestPopenActivitySubprocessRetryPolicyCap:
    """``execution_timeout`` caps a retry policy call, so that the runtime can still send its final state."""

    _CLEANUP = 60.0

    @pytest.fixture
    def now(self):
        with (
            patch("airflow.sdk.coordinators._subprocess.time", autospec=True) as clock,
            patch("airflow.sdk.execution_time.supervisor.time", new=clock),
        ):
            clock.monotonic.return_value = 1000.0
            yield clock.monotonic

    @pytest.fixture
    def make_proc(self, make_ti_context):
        procs: list[_PopenActivitySubprocess] = []

        def make(**caps: float) -> tuple[_PopenActivitySubprocess, _FallbackSidecar]:
            ti = _make_ti()
            process = MagicMock(spec=ProcessTracker)
            process.pid = 12345
            proc = _PopenActivitySubprocess(
                id=ti.id,
                pid=12345,
                process=process,
                process_log=structlog.get_logger(logger_name="task"),
                stdin=MagicMock(spec=socket.socket),
                client=MagicMock(spec=Client),
                comm_server=MagicMock(spec=socket.socket),
                logs_server=MagicMock(spec=socket.socket),
                is_dag_definition=True,
            )
            proc.ti = ti  # type: ignore[assignment]
            proc._open_sockets[proc.stdin] = "requests"
            sidecar = _FallbackSidecar(BaseXCom)
            proc._sidecar_client = sidecar  # type: ignore[assignment]
            proc._prepare_ti_context(ti, make_ti_context(dag_id=ti.dag_id, run_id=ti.run_id, max_tries=2))
            for name, value in caps.items():
                setattr(proc, name, value)
            self._request(proc, 7)
            procs.append(proc)
            return proc, sidecar

        yield make
        for proc in procs:
            proc.selector.close()

    @staticmethod
    def _request(proc: _PopenActivitySubprocess, req_id: int) -> None:
        error = LangSdkError(language="java", error_types=["java.io.IOException"], message="x", stack=None)
        ref = PythonRetryPolicyRef(path=f"{__name__}.slow_down_policy")
        proc._handle_request(EvaluateRetryPolicy(error=error, ref=ref), log, req_id)

    @staticmethod
    def _service(proc: _PopenActivitySubprocess, exit_code: int | None = None) -> None:
        with patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=exit_code):
            proc._service_subprocess(max_wait_time=0.1)

    @staticmethod
    def _answer(proc: _PopenActivitySubprocess) -> tuple[Any, Any]:
        body = _sent_body(proc)
        return body["action"], body["reason"]

    @pytest.mark.parametrize("cap", ["_execution_timeout_enforce_at", "_execution_timeout_sigkill_at"])
    @pytest.mark.parametrize("due_in", [3.0, -1.0], ids=["at-the-cap", "past-the-cap"])
    def test_a_request_with_no_time_left_does_not_reach_the_sidecar(self, now, make_proc, cap, due_in):
        proc, sidecar = make_proc(**{cap: now() + due_in})

        assert self._answer(proc) == ("default", "retry policy cut short by execution_timeout")
        assert sidecar.calls == []

    def test_a_request_with_time_left_after_the_sigterm_reaches_the_sidecar(self, now, make_proc):
        proc, sidecar = make_proc(_execution_timeout_sigkill_at=now() + 3.1)

        assert len(sidecar.calls) == 1

    def test_cuts_a_pending_call_short_before_the_supervisor_stops_the_task(self, now, make_proc):
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = now() + 10.0

        self._service(proc)
        assert len(sidecar.calls) == 1
        assert 6.9 < proc._retry_cap_due_in() <= 7.0

        now.return_value += 7.0
        self._service(proc)

        assert self._answer(proc) == ("default", "retry policy cut short by execution_timeout")
        assert sidecar.calls == []

    def test_cuts_a_pending_call_short_before_sigkill_after_the_sigterm(self, now, make_proc):
        """The kill of ``execution_timeout`` services the task while it waits, so the task is already stopping."""
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = None
        proc._execution_timeout_sigkill_at = now() + self._CLEANUP
        proc._task_stopping = True
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        client.has_pending.return_value = True
        client.next_deadline.return_value = math.inf

        now.return_value += self._CLEANUP - 3.5
        self._service(proc)
        client.cancel_all.assert_not_called()

        now.return_value += 0.5
        self._service(proc)

        client.cancel_all.assert_called_once_with(
            SidecarEvaluateRetryPolicy,
            SidecarCallFailed(error="execution_timeout is about to stop the task", kind="cut_short"),
        )

    def test_leaves_a_call_alone_without_execution_timeout(self, now, make_proc):
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = None

        now.return_value += 100
        self._service(proc)

        assert proc._retry_cap_due_in() == math.inf
        assert len(sidecar.calls) == 1

    def test_a_call_has_no_cap_once_the_server_has_terminated_the_task(self, now, make_proc):
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = now() + 1.0
        proc._terminal_state = SERVER_TERMINATED

        now.return_value += 100
        self._service(proc)

        assert proc._retry_cap_due_in() == math.inf
        assert len(sidecar.calls) == 1

    def test_a_kill_that_execution_timeout_did_not_start_has_no_cap(self, now, make_proc):
        """Such a kill, like a stop by the server or an interrupt, leaves the runtime its own time."""
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = None
        proc._task_stopping = True

        now.return_value += 100
        self._service(proc)

        assert proc._retry_cap_due_in() == math.inf
        assert len(sidecar.calls) == 1

    def test_a_call_that_the_sidecar_answered_is_not_cut_short(self, now, make_proc):
        proc, sidecar = make_proc()
        stop_at = proc._execution_timeout_enforce_at = now() + 10.0
        sidecar.answer_next()
        cast("MagicMock", proc.stdin).sendall.reset_mock()

        now.return_value += 100
        self._service(proc)

        cast("MagicMock", proc.stdin).sendall.assert_not_called()
        assert proc._execution_timeout_enforce_at == stop_at

    def test_a_call_that_failed_is_not_cut_short_afterwards(self, now, make_proc):
        proc, sidecar = make_proc()
        stop_at = proc._execution_timeout_enforce_at = now() + 10.0
        sidecar.fail_all("The Python sidecar exited")
        cast("MagicMock", proc.stdin).sendall.reset_mock()

        now.return_value += 100
        self._service(proc)

        cast("MagicMock", proc.stdin).sendall.assert_not_called()
        assert proc._execution_timeout_enforce_at == stop_at

    def test_a_cut_that_fails_does_not_stop_the_task_loop(self, now, make_proc, captured_logs):
        proc, _ = make_proc()
        proc._execution_timeout_enforce_at = now() + 1.0
        client = proc._sidecar_client = create_autospec(SidecarClient, instance=True)
        client.has_pending.return_value = True
        client.next_deadline.return_value = math.inf
        client.cancel_all.side_effect = PermissionError("not allowed")

        self._service(proc)

        assert any(entry["event"] == "Failed to stop evaluating the retry policy" for entry in captured_logs)

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_wakes_in_time_to_cut_the_call_short(self, mock_service, now, make_proc):
        proc, _ = make_proc()
        proc._execution_timeout_enforce_at = now() + 5.0

        proc._service_subprocess(max_wait_time=60.0)
        proc._service_subprocess(max_wait_time=1.0)

        assert [round(call.args[1], 1) for call in mock_service.call_args_list] == [2.0, 1.0]

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_a_kill_wakes_at_the_deadline_of_the_sidecar_while_a_call_is_pending(
        self, mock_service, now, make_proc
    ):
        proc, sidecar = make_proc()
        proc._execution_timeout_sigkill_at = now() + self._CLEANUP
        sidecar.deadline = now() + 5.0

        proc._service_subprocess(max_wait_time=self._CLEANUP)

        assert mock_service.call_args.args[1] == 5.0

    @patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None)
    def test_waits_as_asked_when_no_call_is_pending(self, mock_service, now, make_proc):
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = now() + 13.0
        sidecar.answer_next()

        proc._service_subprocess(max_wait_time=60.0)

        assert mock_service.call_args.args[1] == 60.0

    def test_every_pending_call_is_cut_short(self, now, make_proc):
        proc, sidecar = make_proc()
        self._request(proc, 8)
        proc._execution_timeout_enforce_at = now() + 3.0

        self._service(proc)

        assert cast("MagicMock", proc.stdin).sendall.call_count == 2
        assert sidecar.calls == []

    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    @patch.object(ActivitySubprocess, "_send_heartbeat_if_needed", autospec=True)
    def test_a_heartbeat_that_outlasts_the_cap_does_not_cost_the_runtime_its_answer(
        self, mock_heartbeat, mock_kill, now, make_proc
    ):
        proc, _ = make_proc()
        proc._execution_timeout_enforce_at = now() + 4.0
        answered_at_kill: list[bool] = []

        def hold_the_loop(_):
            now.return_value += 6.0 if mock_heartbeat.call_count == 1 else 1.0

        def end_the_task(*args, **kwargs):
            answered_at_kill.append(cast("MagicMock", proc.stdin).sendall.called)
            proc._exit_code = -signal.SIGTERM
            proc._open_sockets.clear()

        mock_heartbeat.side_effect = hold_the_loop
        mock_kill.side_effect = end_the_task
        started_at = now()
        with patch.object(ActivitySubprocess, "_service_subprocess", autospec=True, return_value=None):
            proc._monitor_subprocess()

        assert self._answer(proc) == ("default", "retry policy cut short by execution_timeout")
        assert answered_at_kill == [True]
        # The SIGTERM comes the whole margin after the late answer, not right after it.
        assert now() - started_at == 6.0 + 3.0

    @patch.object(_PopenActivitySubprocess, "kill", autospec=True)
    def test_requests_after_a_late_cut_do_not_put_the_sigterm_off_again(self, mock_kill, now, make_proc):
        proc, _ = make_proc()
        proc._execution_timeout_enforce_at = now() - 1.0
        self._service(proc)
        proc._handle_execution_timeout_if_needed()
        stop_at = proc._execution_timeout_enforce_at
        assert stop_at == now() + 3.0

        now.return_value += 1.0
        self._request(proc, 8)
        self._service(proc)
        proc._handle_execution_timeout_if_needed()

        assert proc._execution_timeout_enforce_at == stop_at
        mock_kill.assert_not_called()

        now.return_value += 2.0
        proc._handle_execution_timeout_if_needed()
        mock_kill.assert_called_once()

    def test_a_pending_call_is_dropped_once_the_runtime_has_exited(self, now, make_proc):
        """Nobody can read its answer, and closing the sidecar would wait for it."""
        proc, sidecar = make_proc()

        self._service(proc, exit_code=1)

        assert sidecar.calls == []

    @pytest.mark.parametrize(("pending", "checked"), [(True, True), (False, False)])
    def test_a_stuck_sidecar_is_replaced_while_a_task_being_stopped_waits_for_its_decision(
        self, now, make_proc, pending, checked
    ):
        proc, sidecar = make_proc()
        proc._execution_timeout_enforce_at = None
        proc._task_stopping = True
        if not pending:
            sidecar.answer_next()

        with patch.object(_FallbackSidecar, "check_deadlines", autospec=True) as check_deadlines:
            self._service(proc)

        assert check_deadlines.called is checked


class TestResolveArtifactBundle:
    """Execute-time resolution of the Dag bundle holding the artifacts."""

    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    def test_unset_name_uses_the_task_bundle(self, mock_initialize, tmp_path):
        resolved = _make_bundle(tmp_path, version="v3")
        mock_initialize.return_value = resolved
        coordinator = _StubSubprocessCoordinator(command=["x"])
        bundle_info = BundleInfo(name="dags", version="v3", version_data={"k": "v"})

        assert coordinator._resolve_artifact_bundle(bundle_info, log) is resolved
        mock_initialize.assert_called_once_with(bundle_info)

    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    def test_version_less_bundle_is_rematerialized_at_its_current_version(self, mock_initialize, tmp_path):
        """A bundle resolved without a version is re-resolved at the version current now.

        Otherwise the subprocess reads the bundle's shared mutable checkout, which no
        version lock can protect and which another task's refresh can reset underneath it.
        """
        shared_checkout = tmp_path / "tracking_repo"
        shared_checkout.mkdir()
        pinned_tree = tmp_path / "versions" / "sha-abc"
        pinned_tree.mkdir(parents=True)

        unpinned = _make_bundle(shared_checkout)
        unpinned.get_current_version.return_value = BundleVersion(version="sha-abc", data={"k": "v"})
        pinned = _make_bundle(pinned_tree, version="sha-abc")
        mock_initialize.side_effect = [unpinned, pinned]

        coordinator = _StubSubprocessCoordinator(command=["x"], task_handler_bundle_name="artifacts")

        assert coordinator._resolve_artifact_bundle(MagicMock(spec=BundleInfo), log) is pinned
        assert mock_initialize.call_args_list == [
            call(BundleInfo(name="artifacts")),
            call(BundleInfo(name="artifacts", version="sha-abc", version_data={"k": "v"})),
        ]

    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    def test_unversioned_bundle_keeps_its_single_path(self, mock_initialize, tmp_path):
        resolved = _make_bundle(tmp_path)
        resolved.get_current_version.return_value = None
        mock_initialize.return_value = resolved

        coordinator = _StubSubprocessCoordinator(command=["x"], task_handler_bundle_name="artifacts")

        assert coordinator._resolve_artifact_bundle(MagicMock(spec=BundleInfo), log) is resolved
        mock_initialize.assert_called_once_with(BundleInfo(name="artifacts"))

    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    def test_missing_resolved_path_raises(self, mock_initialize, tmp_path):
        mock_initialize.return_value = _make_bundle(tmp_path / "nope", version="v1")
        coordinator = _StubSubprocessCoordinator(command=["x"], task_handler_bundle_name="artifacts")

        with pytest.raises(TaskLaunchError, match="does not exist"):
            coordinator._resolve_artifact_bundle(MagicMock(spec=BundleInfo), log)


class _MissingArtifactCoordinator(_StubSubprocessCoordinator):
    def _build_execute_task_command(self, *, what):
        raise FileNotFoundError("cannot find a JAR with Main-Class metadata in /bundle")


class _BrokenCoordinator(_StubSubprocessCoordinator):
    def _build_execute_task_command(self, *, what):
        raise RuntimeError("coordinator bug")


def _connect_without_output(servers, drains, proc, **kwargs):
    """Stand in for _accept_connections when the runtime connects without writing anything."""
    accepted = {server: MagicMock(spec=socket.socket) for server in servers.values()}
    return accepted, {soc: b"" for soc in drains.values()}


class TestExecuteTaskLaunchFailure:
    """A task whose runtime cannot be launched fails with TaskLaunchError, so the supervisor reports it."""

    @pytest.mark.usefixtures("artifact_bundle")
    def test_fails_with_a_retry_when_the_artifact_cannot_be_found(self, mock_client):
        coordinator = _MissingArtifactCoordinator(command=["/runtime"])

        with pytest.raises(TaskLaunchError, match="cannot find a JAR with Main-Class metadata") as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert raised.value.retryable is True
        assert isinstance(raised.value.__cause__, FileNotFoundError)

    @pytest.mark.usefixtures("artifact_bundle")
    def test_fails_without_a_retry_for_a_coordinator_bug(self, mock_client):
        coordinator = _BrokenCoordinator(command=["/runtime"])

        with pytest.raises(TaskLaunchError, match="coordinator bug") as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert raised.value.retryable is False
        assert isinstance(raised.value.__cause__, RuntimeError)

    @patch(
        "airflow.sdk.execution_time.bundles.initialize_ti_bundle",
        autospec=True,
        side_effect=RuntimeError("Error cloning repository"),
    )
    def test_fails_with_a_retry_when_the_artifact_bundle_cannot_be_read(self, _, mock_client):
        coordinator = _StubSubprocessCoordinator(command=["/runtime"], task_handler_bundle_name="artifacts")

        with pytest.raises(
            TaskLaunchError, match="Dag bundle 'artifacts' cannot be read: Error cloning repository"
        ) as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert raised.value.retryable is True
        assert coordinator.recorded_roots == []

    @pytest.mark.usefixtures("artifact_bundle")
    @pytest.mark.parametrize(
        ("script", "startup_timeout", "reason", "output"),
        [
            pytest.param(
                "echo 'cannot load main class' >&2; exit 3",
                10.0,
                "exited with 3",
                "cannot load main class",
                id="exits",
            ),
            pytest.param(
                "echo 'still starting' >&2; sleep 30",
                0.5,
                "did not connect",
                "still starting",
                id="times-out",
            ),
        ],
    )
    def test_fails_with_a_retry_and_logs_the_runtime_output_when_the_runtime_does_not_connect(
        self, mock_client, captured_logs, script, startup_timeout, reason, output
    ):
        coordinator = _StubSubprocessCoordinator(
            command=["sh", "-c", script], task_startup_timeout=startup_timeout
        )

        with pytest.raises(TaskLaunchError, match=reason) as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert raised.value.retryable is True
        # The output belongs in the task log as its own lines, not folded into the message.
        assert "\n" not in str(raised.value)
        assert ("task.stderr", "error", output) in [
            (entry.get("logger"), entry["level"], entry["event"]) for entry in captured_logs
        ]
        mock_client.task_instances.start.assert_not_called()

    @pytest.mark.usefixtures("artifact_bundle")
    @pytest.mark.parametrize(
        ("executable", "expected"),
        [
            pytest.param(False, "No such file or directory", id="missing"),
            pytest.param(True, "Permission denied", id="not-executable"),
        ],
    )
    def test_fails_with_a_retry_when_the_runtime_cannot_be_executed(
        self, mock_client, tmp_path, executable, expected
    ):
        runtime = tmp_path / "runtime"
        if executable:
            runtime.write_text("#!/bin/sh\n")
            runtime.chmod(0o644)
        coordinator = _StubSubprocessCoordinator(command=[str(runtime)])

        with pytest.raises(TaskLaunchError) as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        message = str(raised.value)
        assert message == f"The runtime cannot start: {raised.value.__cause__}"
        assert expected in message
        assert str(runtime) in message
        assert raised.value.retryable is True
        assert isinstance(raised.value.__cause__, OSError)
        mock_client.task_instances.start.assert_not_called()

    @pytest.mark.usefixtures("artifact_bundle")
    def test_fails_without_a_retry_for_a_schema_version_the_worker_does_not_support(self, mock_client):
        coordinator = _StubSubprocessCoordinator(command=["/runtime"], schema_version="1999-01-01")

        with pytest.raises(TaskLaunchError) as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert str(raised.value).startswith(
            "The runtime uses supervisor schema version '1999-01-01', which this worker's Task SDK "
            "does not support."
        )
        assert raised.value.retryable is False
        mock_client.task_instances.start.assert_not_called()

    @pytest.mark.usefixtures("artifact_bundle")
    @conf_vars({("core", "default_task_execution_timeout"): "abc"})
    @patch.object(_PopenActivitySubprocess, "start", autospec=True)
    def test_fails_without_a_retry_for_a_worker_default_execution_timeout_that_is_not_a_number(
        self, mock_start, mock_client
    ):
        coordinator = _StubSubprocessCoordinator(command=["/runtime"])

        with pytest.raises(TaskLaunchError, match="default_task_execution_timeout") as raised:
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        assert raised.value.retryable is False
        assert isinstance(raised.value.__cause__, AirflowConfigException)
        mock_start.assert_not_called()
        mock_client.task_instances.start.assert_not_called()

    @pytest.mark.usefixtures("artifact_bundle")
    @pytest.mark.parametrize(
        ("failing", "expected"),
        [
            pytest.param("_register_pipe_readers", TaskLaunchError, id="registering-the-pipes"),
            pytest.param("_on_child_started", RuntimeError, id="starting-the-task-instance"),
        ],
    )
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    def test_releases_the_runtime_sockets_when_the_launch_fails_after_they_are_open(
        self, mock_accept, mock_client, failing, expected
    ):
        """The sockets stay with the tracker until 'self' has taken them over, so nothing leaks."""
        mock_accept.side_effect = _connect_without_output
        registered: list = []

        def record(_self, *socks, data):
            registered.extend(socks)
            if failing == "_register_pipe_readers":
                raise RuntimeError("boom")

        coordinator = _StubSubprocessCoordinator(command=["sleep", "30"])

        with (
            patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True, side_effect=record),
            patch.object(
                ActivitySubprocess, "_on_child_started", autospec=True, side_effect=RuntimeError("boom")
            ),
            pytest.raises(expected, match="boom"),
        ):
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )

        # _register_pipe_readers takes stdout and stderr, then the accepted comm and logs connections.
        stdout, stderr, *connections = registered
        assert (stdout.fileno(), stderr.fileno()) == (-1, -1)
        for connection in connections:
            connection.close.assert_called()

    @pytest.mark.usefixtures("artifact_bundle")
    @patch.object(
        ActivitySubprocess, "_on_child_started", autospec=True, side_effect=RuntimeError("API unreachable")
    )
    @patch.object(ActivitySubprocess, "_register_pipe_readers", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess._accept_connections", autospec=True)
    def test_does_not_turn_a_failure_after_the_launch_into_a_launch_error(
        self, mock_accept, _, __, mock_client
    ):
        mock_accept.side_effect = _connect_without_output
        coordinator = _StubSubprocessCoordinator(command=["sleep", "30"])

        with pytest.raises(RuntimeError, match="^API unreachable$"):
            coordinator.execute_task(
                what=_make_ti(),
                dag_rel_path="dag.py",
                bundle_info=BundleInfo(name="dags"),
                client=mock_client,
                subprocess_logs_to_stdout=False,
            )


class TestExecuteTaskBundleWiring:
    """execute_task passes the task bundle, forwards resolved roots, and holds the version lock."""

    @patch("airflow.sdk.coordinators._subprocess.BundleVersionLock", autospec=True)
    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    @patch.object(_PopenActivitySubprocess, "start", autospec=True)
    def test_task_bundle_mode_binds_forwards_roots_and_locks(
        self, mock_start, mock_initialize, mock_lock, mock_client, tmp_path
    ):
        mock_initialize.return_value = _make_bundle(tmp_path, version="v9")
        mock_start.return_value.wait.return_value = 0

        coordinator = _StubSubprocessCoordinator(command=["/runtime"])
        bundle_info = BundleInfo(name="dags", version="v9")

        coordinator.execute_task(
            what=_make_ti(),
            dag_rel_path="dag.py",
            bundle_info=bundle_info,
            client=mock_client,
            subprocess_logs_to_stdout=False,
        )

        mock_initialize.assert_called_once_with(bundle_info)
        assert coordinator.recorded_roots == [[tmp_path]]
        mock_lock.assert_called_once_with(bundle_name="dags", bundle_version="v9")
        mock_lock.return_value.__enter__.assert_called_once()
        mock_lock.return_value.__exit__.assert_called_once()

    @patch("airflow.sdk.coordinators._subprocess.BundleVersionLock", autospec=True)
    @patch("airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True)
    @patch.object(_PopenActivitySubprocess, "start", autospec=True)
    def test_named_bundle_mode_locks_the_tree_it_scans(
        self, mock_start, mock_initialize, mock_lock, mock_client, tmp_path
    ):
        """The lock names the pinned version whose tree is handed to the subprocess."""
        pinned_tree = tmp_path / "versions" / "sha-abc"
        pinned_tree.mkdir(parents=True)

        unpinned = _make_bundle(tmp_path, name="artifacts")
        unpinned.get_current_version.return_value = BundleVersion(version="sha-abc", data=None)
        pinned = _make_bundle(pinned_tree, version="sha-abc", name="artifacts")
        mock_initialize.side_effect = [unpinned, pinned]
        mock_start.return_value.wait.return_value = 0

        coordinator = _StubSubprocessCoordinator(command=["/runtime"], task_handler_bundle_name="artifacts")

        coordinator.execute_task(
            what=_make_ti(),
            dag_rel_path="dag.py",
            bundle_info=BundleInfo(name="dags", version="v9"),
            client=mock_client,
            subprocess_logs_to_stdout=False,
        )

        assert coordinator.recorded_roots == [[pinned_tree]]
        mock_lock.assert_called_once_with(bundle_name="artifacts", bundle_version="sha-abc")


@attrs.define(kw_only=True)
class _NativeStubCoordinator(_StubSubprocessCoordinator):
    """Runs native Dag files, recording the roots and the Dag files its command builder is given."""

    recorded_dag_files: list[pathlib.Path] = attrs.field(init=False, factory=list)
    scans: int = attrs.field(init=False, default=0)

    def _build_execute_task_command(self, *, what):
        self.scans += 1
        return super()._build_execute_task_command(what=what)

    def _build_dag_file_command(self, *, what, path):
        self.recorded_roots.append(list(self._get_scan_roots()))
        self.recorded_dag_files.append(path)
        return [*self.command, os.fspath(path)], self.schema_version


@attrs.define(kw_only=True)
class _BrokenNativeCoordinator(_NativeStubCoordinator):
    error: Exception

    def _build_dag_file_command(self, *, what, path):
        raise self.error


@attrs.define(kw_only=True)
class _OtherStubCoordinator(_StubSubprocessCoordinator):
    """A coordinator of another class than the one that runs native Dag files."""


class _NativeDagImporter(CoordinatorDagImporter):
    coordinator_classpath = f"{__name__}._NativeStubCoordinator"
    artifact_suffix = ".native"
    supported_extensions = [".native"]

    def get_source_code(self, definition, dag_id: str | None = None) -> DagSourceCode:
        return DagSourceCode("", "native")


class _UnloadableDagImporter(_NativeDagImporter):
    coordinator_classpath = "nonexistent.module.Coordinator"


@contextlib.contextmanager
def _native_dag_files(*keys: str, mapping: dict[str, str] | None = None):
    """Make ``.native`` files native Dag files, with a _NativeStubCoordinator configured for each key."""
    config = {
        ("sdk", "coordinators"): json.dumps(
            {
                key: {"classpath": f"{__name__}._NativeStubCoordinator", "kwargs": {"command": ["/runtime"]}}
                for key in keys
            }
        )
    }
    if mapping is not None:
        config[("sdk", "dag_bundle_to_coordinator")] = json.dumps(mapping)
    with conf_vars(config):
        reset_importer_registry()
        yield


@patch(
    "airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS", (f"{__name__}._NativeDagImporter",)
)
class TestExecuteTaskNativeDagFile:
    """A task of a native Dag runs its own Dag file at the version of the run, with no scan."""

    BUNDLE_INFO = BundleInfo(name="dags", version="v9")

    def test_native_classification_uses_accepted_bundle_config_when_command_fails(self, tmp_path):
        config_file = tmp_path / "bundles.json"
        config_file.write_text(
            json.dumps(
                [
                    {
                        "name": "dags",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": str(tmp_path)},
                    }
                ]
            )
        )
        with (
            _native_dag_files("native"),
            conf_vars(
                {
                    ("core", "load_examples"): "False",
                    ("dag_processor", "dag_bundle_config_list"): None,
                    ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                }
            ),
        ):
            DagBundlesManager()
            config_file.unlink()
            coordinator = _NativeStubCoordinator(command=["/runtime"])
            assert coordinator._is_native_dag_file("dag.native", "dags")

    @pytest.fixture(autouse=True)
    def _clean_registry(self):
        reset_importer_registry()
        yield
        reset_importer_registry()

    @pytest.fixture
    def bundle(self, tmp_path):
        """The task's Dag bundle, resolved at version v9 to a directory that holds one native Dag file."""
        (tmp_path / "sub").mkdir()
        (tmp_path / "sub" / "dag.native").write_text("")
        (tmp_path / "dir.native").mkdir()
        return _make_bundle(tmp_path, version="v9")

    @pytest.fixture
    def mock_initialize(self, bundle):
        with patch(
            "airflow.sdk.execution_time.bundles.initialize_ti_bundle", autospec=True, return_value=bundle
        ) as m:
            yield m

    @pytest.fixture
    def mock_lock(self):
        with patch("airflow.sdk.coordinators._subprocess.BundleVersionLock", autospec=True) as mock_lock:
            yield mock_lock

    @pytest.fixture
    def mock_start(self):
        with patch.object(_PopenActivitySubprocess, "start", autospec=True) as mock_start:
            mock_start.return_value.wait.return_value = 0
            yield mock_start

    def _execute(self, coordinator, client, *, rel_path="sub/dag.native", bundle_info=BUNDLE_INFO):
        return coordinator.execute_task(
            what=_make_ti(),
            dag_rel_path=rel_path,
            bundle_info=bundle_info,
            client=client,
            subprocess_logs_to_stdout=False,
        )

    @pytest.mark.usefixtures("mock_initialize")
    def test_runs_the_dag_file_at_the_version_of_the_run_without_a_scan(
        self, mock_start, mock_lock, mock_initialize, mock_client, tmp_path
    ):
        coordinator = _NativeStubCoordinator(command=["/runtime"], schema_version="2026-06-16")

        with _native_dag_files("native"):
            result = self._execute(coordinator, mock_client)

        dag_file = tmp_path / "sub" / "dag.native"
        mock_initialize.assert_called_once_with(self.BUNDLE_INFO)
        assert coordinator.recorded_dag_files == [dag_file]
        assert coordinator.recorded_roots == [[tmp_path]]
        assert coordinator.scans == 0
        assert coordinator._active_scan_roots is None
        mock_lock.assert_called_once_with(bundle_name="dags", bundle_version="v9")
        mock_lock.return_value.__exit__.assert_called_once()
        assert mock_start.call_args.kwargs["command"] == ["/runtime", os.fspath(dag_file)]
        assert mock_start.call_args.kwargs["subprocess_schema_version"] == "2026-06-16"
        assert mock_start.call_args.kwargs["is_dag_definition"] is True
        assert result.exit_code == 0

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    def test_does_not_read_the_artifact_bundle_of_the_coordinator(self, mock_initialize, mock_client):
        coordinator = _NativeStubCoordinator(command=["/runtime"], task_handler_bundle_name="artifacts")

        with _native_dag_files("native"):
            self._execute(coordinator, mock_client)

        mock_initialize.assert_called_once_with(self.BUNDLE_INFO)

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    def test_pins_a_run_without_a_version_to_the_current_version(
        self, mock_initialize, mock_lock, mock_client, tmp_path
    ):
        pinned_tree = tmp_path / "versions" / "sha-abc"
        (pinned_tree / "sub").mkdir(parents=True)
        (pinned_tree / "sub" / "dag.native").write_text("")
        unpinned = _make_bundle(tmp_path, version=None)
        unpinned.get_current_version.return_value = BundleVersion(version="sha-abc", data=None)
        pinned = _make_bundle(pinned_tree, version="sha-abc")
        mock_initialize.side_effect = [unpinned, pinned]
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"):
            self._execute(coordinator, mock_client, bundle_info=BundleInfo(name="dags"))

        assert coordinator.recorded_dag_files == [pinned_tree / "sub" / "dag.native"]
        mock_lock.assert_called_once_with(bundle_name="dags", bundle_version="sha-abc")

    @pytest.mark.usefixtures("mock_initialize", "mock_lock")
    @pytest.mark.parametrize(
        "mapping",
        [
            pytest.param(None, id="no-entry-for-the-bundle"),
            pytest.param({"dags": "first"}, id="entry-for-another-coordinator"),
        ],
    )
    @patch.object(CoordinatorDagImporter, "get_parsing_coordinator", autospec=True)
    def test_runs_on_a_coordinator_that_does_not_parse_the_bundle(
        self, mock_get_parsing_coordinator, mock_start, mock_client, tmp_path, mapping
    ):
        queue_coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("first", "second", mapping=mapping):
            self._execute(queue_coordinator, mock_client)

        mock_get_parsing_coordinator.assert_not_called()
        assert queue_coordinator.recorded_dag_files == [tmp_path / "sub" / "dag.native"]
        mock_start.assert_called_once()

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    def test_fails_without_a_retry_for_a_coordinator_of_another_class(self, mock_initialize, mock_client):
        coordinator = _OtherStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is False
        assert str(raised.value) == (
            "'sub/dag.native' is a native Dag file that a _NativeStubCoordinator runs, but the task's queue "
            "routes it to a _OtherStubCoordinator. Route the queue to a _NativeStubCoordinator in "
            "[sdk] queue_to_coordinator."
        )
        mock_initialize.assert_not_called()

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    @patch(
        "airflow.sdk.coordinators._subprocess.find_claiming_importer",
        return_value=_UnloadableDagImporter(bundle_name="dags"),
    )
    def test_fails_without_a_retry_when_the_coordinator_class_cannot_be_loaded(
        self, _, mock_initialize, mock_client
    ):
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is False
        assert str(raised.value).startswith(
            "'sub/dag.native' is a native Dag file, but its coordinator class "
            "'nonexistent.module.Coordinator' cannot be loaded: "
        )
        assert isinstance(raised.value.__cause__, ImportError)
        mock_initialize.assert_not_called()

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    @pytest.mark.parametrize("rel_path", ["sub/dag.native", "dag.py"])
    def test_fails_without_a_retry_when_the_dag_importers_cannot_be_built(
        self, mock_initialize, mock_client, rel_path
    ):
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with (
            patch(
                "airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS",
                ("nonexistent.module.Importer",),
            ),
            _native_dag_files("native"),
            pytest.raises(TaskLaunchError) as raised,
        ):
            self._execute(coordinator, mock_client, rel_path=rel_path)

        assert raised.value.retryable is False
        assert str(raised.value).startswith(
            f"Cannot tell whether {rel_path!r} is a native Dag file, because the Dag importers of "
            "Dag bundle 'dags' cannot be built: "
        )
        assert isinstance(raised.value.__cause__, RuntimeError)
        assert coordinator.scans == 0
        mock_initialize.assert_not_called()

    @pytest.mark.usefixtures("mock_start", "mock_lock", "mock_initialize")
    @pytest.mark.parametrize(
        "rel_path", ["sub/gone.native", "dir.native", "/sub/dag.native", "../dag.native"]
    )
    def test_fails_with_a_retry_for_a_file_that_is_not_in_the_bundle(self, mock_client, rel_path):
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client, rel_path=rel_path)

        assert raised.value.retryable is True
        assert (
            str(raised.value) == f"Dag file {rel_path!r} is not a file in Dag bundle 'dags' at version 'v9'"
        )
        assert coordinator.recorded_dag_files == []

    @pytest.mark.usefixtures("mock_start", "mock_lock", "mock_initialize")
    @patch("airflow.sdk.coordinators._subprocess._is_file_in_bundle", side_effect=PermissionError("denied"))
    def test_fails_with_a_retry_when_the_dag_file_cannot_be_read(self, _, mock_client):
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is True
        assert str(raised.value) == (
            "Dag file 'sub/dag.native' in Dag bundle 'dags' at version 'v9' cannot be read: denied"
        )
        assert coordinator.recorded_dag_files == []

    @pytest.mark.usefixtures("mock_start", "mock_lock", "mock_initialize")
    @pytest.mark.parametrize(
        ("error", "retryable"),
        [
            pytest.param(ValueError("no Main-Class"), True, id="cannot-run"),
            pytest.param(RuntimeError("no Main-Class"), False, id="coordinator-bug"),
        ],
    )
    def test_fails_when_the_dag_file_cannot_run(self, mock_client, error, retryable):
        coordinator = _BrokenNativeCoordinator(command=["/runtime"], error=error)

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is retryable
        assert str(raised.value) == (
            "Dag file 'sub/dag.native' in Dag bundle 'dags' at version 'v9' cannot run: no Main-Class"
        )
        assert raised.value.__cause__ is error

    @pytest.mark.usefixtures("mock_start", "mock_lock", "mock_initialize")
    def test_keeps_the_launch_error_of_the_dag_file_command(self, mock_client):
        error = TaskLaunchError("wrong runtime", retryable=False)
        coordinator = _BrokenNativeCoordinator(command=["/runtime"], error=error)

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value is error

    @pytest.mark.usefixtures("mock_start", "mock_lock", "mock_initialize")
    def test_fails_without_a_retry_for_a_schema_version_the_worker_does_not_support(self, mock_client):
        coordinator = _NativeStubCoordinator(command=["/runtime"], schema_version="1999-01-01")

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is False
        assert str(raised.value).startswith(
            "The runtime uses supervisor schema version '1999-01-01', which this worker's Task SDK "
            "does not support."
        )

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    @pytest.mark.parametrize(
        ("resolve", "expected"),
        [
            pytest.param(OSError("denied"), "Dag bundle 'dags' cannot be read: denied", id="not-resolved"),
            pytest.param(
                None,
                "Dag bundle 'dags' cannot be read: it resolved to {missing}, which does not exist.",
                id="gone",
            ),
        ],
    )
    def test_fails_with_a_retry_when_the_bundle_cannot_be_read(
        self, mock_initialize, mock_client, tmp_path, resolve, expected
    ):
        missing = tmp_path / "gone"
        if resolve is not None:
            mock_initialize.side_effect = resolve
        else:
            mock_initialize.return_value = MagicMock(path=missing, version="v9")
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is True
        assert str(raised.value) == expected.format(missing=missing)

    @pytest.mark.usefixtures("mock_start", "mock_lock")
    def test_fails_with_a_retry_when_the_bundle_path_cannot_be_inspected(self, mock_initialize, mock_client):
        path = MagicMock(spec=pathlib.Path)
        path.stat.side_effect = PermissionError("denied")
        mock_initialize.return_value = MagicMock(path=path, version="v9")
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"), pytest.raises(TaskLaunchError) as raised:
            self._execute(coordinator, mock_client)

        assert raised.value.retryable is True
        assert str(raised.value) == "Dag bundle 'dags' cannot be read: denied"

    @pytest.mark.usefixtures("mock_lock", "artifact_bundle")
    @pytest.mark.parametrize("rel_path", ["dag.py", "sub/dag.native.py", "sub/dag"])
    def test_a_file_that_is_not_native_scans_the_bundle(self, mock_start, mock_client, rel_path):
        coordinator = _NativeStubCoordinator(command=["/runtime"])

        with _native_dag_files("native"):
            self._execute(coordinator, mock_client, rel_path=rel_path)

        assert coordinator.scans == 1
        assert coordinator.recorded_dag_files == []
        assert mock_start.call_args.kwargs["command"] == ["/runtime"]
        assert mock_start.call_args.kwargs["is_dag_definition"] is False


class TestIsFileInBundle:
    @pytest.fixture
    def bundle(self, tmp_path):
        (tmp_path / "sub").mkdir()
        (tmp_path / "sub" / "dag.native").write_text("")
        (tmp_path / "link.native").symlink_to(tmp_path / "sub" / "dag.native")
        return MagicMock(path=tmp_path)

    @pytest.mark.parametrize(
        ("rel_path", "expected"),
        [
            pytest.param("sub/dag.native", True, id="file"),
            pytest.param("link.native", True, id="symlink-to-a-file"),
            pytest.param("sub", False, id="directory"),
            pytest.param("sub/gone.native", False, id="missing"),
            pytest.param("sub/dag.native/more", False, id="under-a-file"),
            pytest.param("/sub/dag.native", False, id="absolute"),
            pytest.param("sub/../sub/dag.native", False, id="parent-part"),
        ],
    )
    def test_names_a_file_inside_the_bundle(self, bundle, rel_path, expected):
        assert _is_file_in_bundle(bundle, rel_path) is expected


class TestGetScanRoots:
    def test_returns_bound_roots_and_clears_them_on_exit(self, tmp_path):
        coordinator = _StubSubprocessCoordinator(command=["x"])

        with coordinator._set_scan_roots([tmp_path]):
            assert coordinator._get_scan_roots() == (tmp_path,)

        with pytest.raises(RuntimeError, match="requires an active task"):
            coordinator._get_scan_roots()

    def test_rejects_nested_reentry(self, tmp_path):
        coordinator = _StubSubprocessCoordinator(command=["/bin/true"])
        with coordinator._set_scan_roots([tmp_path]):
            with pytest.raises(RuntimeError, match="not re-entrant"):
                with coordinator._set_scan_roots([tmp_path]):
                    pass

    @pytest.mark.usefixtures("artifact_bundle")
    def test_execute_task_is_not_reentrant(self, mock_client, tmp_path):
        coordinator = _StubSubprocessCoordinator(command=["/bin/true"])
        with coordinator._set_scan_roots([tmp_path]):
            with pytest.raises(TaskLaunchError, match="not re-entrant") as raised:
                coordinator.execute_task(
                    what=_make_ti(),
                    dag_rel_path="dag.py",
                    bundle_info=FAKE_BUNDLE,
                    client=mock_client,
                    subprocess_logs_to_stdout=False,
                )
        assert isinstance(raised.value.__cause__, RuntimeError)


@attrs.define(kw_only=True)
class _ParsingCoordinator(_StubSubprocessCoordinator):
    def _build_parse_dag_command(self, *, path):
        self.recorded_roots.append(list(self._get_scan_roots()))
        return [*self.command, os.fspath(path)], self.schema_version


class TestParseDag:
    def test_build_parse_dag_command_default_raises(self, tmp_path):
        with pytest.raises(NotImplementedError):
            _StubSubprocessCoordinator(command=["x"])._build_parse_dag_command(path=tmp_path / "dag.native")

    @patch("airflow.sdk.coordinators._subprocess.signal.signal", autospec=True)
    @patch(
        "airflow.sdk.coordinators._subprocess.os.execvpe", autospec=True, side_effect=OSError("exec failed")
    )
    def test_resolves_the_command_under_the_bundle_root_then_execs_it(
        self, mock_execvpe, mock_signal, tmp_path
    ):
        coordinator = _ParsingCoordinator(command=["runtime"], schema_version="2026-06-16")
        reported: list[str | None] = []

        with pytest.raises(OSError, match="exec failed"):
            coordinator.parse_dag(
                path=tmp_path / "dag.native",
                bundle_path=tmp_path,
                comm_address=("127.0.0.1", 1001),
                logs_address=("127.0.0.1", 1002),
                report_schema_version=reported.append,
            )

        assert coordinator.recorded_roots == [[tmp_path]]
        assert coordinator._active_scan_roots is None
        assert reported == ["2026-06-16"]
        argv = [
            "runtime",
            os.fspath(tmp_path / "dag.native"),
            "--comm=127.0.0.1:1001",
            "--logs=127.0.0.1:1002",
        ]
        mock_execvpe.assert_called_once_with("runtime", argv, ANY)
        assert "AIRFLOW__LOGGING__LOGGING_LEVEL" in mock_execvpe.call_args.args[2]
        restored = {c.args[0] for c in mock_signal.call_args_list if c.args[1] == signal.SIG_DFL}
        assert {signal.SIGPIPE, signal.SIGXFSZ} <= restored

    @patch("airflow.sdk.coordinators._subprocess.signal.signal", autospec=True)
    @patch("airflow.sdk.coordinators._subprocess.os.execvpe", autospec=True)
    def test_rejects_an_unknown_schema_version_before_reporting(self, mock_execvpe, mock_signal, tmp_path):
        coordinator = _ParsingCoordinator(command=["runtime"], schema_version="1999-01-01")
        reported: list[str | None] = []

        with pytest.raises(ValueError, match="'1999-01-01' not found"):
            coordinator.parse_dag(
                path=tmp_path / "dag.native",
                bundle_path=tmp_path,
                comm_address=("127.0.0.1", 1001),
                logs_address=("127.0.0.1", 1002),
                report_schema_version=reported.append,
            )

        assert reported == []
        mock_execvpe.assert_not_called()
