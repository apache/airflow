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
"""Opt-in coordinator for short, trusted Python tasks that share an interpreter."""

from __future__ import annotations

import math
import signal
import socket
import threading
from contextlib import ExitStack, suppress
from typing import TYPE_CHECKING, Any

import structlog

from airflow.sdk._shared.secrets_masker import isolated_secrets_masker
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._thread_hosts import (
    HostPool,
    ThreadHostCapacityError as ThreadHostCapacityError,
)
from airflow.sdk.execution_time.coordinator import BaseCoordinator, TaskLaunchError
from airflow.sdk.execution_time.supervisor import ActivitySubprocess, ProcessTracker

if TYPE_CHECKING:
    from collections.abc import Callable
    from os import PathLike

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client, ServerResponseError
    from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance


class _ThreadTracker(ProcessTracker):
    """Use a private socket for completion and cancellation, never signal a shared process."""

    TimeoutExpired = BlockingIOError
    ProcessNotFound = BrokenPipeError

    def __init__(self, status: socket.socket, host_pid: int) -> None:
        # The API uses hostname and pid to distinguish a duplicate delivery from a retried start.
        self._id = threading.get_native_id()
        self.host_pid = host_pid
        self.host_lost = False
        self.status = status
        self.status.setblocking(False)
        self.stopped = False

    @property
    def pid(self) -> int:
        return self._id

    def wait(self, timeout: float | None) -> int:
        # Even a failed operator sends a status byte. EOF or a reset means the host was lost.
        try:
            result = self.status.recv(1)
        except ConnectionResetError:
            result = b""
        self.host_lost = not result
        return int(self.stopped or result != b"\x00")

    def send_signal(self, s: signal.Signals) -> None:
        self.stopped = True
        with suppress(OSError):
            self.status.shutdown(socket.SHUT_WR)


class _ThreadSupervisor(ActivitySubprocess):
    _process: _ThreadTracker

    def _stop_after_heartbeat_failure(self, rejection: ServerResponseError | None = None) -> None:
        self.kill(signal.SIGTERM)
        self.process_log.error(
            "Asked the task thread to stop. Blocking calls can still run and cause side effects.",
            detail=rejection.detail if rejection is not None else "Too many failed heartbeats",
        )

    def _log_abnormal_exit(self, exit_code: int) -> None:
        if self._process.host_lost:
            self.process_log.error(
                "Lost contact with the shared thread host before it reported a task result",
                host_pid=self._process.host_pid,
            )
        elif not self._process.stopped:
            self.process_log.warning("Task thread exited abnormally", exit_code=exit_code)

    def _get_heartbeat_timeout(self) -> float:
        # A blocked thread can outlive its last heartbeat. Keep waiting for socket activity.
        return math.inf if self._process.stopped else super()._get_heartbeat_timeout()

    def _stop_on_overtime(self) -> None:
        self.kill()
        self.process_log.warning(
            "Asked the task thread to stop after task completion. Cleanup may still be running.",
            reported_state=self._terminal_state,
        )

    def kill(
        self,
        signal_to_send: signal.Signals = signal.SIGINT,
        escalation_delay: float = 5.0,
        force: bool = False,
    ) -> None:
        # Revoking the request channel prevents a late success after a failed heartbeat.
        self._process.send_signal(signal_to_send)
        self._task_end_time_monotonic = None
        with suppress(OSError):
            self.stdin.shutdown(socket.SHUT_RDWR)
            self._on_socket_closed(self.stdin)
            self.stdin.close()

    def _send_heartbeat_if_needed(self) -> None:
        if not self._process.stopped:
            super()._send_heartbeat_if_needed()


class ThreadCoordinator(BaseCoordinator):
    """
    Run trusted Python tasks in threads in a separate process per Dag bundle version.

    Each task keeps its own supervisor in the worker, including its API client and token.
    Only use on a dedicated queue where all tasks can safely share process state.
    """

    def __init__(self, *, max_hosts: int = 8, idle_seconds: float = 600) -> None:
        if conf.getboolean("logging", "remote_logging", fallback=False):
            raise ValueError("ThreadCoordinator requires local logging")
        self._hosts = HostPool(max_hosts=max_hosts, idle_seconds=idle_seconds)

    def execute_task(
        self,
        *,
        what: TaskInstance,
        dag_rel_path: str | PathLike[str],
        bundle_info: BundleInfo,
        client: Client,
        logger: FilteringBoundLogger | None = None,
        sentry_integration: str = "",
        subprocess_logs_to_stdout: bool,
        before_start: Callable[[], None] | None = None,
        **kwargs: Any,
    ) -> BaseCoordinator.ExecutionResult:
        """
        Pass only the task side of each channel to the bundle process.

        Once the host is ready, ``before_start`` can raise to release it without claiming the task.
        """
        with (
            self._hosts.acquire((bundle_info.name, bundle_info.version)) as host,
            isolated_secrets_masker(),
            ExitStack() as worker,
        ):
            with ExitStack() as child:
                channels = []
                fds = []
                for _ in range(5):
                    parent, peer = socket.socketpair()
                    channels.append(worker.enter_context(parent))
                    fds.append(child.enter_context(peer).fileno())
                host.submit(fds)
                stdout, stderr, requests, logs, status = channels
                # Only claim the task after the host has accepted the channels.
                status.settimeout(60)
                try:
                    if status.recv(1) != b"R":
                        raise TaskLaunchError("Thread host exited before task startup")
                except OSError as e:
                    raise TaskLaunchError("Thread host failed to accept a task") from e
            tracker = _ThreadTracker(status, host.process.pid)
            supervisor = _ThreadSupervisor(
                id=what.id,
                pid=tracker.pid,
                process=tracker,
                stdin=requests,
                client=client,
                process_log=logger or structlog.get_logger(logger_name="task").bind(),
                subprocess_logs_to_stdout=subprocess_logs_to_stdout,
            )
            worker.callback(supervisor.selector.close)
            supervisor._register_pipe_readers(stdout, stderr, requests, logs, data={})
            if before_start is not None:
                before_start()
            supervisor._on_child_started(
                ti=what,
                dag_rel_path=dag_rel_path,
                bundle_info=bundle_info,
                sentry_integration=sentry_integration,
            )
            return self.ExecutionResult(supervisor.wait(), supervisor.final_state)
