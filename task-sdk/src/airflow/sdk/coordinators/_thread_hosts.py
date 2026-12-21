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
"""Run one reusable Python process per Dag bundle version."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING

from airflow.sdk.execution_time.coordinator import TaskLaunchError

if TYPE_CHECKING:
    from collections.abc import Iterator


class ThreadHostCapacityError(TaskLaunchError):
    """Every host is busy with a different Dag bundle or version."""


class _Host:
    def __init__(self) -> None:
        self.active = 0
        self.expires_at = 0.0
        self._send_lock = threading.Lock()
        env = {k: v for k, v in os.environ.items() if not k.startswith("AIRFLOW_CTX_")}
        env.pop("__AIRFLOW_SUPERVISOR_FD", None)
        env.pop("_AIRFLOW__CURRENT_TEAM_NAME", None)
        env["_AIRFLOW_PROCESS_CONTEXT"] = "client"
        # Skip ORM setup during Airflow import, before the child installs the database guard.
        env["_AIRFLOW__REEXECUTED_PROCESS"] = "1"
        env.pop("_AIRFLOW__STARTUP_MSG", None)
        self._control, child = socket.socketpair()
        try:
            with child:
                self._control.settimeout(10)
                self.process = subprocess.Popen(
                    [sys.executable, "-m", "airflow.sdk.coordinators._thread_runner", str(child.fileno())],
                    stdin=subprocess.DEVNULL,
                    pass_fds=(child.fileno(),),
                    process_group=0,
                    env=env,
                )
        except BaseException:
            self._control.close()
            raise

    def is_available(self) -> bool:
        return self.process.poll() is None and (self.active > 0 or self.expires_at > time.monotonic())

    def submit(self, fds: list[int]) -> None:
        """Give one task's channels to the host in a single message."""
        with self._send_lock:
            try:
                socket.send_fds(self._control, [b"\x01"], fds)
            except OSError as e:
                raise TaskLaunchError(f"Cannot send task channels to the thread host: {e}") from e

    def close(self) -> None:
        """Signal EOF to the idle host and reap it even if a task left a thread behind."""
        self._control.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


class HostPool:
    """Bound the number of bundle versions resident in a worker."""

    def __init__(self, max_hosts: int = 8, idle_seconds: float = 600) -> None:
        if type(max_hosts) is not int or max_hosts < 1:
            raise ValueError("max_hosts must be a positive integer")
        if not 0 <= idle_seconds <= threading.TIMEOUT_MAX:
            raise ValueError("idle_seconds must be a valid nonnegative timeout")
        self._max_hosts = max_hosts
        self._idle_seconds = idle_seconds
        self._hosts: dict[tuple[str, str | None], _Host] = {}
        self._changed = threading.Condition()
        # After a failed replacement the pool can be empty while the reaper is still waking up.
        self._reaper_running = False

    @contextmanager
    def acquire(self, key: tuple[str, str | None]) -> Iterator[_Host]:
        """Keep this version's host alive until the supervisor finishes."""
        with self._changed:
            host = self._hosts.get(key)
            if host is None or not host.is_available():
                if host is not None or len(self._hosts) == self._max_hosts:
                    replace = key if host is not None else self._find_oldest_idle()
                    if replace is None:
                        raise ThreadHostCapacityError(
                            "All thread hosts are busy. Check the max_hosts setting."
                        )
                    self._hosts.pop(replace).close()
                host = self._start_host()
                self._hosts[key] = host
            host.active += 1
        try:
            yield host
        finally:
            with self._changed:
                host.active -= 1
                if not host.active:
                    host.expires_at = time.monotonic() + self._idle_seconds
                    self._changed.notify()

    def _start_host(self) -> _Host:
        host = None
        try:
            host = _Host()
            if not self._reaper_running:
                threading.Thread(target=self._expire_idle, daemon=True).start()
                self._reaper_running = True
            return host
        except (OSError, RuntimeError) as e:
            if host is not None:
                host.close()
            if not self._hosts:
                self._changed.notify()
            raise TaskLaunchError(f"Cannot start a thread host: {e}") from e

    def _find_oldest_idle(self) -> tuple[str, str | None] | None:
        return min(
            (key for key, host in self._hosts.items() if not host.active),
            key=lambda key: self._hosts[key].expires_at,
            default=None,
        )

    def _expire_idle(self) -> None:
        with self._changed:
            try:
                while self._hosts:
                    key = self._find_oldest_idle()
                    if key is None:
                        self._changed.wait()
                    elif (remaining := self._hosts[key].expires_at - time.monotonic()) > 0:
                        self._changed.wait(remaining)
                    else:
                        self._hosts.pop(key).close()
            finally:
                self._reaper_running = False
