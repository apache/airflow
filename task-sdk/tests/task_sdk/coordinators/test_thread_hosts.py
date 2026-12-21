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

import socket
import threading
from contextlib import ExitStack
from subprocess import Popen, TimeoutExpired
from unittest import mock

import pytest

from airflow.sdk.coordinators._thread_hosts import HostPool
from airflow.sdk.coordinators.threaded import ThreadHostCapacityError
from airflow.sdk.execution_time.coordinator import TaskLaunchError


@pytest.mark.parametrize(
    "settings",
    [{"max_hosts": 0}, {"max_hosts": 1.5}, {"idle_seconds": -1}, {"idle_seconds": float("inf")}],
)
def test_invalid_limits(settings):
    with pytest.raises(ValueError, match=next(iter(settings))):
        HostPool(**settings)


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_pass_task_channels_and_expire_after_last_task(start, monkeypatch):
    monkeypatch.setenv("_AIRFLOW__STARTUP_MSG", "previous")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "previous")
    monkeypatch.setenv("_AIRFLOW__CURRENT_TEAM_NAME", "previous")
    monkeypatch.setenv("__AIRFLOW_SUPERVISOR_FD", "10")
    child = None
    reaped = threading.Event()

    def capture_socket(command, *, pass_fds, **kwargs):
        nonlocal child
        assert command[-1] == str(pass_fds[0])
        child = socket.fromfd(pass_fds[0], socket.AF_UNIX, socket.SOCK_STREAM)
        return start.return_value

    start.side_effect = capture_socket
    start.return_value.poll.return_value = None
    start.return_value.wait.side_effect = lambda timeout: reaped.set()
    pool = HostPool(max_hosts=1, idle_seconds=0)
    with pool.acquire(("bundle", "v1")) as host:
        with child:
            env = start.call_args.kwargs["env"]
            assert env["_AIRFLOW_PROCESS_CONTEXT"] == "client"
            assert env["_AIRFLOW__REEXECUTED_PROCESS"] == "1"
            assert "_AIRFLOW__STARTUP_MSG" not in env
            assert (
                not {"AIRFLOW_CTX_TASK_ID", "_AIRFLOW__CURRENT_TEAM_NAME", "__AIRFLOW_SUPERVISOR_FD"}
                & env.keys()
            )
            with pool.acquire(("bundle", "v1")) as same:
                assert same is host
                parent, task = socket.socketpair()
                with parent, task:
                    host.submit([task.fileno()])
                    child.settimeout(10)
                    _, fds, _, _ = socket.recv_fds(child, 1, 1)
                    with socket.socket(fileno=fds[0]) as channel:
                        channel.sendall(b"ok")
                    parent.settimeout(10)
                    assert parent.recv(2) == b"ok"
            with pytest.raises(ThreadHostCapacityError, match="busy"), pool.acquire(("bundle", "v2")):
                pytest.fail("A busy host was evicted")
            assert not reaped.is_set()
        with pytest.raises(TaskLaunchError, match="Cannot send") as exc:
            host.submit([])
        assert not isinstance(exc.value, ThreadHostCapacityError)
    assert reaped.wait(10)
    start.assert_called_once()


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_replace_dead_host_while_supervisor_is_finishing(start):
    original, replacement = start.return_value, mock.create_autospec(Popen, instance=True)
    start.side_effect = [original, replacement]
    original.poll.return_value = 1
    pool = HostPool(max_hosts=1, idle_seconds=0)
    with pool.acquire(("bundle", "v1")) as first, pool.acquire(("bundle", "v1")) as second:
        assert first.process is original
        assert second.process is replacement
        original.wait.assert_called_once()


@pytest.mark.parametrize(("version", "idle_seconds"), [("v2", 600), ("v1", 0)])
@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_replace_idle_version_at_capacity_or_expiry(start, version, idle_seconds):
    first, second = start.return_value, mock.create_autospec(Popen, instance=True)
    first.poll.return_value = None
    first.wait.side_effect = [TimeoutExpired("host", 5), 0]
    start.side_effect = [first, second]
    pool = HostPool(max_hosts=1, idle_seconds=idle_seconds)
    # The new task acquires the lock before the reaper gets a chance to remove the idle host.
    with pool._changed:
        with pool.acquire(("bundle", "v1")):
            pass
        with pool.acquire(("bundle", version)) as host:
            assert host.process is second
            first.kill.assert_called_once()
            assert first.wait.call_count == 2
            pool._idle_seconds = 0


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True, side_effect=OSError)
def test_launch_failure(start, mocker):
    pool = HostPool()
    threads = mocker.patch("airflow.sdk.coordinators._thread_hosts.threading", autospec=True)
    with pytest.raises(TaskLaunchError, match="Cannot start") as exc, pool.acquire(("bundle", "v1")):
        pytest.fail("Acquired a host that failed to start")
    assert not isinstance(exc.value, ThreadHostCapacityError)
    threads.Thread.assert_not_called()


@pytest.mark.parametrize("dead", [True, False], ids=["dead", "idle"])
@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_failed_replacement_frees_slot(start, dead, mocker):
    first, next_host = start.return_value, mock.create_autospec(Popen, instance=True)
    first.poll.return_value = 1 if dead else None
    start.side_effect = [first, OSError("launch failed"), next_host]
    pool = HostPool(max_hosts=1, idle_seconds=0)
    threads = mocker.patch("airflow.sdk.coordinators._thread_hosts.threading", autospec=True)
    threads.Thread.side_effect = threading.Thread

    # Retry before the reaper can run or the dead host's supervisor can finish.
    with pool._changed, ExitStack() as supervisor:
        supervisor.enter_context(pool.acquire(("bundle", "v1")))
        if not dead:
            supervisor.close()
        with (
            pytest.raises(TaskLaunchError, match="launch failed"),
            pool.acquire(("bundle", "v1" if dead else "v2")),
        ):
            pytest.fail("Acquired a host that failed to start")
        with pool.acquire(("bundle", "v3")) as host:
            assert host.process is next_host
        first.wait.assert_called_once()
        threads.Thread.assert_called_once()


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_failed_last_replacement_wakes_reaper(start, mocker):
    first, retry = start.return_value, mock.create_autospec(Popen, instance=True)
    first.poll.return_value = 1
    start.side_effect = [first, OSError("launch failed"), retry]
    pool = HostPool(max_hosts=1, idle_seconds=0)
    waiting = threading.Event()
    reaped = threading.Event()
    retry.wait.side_effect = lambda timeout: reaped.set()
    wait = pool._changed.wait
    reaper = None

    def wait_for_change(timeout=None):
        nonlocal reaper
        reaper = threading.current_thread()
        waiting.set()
        return wait(timeout)

    mocker.patch.object(pool._changed, "wait", autospec=True, side_effect=wait_for_change)
    key = ("bundle", "v1")
    with pool.acquire(key):
        assert waiting.wait(10)
        with pytest.raises(TaskLaunchError, match="launch failed"), pool.acquire(key):
            pytest.fail("Acquired a host that failed to start")
        # The reaper must exit before the dead host's supervisor releases it.
        reaper.join(10)
        assert not reaper.is_alive()
        with pool.acquire(("bundle", "v2")):
            pass
        assert reaped.wait(10)


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_restart_reaper_after_close_error(start, mocker):
    pool = HostPool(max_hosts=2, idle_seconds=0)
    threads = mocker.patch("airflow.sdk.coordinators._thread_hosts.threading", autospec=True)
    start.return_value.wait.side_effect = [OSError("wait failed"), 0, 0]
    with pool.acquire(("bundle", "busy")):
        with pool.acquire(("bundle", "v1")):
            pass
        with pytest.raises(OSError, match="wait failed"):
            pool._expire_idle()
        with pool.acquire(("bundle", "v2")):
            pass
        assert threads.Thread.call_count == 2
    pool._expire_idle()


@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_close_host_if_reaper_fails_to_start(start, mocker):
    pool = HostPool()
    threads = mocker.patch("airflow.sdk.coordinators._thread_hosts.threading", autospec=True)
    threads.Thread.return_value.start.side_effect = RuntimeError("cannot start thread")
    with pytest.raises(TaskLaunchError, match="cannot start thread"), pool.acquire(("bundle", "v1")):
        pytest.fail("Acquired a host without a reaper")
    start.return_value.wait.assert_called_once()
    assert not pool._hosts
