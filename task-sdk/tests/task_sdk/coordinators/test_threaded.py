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

import json
import math
import os
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from textwrap import dedent
from unittest.mock import Mock, create_autospec

import httpx2
import pytest
import structlog
from uuid6 import uuid7

from airflow.sdk.api.client import Client, ServerResponseError, TaskInstanceOperations, XComOperations
from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance, TaskInstanceState
from airflow.sdk.coordinators.threaded import ThreadCoordinator, _ThreadSupervisor, _ThreadTracker
from airflow.sdk.exceptions import TaskAlreadyRunningError
from airflow.sdk.execution_time import supervisor

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.execution_timeout(90)


@pytest.fixture
def coordinator(tmp_path, monkeypatch):
    (tmp_path / "probe.py").write_text(
        dedent(
            """
            import os
            import threading
            from datetime import timedelta

            from airflow.sdk import DAG, BaseOperator, get_current_context
            from airflow.triggers.testing import SuccessTrigger


            class ProbeOperator(BaseOperator):
                def execute(self, context):
                    ti = context["ti"]
                    ti.xcom_push(key="pid", value=os.getpid())
                    if self.task_id == "wait":
                        threading.Event().wait(60)
                    if self.task_id == "crash":
                        os._exit(1)
                    if self.task_id == "fail":
                        raise ValueError("operator failed")
                    if self.task_id == "defer":
                        self.defer(trigger=SuccessTrigger(), method_name="execute_complete")
                    run_id = get_current_context()["ti"].run_id
                    self.log.info("running %s", run_id)
                    print(f"output {run_id}")
                    ti.xcom_push(key="context", value=[run_id, os.getenv("AIRFLOW_CTX_DAG_RUN_ID")])

                def on_kill(self):
                    self.log.info("cleaning up")


            with DAG("test_dag", schedule=None):
                ProbeOperator(task_id="probe")
                ProbeOperator(task_id="wait")
                ProbeOperator(task_id="crash")
                ProbeOperator(task_id="fail")
                ProbeOperator(task_id="defer")
                ProbeOperator(task_id="impersonate", run_as_user="other-user")
                ProbeOperator(task_id="timeout", execution_timeout=timedelta(seconds=30))
                ProbeOperator.partial(task_id="mapped").expand_kwargs([{}])
            """
        )
    )
    # The host starts a fresh interpreter, so it needs its bundle configuration in the environment.
    bundle = {
        "name": "tests",
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": str(tmp_path)},
    }
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", json.dumps([bundle]))
    monkeypatch.delenv("_AIRFLOW__AS_LIBRARY", raising=False)
    return ThreadCoordinator(idle_seconds=0)


@pytest.fixture
def make_client(make_ti_context):
    def create_client(run_id="test_run"):
        client = Mock(spec=Client)
        client.task_instances = create_autospec(TaskInstanceOperations, instance=True)
        client.task_instances.start.return_value = make_ti_context(run_id=run_id)
        client.xcoms = create_autospec(XComOperations, instance=True)
        return client

    return create_client


def _execute(coordinator, client, task_id="probe", version="v1", before_start=None):
    ti = TaskInstance(
        id=uuid7(),
        dag_version_id=uuid7(),
        dag_id="test_dag",
        run_id=client.task_instances.start.return_value.dag_run.run_id,
        task_id=task_id,
        try_number=1,
        map_index=0 if task_id == "mapped" else -1,
    )
    capture = structlog.testing.LogCapture()
    result = coordinator.execute_task(
        what=ti,
        dag_rel_path="probe.py",
        bundle_info=BundleInfo(name="tests", version=version),
        client=client,
        logger=structlog.wrap_logger(None, processors=[capture]).bind(),
        subprocess_logs_to_stdout=False,
        before_start=before_start,
    )
    return result, capture.entries


@pytest.mark.parametrize("other_version", ["v1", "v2"])
def test_concurrent_runs_share_only_their_bundle_host(coordinator, make_client, other_version):
    # Both tasks enter execute() before either reads its current context and remain there until both read it.
    barrier = threading.Barrier(2, timeout=30)
    clients = [make_client("first"), make_client("second")]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = []
        for client, version in zip(clients, ["v1", other_version], strict=True):
            client.xcoms.set.side_effect = lambda *args, **kwargs: barrier.wait()
            futures.append(pool.submit(_execute, coordinator, client, version=version))
        results = [future.result(timeout=60) for future in futures]

    pids = []
    for client, (result, events) in zip(clients, results, strict=True):
        assert result.exit_code == 0, repr(events)
        assert result.final_state == TaskInstanceState.SUCCESS, events
        run_id = client.task_instances.start.return_value.dag_run.run_id
        pid, context = client.xcoms.set.call_args_list
        assert pid.args[1:4] == (run_id, "probe", "pid")
        pids.append(pid.args[4])
        assert context.args[1:5] == (run_id, "probe", "context", [run_id, None])
        # The worker reads stdout and structured logs on separate channels.
        messages = [entry["event"] for entry in events]
        assert not any("SIGSEGV signal handler" in m or "TimeoutPosix" in m for m in messages), events
        assert sorted(m for m in messages if m.startswith(("running ", "output "))) == [
            f"output {run_id}",
            f"running {run_id}",
        ]
        client.task_instances.succeed.assert_called_once()
        client.task_instances.finish.assert_not_called()

    assert os.getpid() not in pids
    assert (pids[0] == pids[1]) == (other_version == "v1")
    assert (
        clients[0].task_instances.start.call_args.args[1] != clients[1].task_instances.start.call_args.args[1]
    )


@pytest.mark.parametrize(
    "task_id", ["impersonate", "timeout", "mapped", "probe"], ids=["user", "timeout", "mapped", "team"]
)
def test_rejects_unsupported_tasks_before_execute(coordinator, make_client, task_id):
    client = make_client()
    if task_id == "probe":
        client.task_instances.start.return_value.dag_run.team_name = "example"
    result, events = _execute(coordinator, client, task_id)
    assert result.exit_code != 0, events
    assert result.final_state == TaskInstanceState.FAILED, events
    client.xcoms.set.assert_not_called()
    client.task_instances.finish.assert_called_once()
    assert client.task_instances.finish.call_args.kwargs["state"] == TaskInstanceState.FAILED


def test_operator_failure_leaves_host_usable(coordinator, make_client):
    first, second = make_client("first"), make_client("second")
    # Keep the host warm between calls despite the fixture's zero idle timeout.
    with coordinator._hosts.acquire(("tests", "v1")):
        failed, first_logs = _execute(coordinator, first, "fail")
        succeeded, second_logs = _execute(coordinator, second)

    assert failed.final_state == TaskInstanceState.FAILED, first_logs
    first.task_instances.finish.assert_called_once()
    assert first.task_instances.finish.call_args.kwargs["state"] == TaskInstanceState.FAILED
    assert succeeded.final_state == TaskInstanceState.SUCCESS, second_logs
    second.task_instances.succeed.assert_called_once()
    first.xcoms.set.assert_called_once()
    assert first.xcoms.set.call_args.args[4] == second.xcoms.set.call_args_list[0].args[4]
    assert second.xcoms.set.call_args.args[4] == ["second", None]


def test_overtime_requests_stop_once_and_ignores_stale_heartbeat(make_client):
    capture = structlog.testing.LogCapture()
    status, peer = socket.socketpair()
    with status, peer, socket.socket() as requests:
        tracker = _ThreadTracker(status, host_pid=123)
        task = _ThreadSupervisor(
            id=uuid7(),
            pid=tracker.pid,
            process=tracker,
            stdin=requests,
            client=make_client(),
            process_log=structlog.wrap_logger(None, processors=[capture]).bind(),
        )
        with task.selector:
            task._terminal_state = TaskInstanceState.SUCCESS
            task._task_end_time_monotonic = -supervisor.TASK_OVERTIME_THRESHOLD - 1
            task._handle_process_overtime_if_needed()
            task._handle_process_overtime_if_needed()
            assert tracker.stopped
            assert task._get_heartbeat_timeout() == math.inf
            assert [e["event"] for e in capture.entries] == [
                "Asked the task thread to stop after task completion. Cleanup may still be running."
            ]


def test_host_crash_is_visible_to_other_tasks(coordinator, make_client):
    waiting, crashing = make_client("waiting"), make_client("crashing")
    started = threading.Event()
    waiting.xcoms.set.side_effect = lambda *args, **kwargs: started.set()
    with ThreadPoolExecutor(max_workers=2) as pool:
        neighbour = pool.submit(_execute, coordinator, waiting, "wait")
        assert started.wait(30)
        crashed = pool.submit(_execute, coordinator, crashing, "crash")
        for future in (neighbour, crashed):
            result, events = future.result(timeout=45)
            assert result.final_state == TaskInstanceState.FAILED, events
            assert any(
                e["event"] == "Lost contact with the shared thread host before it reported a task result"
                and e["host_pid"] == waiting.xcoms.set.call_args.args[4]
                for e in events
            ), events


def test_missing_task_reschedules_during_startup(coordinator, make_client):
    client = make_client()
    result, events = _execute(coordinator, client, "missing")
    assert result.final_state == TaskInstanceState.UP_FOR_RESCHEDULE, events
    client.task_instances.reschedule.assert_called_once()
    client.task_instances.finish.assert_not_called()


def test_deferred_task_preserves_the_resume_method(coordinator, make_client):
    client = make_client()
    result, events = _execute(coordinator, client, "defer")
    assert result.final_state == TaskInstanceState.DEFERRED, events
    client.task_instances.defer.assert_called_once()
    assert client.task_instances.defer.call_args.args[1].next_method == "execute_complete"
    client.task_instances.finish.assert_not_called()


@conf_vars({("logging", "remote_logging"): "True"})
def test_remote_logging_is_rejected():
    with pytest.raises(ValueError, match="local logging"):
        ThreadCoordinator()


def test_before_start_can_release_the_host_without_claiming_the_task(coordinator, make_client):
    client = make_client()
    with coordinator._hosts.acquire(("tests", "v1")) as host:

        def check_deadline():
            assert host.active == 2
            raise TimeoutError("retry expired")

        with pytest.raises(TimeoutError, match="retry expired"):
            _execute(coordinator, client, before_start=check_deadline)
        assert host.active == 1
        client.task_instances.start.assert_not_called()
        client.task_instances.finish.assert_not_called()
        client.xcoms.set.assert_not_called()

        ready = threading.Event()
        result, events = _execute(coordinator, client, before_start=ready.set)
        assert ready.is_set()
        assert result.final_state == TaskInstanceState.SUCCESS, events
        client.task_instances.start.assert_called_once()


def test_cleared_task_never_starts_and_leaves_the_host_running(coordinator, make_client):
    cleared, next_task = make_client("cleared"), make_client("next")
    error = ServerResponseError.from_response(
        httpx2.Response(
            409,
            request=httpx2.Request("PATCH", "https://example.org/run"),
            json={"detail": {"reason": "invalid_state", "previous_state": "restarting"}},
        )
    )
    assert error is not None
    cleared.task_instances.start.side_effect = error

    with coordinator._hosts.acquire(("tests", "v1")) as host:
        result, events = _execute(coordinator, cleared)
        assert result.final_state == supervisor.SERVER_TERMINATED, events
        cleared.xcoms.set.assert_not_called()
        assert "Server rejected task start because the task was cleared." in [e["event"] for e in events]

        result, events = _execute(coordinator, next_task)
        assert result.final_state == TaskInstanceState.SUCCESS, events
        assert next_task.xcoms.set.call_args_list[0].args[4] == host.process.pid


def test_redelivery_preserves_the_running_task(coordinator, make_client):
    client = make_client()
    client.task_instances.start.side_effect = TaskAlreadyRunningError("already running")
    with pytest.raises(TaskAlreadyRunningError):
        _execute(coordinator, client)
    client.task_instances.finish.assert_not_called()
    client.xcoms.set.assert_not_called()


@pytest.mark.parametrize("state", [supervisor.SERVER_TERMINATED, TaskInstanceState.FAILED])
def test_heartbeat_stop_prevents_further_sdk_calls(coordinator, make_client, monkeypatch, state):
    client = make_client()
    monkeypatch.setattr(supervisor, "MIN_HEARTBEAT_INTERVAL", 0)
    monkeypatch.setattr(supervisor, "MAX_FAILED_HEARTBEATS", 1)

    def heartbeat(*args, **kwargs):
        if client.xcoms.set.called:
            if state == TaskInstanceState.FAILED:
                raise OSError("lost connection")
            response = httpx2.Response(
                409,
                request=httpx2.Request("PUT", "https://example.org/heartbeat"),
                json={"detail": "stopped"},
            )
            error = ServerResponseError.from_response(response)
            assert error is not None
            raise error

    client.task_instances.heartbeat.side_effect = heartbeat
    result, events = _execute(coordinator, client)
    assert result.final_state == state, events
    messages = [e["event"] for e in events]
    assert "Asked the task thread to stop. Blocking calls can still run and cause side effects." in messages
    assert not any("Terminating process" in m or "Task killed!" in m for m in messages)
    assert any(entry["event"] == "cleaning up" for entry in events), events
    client.xcoms.set.assert_called_once()
    client.task_instances.finish.assert_called_once()
    assert client.task_instances.finish.call_args.kwargs["state"] == state
