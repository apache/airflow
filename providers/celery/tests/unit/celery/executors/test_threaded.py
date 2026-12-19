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

from contextlib import ExitStack
from unittest import mock

import jwt
import pytest
import time_machine
from celery import Celery
from celery.exceptions import Ignore, Reject, Retry

from tests_common.test_utils.config import conf_vars

pytest.importorskip("airflow.sdk.coordinators.threaded", reason="Threaded coordinator needs a newer Task SDK")

from airflow.providers.celery.executors import threaded
from airflow.sdk.api.client import BearerAuth, Client
from airflow.sdk.api.datamodels._generated import BundleInfo
from airflow.sdk.coordinators.threaded import ThreadCoordinator, ThreadHostCapacityError
from airflow.sdk.execution_time.coordinator import BaseCoordinator, TaskLaunchError


@pytest.fixture
def delivery(monkeypatch):
    with Celery("test", broker="memory://", set_as_current=False) as app:

        @app.task(name="execute_workload", lazy=False, shared=False)
        def task(workload):
            return workload

        task.push_request(
            called_directly=False,
            id="delivery",
            args=("workload",),
            kwargs={},
            hostname="test-worker",
            delivery_info={"exchange": "", "routing_key": "io_tasks"},
        )
        monkeypatch.setattr(threaded, "current_task", task)
        monkeypatch.setattr(threaded, "_capacity_retries", 0)
        monkeypatch.setattr(threaded, "_next_warning", 0)
        try:
            yield task
        finally:
            task.pop_request()


def run_task(coordinator, client):
    return coordinator.execute_task(
        client=client,
        what=mock.sentinel.ti,
        bundle_info=BundleInfo(name="bundle", version="next"),
        dag_rel_path="example.py",
        subprocess_logs_to_stdout=False,
    )


def make_client(**claims):
    client = mock.create_autospec(Client, instance=True)
    client.auth = BearerAuth(jwt.encode(claims, "x" * 32, algorithm="HS256"))
    return client


@time_machine.travel(500, tick=False)
@conf_vars({("scheduler", "task_queued_timeout"): "600"})
@mock.patch.object(threaded.Stats, "gauge", autospec=True)
@mock.patch.object(threaded.log, "warning", autospec=True)
@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_saturation_returns_same_workload_to_queue(launch, warning, gauge, delivery, monkeypatch):
    launch.return_value.poll.return_value = None
    coordinator = threaded.CeleryThreadCoordinator(max_hosts=1, idle_seconds=0)
    client = make_client(iat=100, exp=1000)
    publish = mock.create_autospec(delivery.apply_async)
    monkeypatch.setattr(delivery, "apply_async", publish)
    with (
        coordinator._hosts.acquire(("bundle", "first")),
        mock.patch.object(threaded, "monotonic", autospec=True) as timer,
    ):
        for attempt, now in [(0, 1), (1, 60), (4, 61)]:
            delivery.request.retries = attempt
            timer.return_value = now
            with pytest.raises(Retry) as raised:
                run_task(coordinator, client)
            assert 2 <= raised.value.when <= 5
            args, options = publish.call_args
            assert args[0] == ("workload",)
            assert options["task_id"] == "delivery"
            assert options["queue"] == "io_tasks"
            assert options["retries"] == attempt + 1
            assert options["argsrepr"] == "(<workload>,)"
    launch.assert_called_once()
    assert client.mock_calls == []
    assert warning.call_count == 2
    assert gauge.call_args_list == [
        mock.call("thread_worker.host_capacity_retries", count, tags={"worker": "test-worker"})
        for count in (1, 2, 3)
    ]


@time_machine.travel(1000, tick=False)
@conf_vars({("scheduler", "task_queued_timeout"): "600"})
@pytest.mark.parametrize(("issued", "expires"), [(432, 1900), (600, 1032)])
@mock.patch.object(
    ThreadCoordinator, "execute_task", autospec=True, side_effect=ThreadHostCapacityError("busy")
)
def test_delay_and_startup_must_fit_both_deadlines(execute, delivery, issued, expires):
    with pytest.raises(Ignore):
        run_task(threaded.CeleryThreadCoordinator(), make_client(iat=issued, exp=expires))
    execute.assert_called_once()
    assert threaded._capacity_retries == 0


@time_machine.travel(500, tick=False)
@conf_vars({("scheduler", "task_queued_timeout"): "600"})
@mock.patch.object(ThreadCoordinator, "execute_task", autospec=True)
def test_recheck_deadline_after_startup(execute, delivery):
    delivery.request.retries = 1
    coordinator = threaded.CeleryThreadCoordinator()
    client = make_client(iat=100, exp=540)
    execute.return_value = BaseCoordinator.ExecutionResult(0, "success")
    run_task(coordinator, client)
    with time_machine.travel(510, tick=False), pytest.raises(Ignore):
        execute.call_args.kwargs["before_start"]()
    with time_machine.travel(510, tick=False), pytest.raises(Ignore):
        run_task(coordinator, client)
    execute.assert_called_once()


@pytest.mark.parametrize("claims", [None, "invalid", {}, {"iat": "bad", "exp": 540}])
@mock.patch.object(ThreadCoordinator, "execute_task", autospec=True)
def test_unusable_retry_deadline_never_starts_task(execute, delivery, claims):
    delivery.request.retries = 1
    client = (
        make_client(**claims) if isinstance(claims, dict) else mock.create_autospec(Client, instance=True)
    )
    if claims is None:
        client.auth = None
    elif claims == "invalid":
        client.auth = BearerAuth("invalid")
    with pytest.raises(Ignore):
        run_task(threaded.CeleryThreadCoordinator(), client)
    execute.assert_not_called()


@time_machine.travel(500, tick=False)
@mock.patch.object(threaded.Stats, "gauge", autospec=True)
@mock.patch.object(ThreadCoordinator, "execute_task", autospec=True)
def test_only_successful_first_delivery_resets_gauge(execute, gauge, delivery, monkeypatch):
    coordinator = threaded.CeleryThreadCoordinator()
    client = make_client(iat=470, exp=900)
    monkeypatch.setattr(threaded, "_capacity_retries", 3)
    for retries, code in [(1, 0), (0, 1), (0, 0), (0, 0)]:
        delivery.request.retries = retries
        execute.return_value = BaseCoordinator.ExecutionResult(code, "deferred" if code == 0 else "failed")
        assert run_task(coordinator, client).exit_code == code
    gauge.assert_called_once_with("thread_worker.host_capacity_retries", 0, tags={"worker": "test-worker"})


@time_machine.travel(500, tick=False)
@mock.patch.object(threaded.Stats, "gauge", autospec=True, side_effect=OSError)
@mock.patch.object(
    ThreadCoordinator, "execute_task", autospec=True, side_effect=ThreadHostCapacityError("busy")
)
def test_publish_failure_is_not_counted_and_metric_failure_preserves_retry(
    execute, gauge, delivery, monkeypatch
):
    coordinator = threaded.CeleryThreadCoordinator()
    client = make_client(iat=470, exp=900)
    publish = mock.create_autospec(delivery.apply_async, side_effect=[OSError(), None])
    monkeypatch.setattr(delivery, "apply_async", publish)
    with pytest.raises(Reject):
        run_task(coordinator, client)
    gauge.assert_not_called()
    with pytest.raises(Retry):
        run_task(coordinator, client)
    assert threaded._capacity_retries == 1


@pytest.mark.parametrize(("direct", "error"), [(True, ThreadHostCapacityError), (False, TaskLaunchError)])
@mock.patch.object(ThreadCoordinator, "execute_task", autospec=True)
def test_preserve_other_launch_errors_and_direct_calls(execute, delivery, direct, error):
    delivery.request.called_directly = direct
    execute.side_effect = error("launch")
    with pytest.raises(error, match="launch"):
        run_task(threaded.CeleryThreadCoordinator(), make_client())


@time_machine.travel(500, tick=False)
@mock.patch("airflow.sdk.coordinators._thread_hosts.subprocess.Popen", autospec=True)
def test_default_limit_requeues_only_the_next_distinct_version(launch, delivery, monkeypatch):
    launch.return_value.poll.return_value = None
    coordinator = threaded.CeleryThreadCoordinator()
    client = make_client(iat=470, exp=900)
    monkeypatch.setattr(delivery, "apply_async", mock.create_autospec(delivery.apply_async))
    with ExitStack() as busy:
        hosts = [busy.enter_context(coordinator._hosts.acquire(("bundle", str(i)))) for i in range(24)]
        with coordinator._hosts.acquire(("bundle", "0")) as shared:
            assert shared is hosts[0]
        with pytest.raises(Retry):
            run_task(coordinator, client)
        assert launch.call_count == 24
        launch.return_value.wait.assert_not_called()
        assert coordinator._hosts._idle_seconds == 60
        coordinator._hosts._idle_seconds = 0
