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

import asyncio
import contextlib
import datetime
import logging
import time
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock

import pytest
from kubernetes.client import models as k8s
from pendulum import DateTime
from sqlalchemy.orm.session import Session

from airflow.providers.cncf.kubernetes.hooks.kubernetes import AsyncKubernetesHook
from airflow.providers.cncf.kubernetes.triggers.pod import ContainerState, KubernetesPodTrigger
from airflow.providers.cncf.kubernetes.utils.pod_manager import PodNotFoundException, PodPhase
from airflow.providers.common.compat.sdk import AirflowException
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_3_PLUS


class _RuntimeTaskInstanceFallback:
    pass


_RUNTIME_TASK_INSTANCE_SPEC: type = _RuntimeTaskInstanceFallback
if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    _RUNTIME_TASK_INSTANCE_SPEC = RuntimeTaskInstance


TRIGGER_PATH = "airflow.providers.cncf.kubernetes.triggers.pod.KubernetesPodTrigger"
HOOK_PATH = "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook"
POD_NAME = "test-pod-name"
NAMESPACE = "default"
CONN_ID = "test_kubernetes_conn_id"
POLL_INTERVAL = 2
CLUSTER_CONTEXT = "test-context"
CONFIG_DICT = {"a": "b"}
IN_CLUSTER = False
GET_LOGS = True
STARTUP_TIMEOUT_SECS = 120
STARTUP_CHECK_INTERVAL_SECS = 0.1
TRIGGER_START_TIME = datetime.datetime.now(tz=datetime.UTC)
FAILED_RESULT_MSG = "Test message that appears when trigger have failed event."
BASE_CONTAINER_NAME = "base"
ON_FINISH_ACTION = "delete_pod"


@pytest.fixture
def trigger():
    return KubernetesPodTrigger(
        pod_name=POD_NAME,
        pod_namespace=NAMESPACE,
        base_container_name=BASE_CONTAINER_NAME,
        kubernetes_conn_id=CONN_ID,
        poll_interval=POLL_INTERVAL,
        cluster_context=CLUSTER_CONTEXT,
        config_dict=CONFIG_DICT,
        in_cluster=IN_CLUSTER,
        get_logs=GET_LOGS,
        startup_timeout=STARTUP_TIMEOUT_SECS,
        startup_check_interval=STARTUP_CHECK_INTERVAL_SECS,
        schedule_timeout=STARTUP_TIMEOUT_SECS,
        trigger_start_time=TRIGGER_START_TIME,
        on_finish_action=ON_FINISH_ACTION,
    )


@pytest.fixture
def mock_time_fixture():
    """Fixture to simulate time passage beyond startup timeout."""
    with mock.patch("time.time", autospec=True) as mock_time:
        start_time = 1000
        mock_time.side_effect = [
            *(start_time + STARTUP_TIMEOUT_SECS * n for n in range(5)),
        ]
        yield mock_time


def get_read_pod_mock_containers(statuses_to_emit=None):
    """
    Emit pods with given phases sequentially.
    `statuses_to_emit` should be a list of bools indicating running or not.
    """

    async def mock_read_namespaced_pod(*args, **kwargs):
        container_mock = MagicMock(spec=k8s.V1ContainerStatus)
        container_mock.state = SimpleNamespace(running=statuses_to_emit.pop(0))
        event_mock = MagicMock(spec=k8s.V1Pod)
        event_mock.status = SimpleNamespace(container_statuses=[container_mock])
        return event_mock

    return mock_read_namespaced_pod


class TestKubernetesPodTrigger:
    @staticmethod
    def _mock_pod_result(result_to_mock):
        return result_to_mock

    def test_serialize(self, trigger):
        classpath, kwargs_dict = trigger.serialize()

        assert classpath == TRIGGER_PATH
        assert kwargs_dict == {
            "pod_name": POD_NAME,
            "pod_namespace": NAMESPACE,
            "base_container_name": BASE_CONTAINER_NAME,
            "kubernetes_conn_id": CONN_ID,
            "connection_extras": None,
            "poll_interval": POLL_INTERVAL,
            "cluster_context": CLUSTER_CONTEXT,
            "config_dict": CONFIG_DICT,
            "in_cluster": IN_CLUSTER,
            "get_logs": GET_LOGS,
            "startup_timeout": STARTUP_TIMEOUT_SECS,
            "startup_check_interval": STARTUP_CHECK_INTERVAL_SECS,
            "schedule_timeout": STARTUP_TIMEOUT_SECS,
            "trigger_start_time": TRIGGER_START_TIME,
            "on_finish_action": ON_FINISH_ACTION,
            "on_kill_action": "delete_pod",
            "termination_grace_period": None,
            "last_log_time": None,
            "logging_interval": None,
            "trigger_kwargs": {},
        }

    def test_serialize_emits_log_events_on_startup_only_when_disabled(self, trigger):
        assert "log_events_on_startup" not in trigger.serialize()[1]

        trigger.log_events_on_startup = False

        _, kwargs_dict = trigger.serialize()

        assert kwargs_dict["log_events_on_startup"] is False

    def test_serialize_emits_pod_uid_only_when_set(self, trigger):
        assert "pod_uid" not in trigger.serialize()[1]

        empty_uid_trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            pod_uid="",
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
        )
        assert empty_uid_trigger.pod_uid is None
        assert "pod_uid" not in empty_uid_trigger.serialize()[1]

        trigger.pod_uid = "uid-123"

        _, kwargs_dict = trigger.serialize()

        assert kwargs_dict["pod_uid"] == "uid-123"

    def test_serialize_with_connection_extras(self):
        extras = {"token": "abc"}
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            kubernetes_conn_id=CONN_ID,
            connection_extras=extras,
            poll_interval=POLL_INTERVAL,
            cluster_context=CLUSTER_CONTEXT,
            config_dict=CONFIG_DICT,
            in_cluster=IN_CLUSTER,
            get_logs=GET_LOGS,
            startup_timeout=STARTUP_TIMEOUT_SECS,
            startup_check_interval=STARTUP_CHECK_INTERVAL_SECS,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            trigger_start_time=TRIGGER_START_TIME,
            on_finish_action=ON_FINISH_ACTION,
        )

        _, kwargs_dict = trigger.serialize()

        assert kwargs_dict["connection_extras"] == extras

    def test_hook_uses_provided_connection_extras(self):
        extras = {"token": "abc"}
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            kubernetes_conn_id=CONN_ID,
            connection_extras=extras,
            poll_interval=POLL_INTERVAL,
            cluster_context=CLUSTER_CONTEXT,
            config_dict=CONFIG_DICT,
            in_cluster=IN_CLUSTER,
            get_logs=GET_LOGS,
            startup_timeout=STARTUP_TIMEOUT_SECS,
            startup_check_interval=STARTUP_CHECK_INTERVAL_SECS,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            trigger_start_time=TRIGGER_START_TIME,
            on_finish_action=ON_FINISH_ACTION,
        )

        assert trigger.hook._extras == extras

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    async def test_run_loop_return_success_event(self, mock_wait_pod, trigger):
        mock_wait_pod.return_value = ContainerState.TERMINATED

        expected_event = TriggerEvent(
            {
                "status": "success",
                "namespace": "default",
                "name": "test-pod-name",
                "message": "All containers inside pod have started successfully.",
            }
        )
        actual_event = await trigger.run().asend(None)

        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_return_waiting_event(
        self, mock_hook, mock_method, mock_wait_pod, trigger, caplog
    ):
        mock_hook.get_pod.return_value = self._mock_pod_result(k8s.V1Pod())
        mock_method.return_value = ContainerState.WAITING

        caplog.set_level(logging.DEBUG)

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        assert not task.done()
        assert "Container is not completed and still working." in caplog.text
        assert f"Sleeping for {POLL_INTERVAL} seconds." in caplog.text

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_return_running_event(
        self, mock_hook, mock_method, mock_wait_pod, trigger, caplog
    ):
        mock_hook.get_pod.return_value = self._mock_pod_result(k8s.V1Pod())
        mock_method.return_value = ContainerState.RUNNING

        caplog.set_level(logging.DEBUG)

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        assert not task.done()
        assert "Container is not completed and still working." in caplog.text
        assert f"Sleeping for {POLL_INTERVAL} seconds." in caplog.text

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_return_failed_event(self, mock_hook, mock_method, mock_wait_pod, trigger):
        mock_hook.get_pod.return_value = self._mock_pod_result(
            mock.MagicMock(
                spec=k8s.V1Pod,
                metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE),
                status=mock.MagicMock(
                    spec=k8s.V1PodStatus,
                    message=FAILED_RESULT_MSG,
                ),
            )
        )
        mock_method.return_value = ContainerState.FAILED

        expected_event = TriggerEvent(
            {
                "status": "failed",
                "namespace": "default",
                "name": "test-pod-name",
                "message": "Container state failed",
                "last_log_time": None,
            }
        )
        actual_event = await trigger.run().asend(None)

        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_emits_timeout_event_when_execution_deadline_reached(
        self, mock_hook, mock_define_state, mock_wait_pod
    ):
        """
        When the execution deadline has already elapsed before the trigger
        starts polling, the trigger immediately emits a timeout event instead
        of entering the polling loop.
        """
        # Already-past deadline → ``run()`` short-circuit trips it.
        past_deadline = 1
        trigger_with_deadline = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            kubernetes_conn_id=CONN_ID,
            poll_interval=POLL_INTERVAL,
            cluster_context=CLUSTER_CONTEXT,
            config_dict=CONFIG_DICT,
            in_cluster=IN_CLUSTER,
            get_logs=GET_LOGS,
            startup_timeout=STARTUP_TIMEOUT_SECS,
            startup_check_interval=STARTUP_CHECK_INTERVAL_SECS,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            trigger_start_time=TRIGGER_START_TIME,
            on_finish_action=ON_FINISH_ACTION,
            trigger_kwargs={"_execution_deadline": past_deadline},
        )
        # If the short-circuit fails, ``_wait_for_pod_start`` would be called
        # next; making it RUNNING ensures the test fails loudly rather than
        # accidentally emitting some other terminal event.
        mock_wait_pod.return_value = ContainerState.RUNNING
        mock_define_state.return_value = ContainerState.RUNNING
        mock_hook.get_pod.return_value = self._mock_pod_result(k8s.V1Pod())

        actual_event = await trigger_with_deadline.run().asend(None)

        # ``last_log_time`` is intentionally absent from this short-circuit and
        # from the ``PodLaunchTimeoutException`` handler — both fire before any
        # log fetching has happened. The mid-poll deadline check (in
        # ``_wait_for_container_completion``) is the only timeout site that
        # carries ``last_log_time`` because that's where it can be meaningfully
        # populated.
        assert actual_event.payload["status"] == "timeout"
        assert actual_event.payload["namespace"] == NAMESPACE
        assert actual_event.payload["name"] == POD_NAME
        assert "execution_timeout" in actual_event.payload["message"]

    @pytest.mark.asyncio
    async def test_run_emits_timeout_when_deadline_passed_during_pod_startup(self):
        """
        The trigger emits a timeout event if the execution deadline expires
        during pod startup.
        """
        trigger_with_deadline = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            kubernetes_conn_id=CONN_ID,
            poll_interval=POLL_INTERVAL,
            cluster_context=CLUSTER_CONTEXT,
            config_dict=CONFIG_DICT,
            in_cluster=IN_CLUSTER,
            get_logs=GET_LOGS,
            startup_timeout=STARTUP_TIMEOUT_SECS,
            startup_check_interval=STARTUP_CHECK_INTERVAL_SECS,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            trigger_start_time=TRIGGER_START_TIME,
            on_finish_action=ON_FINISH_ACTION,
            # Deadline crosses 1 second from now; ``_wait_for_pod_start`` is mocked
            # to never return so only the deadline can break the wait.
            trigger_kwargs={"_execution_deadline": int(time.time()) + 1},
        )

        async def _hang_forever():
            await asyncio.sleep(60)
            return ContainerState.RUNNING

        with mock.patch.object(trigger_with_deadline, "_wait_for_pod_start", _hang_forever):
            actual_event = await trigger_with_deadline.run().asend(None)

        assert actual_event.payload["status"] == "timeout"
        assert "execution_timeout" in actual_event.payload["message"]

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_logging_in_trigger_when_exception_should_execute_successfully(
        self, mock_hook, mock_wait_pod, trigger, caplog
    ):
        """
        Test that KubernetesPodTrigger fires the correct event in case of an error.
        """

        mock_hook.get_pod.side_effect = Exception("Test exception")

        generator = trigger.run()
        actual = await generator.asend(None)
        actual_stack_trace = actual.payload.pop("stack_trace")
        assert (
            TriggerEvent(
                {"name": POD_NAME, "namespace": NAMESPACE, "status": "error", "message": "Test exception"}
            )
            == actual
        )
        assert actual_stack_trace.startswith("Traceback (most recent call last):")

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_logging_in_trigger_when_fail_should_execute_successfully(
        self, mock_hook, mock_method, trigger, caplog
    ):
        """
        Test that KubernetesPodTrigger fires the correct event in case of fail.
        """

        mock_hook.get_pod.return_value = self._mock_pod_result(k8s.V1Pod())
        mock_method.return_value = ContainerState.FAILED
        caplog.set_level(logging.INFO)

        generator = trigger.run()
        await generator.asend(None)
        assert "Waiting up to 120s to get the POD scheduled..." in caplog.text

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("logging_interval", "exp_event"),
        [
            pytest.param(
                0,
                {
                    "status": "success",
                    "last_log_time": DateTime(2022, 1, 1),
                    "name": POD_NAME,
                    "namespace": NAMESPACE,
                },
                id="short_interval",
            ),
        ],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.triggers.pod.datetime", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.triggers.pod.AsyncPodManager.fetch_container_logs_before_current_sec",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.triggers.pod.AsyncKubernetesHook.get_pod", autospec=True)
    async def test_running_log_interval(
        self,
        mock_get_pod,
        mock_fetch_container_logs_before_current_sec,
        mock_wait_pod,
        define_pod_container_state,
        mock_datetime,
        logging_interval,
        exp_event,
    ):
        """
        If log interval given, check that the trigger fetches logs at the right times.
        """
        fixed_now = datetime.datetime(2022, 1, 1, tzinfo=datetime.UTC)
        mock_datetime.datetime.now.side_effect = [
            fixed_now,
            fixed_now + datetime.timedelta(seconds=1),
            fixed_now + datetime.timedelta(seconds=2),
        ]

        mock_datetime.timedelta = datetime.timedelta
        mock_datetime.timezone = datetime.timezone

        async def async_datetime_return(*args, **kwargs):
            return DateTime(2022, 1, 1)

        mock_fetch_container_logs_before_current_sec.side_effect = async_datetime_return
        define_pod_container_state.side_effect = ["running", "running", "terminated"]
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            trigger_start_time=fixed_now,
            base_container_name=BASE_CONTAINER_NAME,
            startup_timeout=5,
            poll_interval=1,
            logging_interval=1,
            last_log_time=DateTime(2022, 1, 1),
        )
        assert await trigger.run().__anext__() == TriggerEvent(exp_event)
        assert mock_fetch_container_logs_before_current_sec.call_count == 2

    @pytest.mark.parametrize(
        ("container_state", "expected_state"),
        [
            (
                {"running": k8s.V1ContainerStateRunning(), "terminated": None, "waiting": None},
                ContainerState.RUNNING,
            ),
            (
                {"running": None, "terminated": k8s.V1ContainerStateTerminated(exit_code=0), "waiting": None},
                ContainerState.TERMINATED,
            ),
            (
                {"running": None, "terminated": None, "waiting": k8s.V1ContainerStateWaiting()},
                ContainerState.WAITING,
            ),
        ],
    )
    def test_define_container_state_should_execute_successfully(
        self, trigger, container_state, expected_state
    ):
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="base", namespace="default"),
            status=k8s.V1PodStatus(
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name="base",
                        image="alpine",
                        image_id="1",
                        ready=True,
                        restart_count=1,
                        state=k8s.V1ContainerState(**container_state),
                    )
                ]
            ),
        )

        assert expected_state == trigger.define_container_state(pod)

    def test_define_pod_container_state_returns_failed_when_init_container_fails(self, trigger):
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="base", namespace="default"),
            status=k8s.V1PodStatus(
                phase=PodPhase.FAILED,
                init_container_statuses=[
                    k8s.V1ContainerStatus(
                        name="init",
                        image="alpine",
                        image_id="1",
                        ready=False,
                        restart_count=0,
                        state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=1)),
                    )
                ],
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name="base",
                        image="alpine",
                        image_id="1",
                        ready=False,
                        restart_count=0,
                        state=k8s.V1ContainerState(
                            waiting=k8s.V1ContainerStateWaiting(reason="PodInitializing")
                        ),
                    )
                ],
            ),
        )

        assert trigger.define_pod_container_state(pod) == ContainerState.FAILED

    def test_define_pod_container_state_returns_terminated_when_pod_succeeds(self, trigger):
        pod = k8s.V1Pod(status=k8s.V1PodStatus(phase=PodPhase.SUCCEEDED))

        assert trigger.define_pod_container_state(pod) == ContainerState.TERMINATED

    def test_define_pod_container_state_falls_back_to_base_container_state_for_non_terminal_pod(
        self, trigger
    ):
        pod = k8s.V1Pod(status=k8s.V1PodStatus(phase=PodPhase.RUNNING))

        with mock.patch.object(
            trigger, "define_container_state", autospec=True, return_value=ContainerState.RUNNING
        ) as mock_define_container_state:
            assert trigger.define_pod_container_state(pod) == ContainerState.RUNNING

        mock_define_container_state.assert_called_once_with(pod)

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_returns_failed_when_pod_failed_and_base_container_waits(
        self, mock_hook, mock_wait_pod, trigger
    ):
        pod = k8s.V1Pod(
            status=k8s.V1PodStatus(
                phase=PodPhase.FAILED,
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name="base",
                        image="alpine",
                        image_id="1",
                        ready=False,
                        restart_count=0,
                        state=k8s.V1ContainerState(
                            waiting=k8s.V1ContainerStateWaiting(reason="PodInitializing")
                        ),
                    )
                ],
            )
        )
        mock_wait_pod.return_value = ContainerState.WAITING
        mock_hook.get_pod.return_value = self._mock_pod_result(pod)

        actual_event = await trigger.run().asend(None)

        assert actual_event == TriggerEvent(
            {
                "status": "failed",
                "namespace": "default",
                "name": "test-pod-name",
                "message": "Container state failed",
                "last_log_time": None,
            }
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("log_events_on_startup", "expected_calls"),
        [(True, 1), (False, 0)],
    )
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.triggers.pod.AsyncPodManager.await_pod_start", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.triggers.pod.AsyncPodManager.watch_pod_events", autospec=True
    )
    @mock.patch(f"{TRIGGER_PATH}._get_pod", autospec=True)
    async def test_wait_for_pod_start_watches_events_only_when_enabled(
        self,
        mock_get_pod,
        mock_watch_events,
        mock_await_start,
        mock_state,
        trigger,
        log_events_on_startup,
        expected_calls,
    ):
        mock_get_pod.return_value = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE))
        mock_state.return_value = ContainerState.RUNNING

        async def _await_pod_start(*_, **__):
            # An autospecced coroutine records its call only once it runs, so let the watcher task start.
            await asyncio.sleep(0)

        mock_await_start.side_effect = _await_pod_start
        trigger.log_events_on_startup = log_events_on_startup

        await trigger._wait_for_pod_start()

        assert mock_watch_events.call_count == expected_calls
        mock_await_start.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_read_events_during_start(self, mock_hook, mock_method, trigger):
        event1 = k8s.CoreV1Event(
            metadata=k8s.V1ObjectMeta(uid="event-uid-1", resource_version="100"),
            message="event 1",
            involved_object=k8s.V1ObjectReference(field_path="object 1"),
        )
        event2 = k8s.CoreV1Event(
            metadata=k8s.V1ObjectMeta(uid="event-uid-2", resource_version="101"),
            message="event 2",
            involved_object=k8s.V1ObjectReference(field_path="object 2"),
        )

        call_count = 0

        async def async_event_generator(*_, **__):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                # First call: return events
                yield event1
                yield event2
            # Subsequent calls: return nothing and stop watching
            trigger.pod_manager.stop_watching_events = True

        mock_hook.watch_pod_events.side_effect = async_event_generator

        pod_pending = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE),
            status=k8s.V1PodStatus(phase=PodPhase.PENDING),
        )
        pod_succeeded = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE),
            status=k8s.V1PodStatus(phase=PodPhase.SUCCEEDED),
        )

        mock_hook.get_pod.side_effect = [pod_pending, pod_pending, pod_succeeded, pod_succeeded]

        mock_method.return_value = ContainerState.TERMINATED

        with mock.patch.object(trigger.pod_manager.log, "info", autospec=True) as mock_log_info:
            generator = trigger.run()
            await generator.asend(None)

            mock_log_info.assert_any_call("The Pod has an Event: %s from %s", "event 1", "object 1")
            mock_log_info.assert_any_call("The Pod has an Event: %s from %s", "event 2", "object 2")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("container_state", [ContainerState.WAITING, ContainerState.UNDEFINED])
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_return_timeout_event(
        self, mock_hook, mock_method, trigger, container_state, mock_time_fixture
    ):
        mock_hook.get_pod.return_value = self._mock_pod_result(
            mock.MagicMock(
                spec=k8s.V1Pod,
                metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE),
                status=k8s.V1PodStatus(phase=PodPhase.PENDING, conditions=[]),
            )
        )
        mock_method.return_value = container_state
        generator = trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent(
                {
                    "name": POD_NAME,
                    "namespace": NAMESPACE,
                    "status": "timeout",
                    "message": "Pod took too long to be scheduled on the cluster, giving up. More than 120s. Check the pod events in kubernetes.",
                }
            )
            == actual
        )

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.define_pod_container_state", autospec=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_loop_return_success_for_completed_pod_after_timeout(
        self, mock_hook, mock_method, trigger, mock_time_fixture
    ):
        """
        Test that the trigger correctly recognizes the pod is not pending even after the timeout has been
        reached. This may happen when a new triggerer process takes over the trigger, the pod already left
        pending state and the timeout has been reached.
        """
        mock_hook.get_pod.return_value = self._mock_pod_result(
            mock.MagicMock(
                spec=k8s.V1Pod,
                metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE),
                status=k8s.V1PodStatus(phase=PodPhase.SUCCEEDED, conditions=[]),
            )
        )
        mock_method.return_value = ContainerState.TERMINATED

        generator = trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent(
                {
                    "name": POD_NAME,
                    "namespace": NAMESPACE,
                    "message": "All containers inside pod have started successfully.",
                    "status": "success",
                }
            )
            == actual
        )

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test__get_pod(self, mock_hook, trigger):
        """
        Test that KubernetesPodTrigger _get_pod is called with the correct arguments.
        """

        mock_hook.get_pod.return_value = self._mock_pod_result(k8s.V1Pod())

        await trigger._get_pod()
        mock_hook.get_pod.assert_called_with(name=POD_NAME, namespace=NAMESPACE)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("exc_count", "call_count"),
        [
            pytest.param(0, 1, id="no exception"),
            pytest.param(2, 3, id="2 exc, 1 success"),
            pytest.param(3, 3, id="max retries"),
        ],
    )
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test__get_pod_retries(
        self,
        mock_hook,
        trigger,
        exc_count,
        call_count,
    ):
        """
        Test that KubernetesPodTrigger _get_pod retries in case of an exception during
        the hook.get_pod call.
        """

        side_effects = [Exception("Test exception") for _ in range(exc_count)] + [k8s.V1Pod()]

        mock_hook.get_pod.side_effect = side_effects
        # We expect the exception to be raised only if the number of retries is exceeded
        context = (
            pytest.raises(Exception, match="Test exception") if exc_count > 2 else contextlib.nullcontext()
        )
        with context:
            await trigger._get_pod()
        assert mock_hook.get_pod.call_count == call_count

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="Triggerer invokes on_kill for user kills only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_on_kill_does_not_delete_when_fired_event(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        trigger._fired_event = True
        await trigger.on_kill()
        mock_hook.delete_pod.assert_not_called()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="Triggerer invokes on_kill for user kills only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_on_kill_does_not_delete_when_on_kill_action_keep_pod(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="keep_pod",
            on_finish_action="delete_pod",
        )
        await trigger.on_kill()
        mock_hook.delete_pod.assert_not_called()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="Triggerer invokes on_kill for user kills only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_on_kill_deletes_pod(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        await trigger.on_kill()
        mock_hook.delete_pod.assert_called_once_with(
            name=POD_NAME,
            namespace=NAMESPACE,
            grace_period_seconds=None,
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="Triggerer invokes on_kill for user kills only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_on_kill_deletes_pod_even_when_on_finish_action_keep_pod(self, mock_hook):
        """on_finish_action is not consulted during kill -- on_kill_action is the sole control."""
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="keep_pod",
        )
        await trigger.on_kill()
        mock_hook.delete_pod.assert_called_once_with(
            name=POD_NAME,
            namespace=NAMESPACE,
            grace_period_seconds=None,
        )

    @pytest.mark.skipif(
        AIRFLOW_V_3_3_PLUS,
        reason="Legacy cleanup path runs only on Airflow < 3.3",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_cleanup_does_not_delete_during_triggerer_restart(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        with mock.patch(
            f"{TRIGGER_PATH}.safe_to_cancel",
            new_callable=mock.AsyncMock,
            spec=KubernetesPodTrigger.safe_to_cancel,
            return_value=False,
        ):
            await trigger.cleanup()
        mock_hook.delete_pod.assert_not_called()

    @pytest.mark.skipif(
        AIRFLOW_V_3_3_PLUS,
        reason="Legacy cleanup path runs only on Airflow < 3.3",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_cleanup_deletes_pod_when_safe_to_cancel(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        with mock.patch(
            f"{TRIGGER_PATH}.safe_to_cancel",
            new_callable=mock.AsyncMock,
            spec=KubernetesPodTrigger.safe_to_cancel,
            return_value=True,
        ):
            await trigger.cleanup()
        mock_hook.delete_pod.assert_called_once_with(
            name=POD_NAME,
            namespace=NAMESPACE,
            grace_period_seconds=None,
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="cleanup skips pod deletion only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_cleanup_noop_on_airflow_3_3_plus(self, mock_hook):
        """On Airflow 3.3.0+, cleanup releases the client and on_kill handles pod deletion."""
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        await trigger.cleanup()
        mock_hook.delete_pod.assert_not_called()
        mock_hook.close.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch(
        f"{TRIGGER_PATH}.get_task_state",
        new_callable=mock.AsyncMock,
        spec=KubernetesPodTrigger.get_task_state,
    )
    async def test_safe_to_cancel_returns_true_when_task_not_deferred(self, mock_get_state):
        mock_get_state.return_value = TaskInstanceState.SUCCESS
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        assert await trigger.safe_to_cancel() is True

    @pytest.mark.asyncio
    @mock.patch(
        f"{TRIGGER_PATH}.get_task_state",
        new_callable=mock.AsyncMock,
        spec=KubernetesPodTrigger.get_task_state,
    )
    async def test_safe_to_cancel_returns_false_when_task_still_deferred(self, mock_get_state):
        mock_get_state.return_value = TaskInstanceState.DEFERRED
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        assert await trigger.safe_to_cancel() is False

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="get_task_state uses RuntimeTaskInstance.get_task_states on Airflow 3.0+",
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_get_task_state_uses_task_id_for_non_mapped_ti(self, mock_get_task_states):
        # Non-mapped TIs (``map_index < 0``) are keyed by plain ``task_id`` in the
        # response, matching the dict-key construction in the execution API's
        # ``get_task_instance_states`` handler.
        run_id = "manual__2026-05-21T00:00:00+00:00"
        mock_get_task_states.return_value = {run_id: {"my_task": TaskInstanceState.SUCCESS}}

        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        trigger.task_instance = MagicMock(
            spec=_RUNTIME_TASK_INSTANCE_SPEC, dag_id="my_dag", task_id="my_task", run_id=run_id, map_index=-1
        )

        assert await trigger.get_task_state() == TaskInstanceState.SUCCESS

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="get_task_state uses RuntimeTaskInstance.get_task_states on Airflow 3.0+",
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_get_task_state_uses_composite_key_for_mapped_ti(self, mock_get_task_states):
        # Regression guard for #67296: mapped TIs (``map_index >= 0``) are
        # keyed by ``f"{task_id}_{map_index}"`` in the response. Without the
        # suffix this lookup would KeyError, which ``cleanup()`` would
        # defensively swallow and skip ``hook.delete_pod()`` -- leaking the
        # pod until ``active_deadline_seconds`` expires on user mark-failed.
        run_id = "manual__2026-05-21T00:00:00+00:00"
        mock_get_task_states.return_value = {run_id: {"map_group.task_a_2": TaskInstanceState.FAILED}}

        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        trigger.task_instance = MagicMock(
            spec=_RUNTIME_TASK_INSTANCE_SPEC,
            dag_id="my_dag",
            task_id="map_group.task_a",
            run_id=run_id,
            map_index=2,
        )

        assert await trigger.get_task_state() == TaskInstanceState.FAILED

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="get_task_state uses RuntimeTaskInstance.get_task_states on Airflow 3.0+",
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_get_task_state_raises_when_mapped_key_missing(self, mock_get_task_states):
        # The wrapped ``AirflowException`` shape is preserved when the
        # response is missing the expected (composite) key, so callers
        # like ``safe_to_cancel`` keep the same behaviour they had before
        # the lookup was fixed.
        run_id = "manual__2026-05-21T00:00:00+00:00"
        # Response has the run_id but not the (``map_group.task_a``, ``2``)
        # entry -- e.g. supervisor has not observed the TI yet.
        mock_get_task_states.return_value = {run_id: {"map_group.task_a_5": "running"}}

        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        trigger.task_instance = MagicMock(
            spec=_RUNTIME_TASK_INSTANCE_SPEC,
            dag_id="my_dag",
            task_id="map_group.task_a",
            run_id=run_id,
            map_index=2,
        )

        with pytest.raises(AirflowException) as exc_info:
            await trigger.get_task_state()

        assert str(exc_info.value) == (
            "TaskInstance with dag_id: my_dag, task_id: map_group.task_a, "
            f"run_id: {run_id} and map_index: 2 is not found"
        )

    @pytest.mark.skipif(
        AIRFLOW_V_3_0_PLUS,
        reason="get_task_instance reads the metadata DB on Airflow 2.x only",
    )
    def test_get_task_instance_reports_identifiers_when_row_missing(self):
        run_id = "manual__2026-05-21T00:00:00+00:00"
        session = mock.MagicMock(spec=Session)
        session.scalar.return_value = None

        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
        )
        trigger.task_instance = SimpleNamespace(
            dag_id="my_dag", task_id="my_task", run_id=run_id, map_index=-1
        )

        with pytest.raises(AirflowException) as exc_info:
            trigger.get_task_instance(session=session)

        assert str(exc_info.value) == (
            "TaskInstance with dag_id: my_dag, task_id: my_task, "
            f"run_id: {run_id} and map_index: -1 is not found"
        )

    @pytest.mark.skipif(
        AIRFLOW_V_3_3_PLUS,
        reason="Legacy cleanup path runs only on Airflow < 3.3",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_cleanup_skips_deletion_when_safe_to_cancel_raises(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        with mock.patch(
            f"{TRIGGER_PATH}.safe_to_cancel",
            new_callable=mock.AsyncMock,
            spec=KubernetesPodTrigger.safe_to_cancel,
            side_effect=Exception("API down"),
        ):
            await trigger.cleanup()
        mock_hook.delete_pod.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("fired_event", "on_kill_action", "safe_result", "delete_error"),
        [
            pytest.param(True, "delete_pod", True, None, id="event-fired"),
            pytest.param(False, "keep_pod", True, None, id="keep-pod"),
            pytest.param(False, "delete_pod", False, None, id="restart"),
            pytest.param(False, "delete_pod", RuntimeError("API down"), None, id="state-error"),
            pytest.param(False, "delete_pod", True, RuntimeError("API down"), id="delete-error"),
            pytest.param(False, "delete_pod", True, None, id="pod-deleted"),
        ],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.triggers.pod.AIRFLOW_V_3_3_PLUS", False)
    @mock.patch(f"{TRIGGER_PATH}.safe_to_cancel", autospec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.triggers.pod.AsyncKubernetesHook", autospec=True)
    async def test_legacy_cleanup_always_closes_hook(
        self, mock_hook_class, mock_safe_to_cancel, fired_event, on_kill_action, safe_result, delete_error
    ):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action=on_kill_action,
        )
        trigger._fired_event = fired_event
        mock_safe_to_cancel.side_effect = [safe_result]
        mock_hook = mock_hook_class.return_value
        mock_hook.delete_pod.side_effect = delete_error

        await trigger.cleanup()

        mock_hook.close.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test__get_pod_returns_pod_when_uid_matches(self, mock_hook, trigger):
        trigger.pod_uid = "uid-123"
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE, uid="uid-123"))
        mock_hook.get_pod.return_value = self._mock_pod_result(pod)

        result = await trigger._get_pod()

        assert result is pod
        mock_hook.get_pod.assert_called_once_with(name=POD_NAME, namespace=NAMESPACE)

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test__get_pod_raises_without_retry_when_uid_mismatches(self, mock_hook, trigger):
        trigger.pod_uid = "uid-original"
        replacement_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE, uid="uid-replacement")
        )
        mock_hook.get_pod.return_value = self._mock_pod_result(replacement_pod)

        with pytest.raises(PodNotFoundException, match="original pod was replaced"):
            await trigger._get_pod()

        mock_hook.get_pod.assert_called_once_with(name=POD_NAME, namespace=NAMESPACE)

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_run_emits_error_event_when_pod_uid_mismatches(self, mock_hook, trigger):
        trigger.pod_uid = "uid-original"
        replacement_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=POD_NAME, namespace=NAMESPACE, uid="uid-replacement")
        )
        mock_hook.get_pod.return_value = self._mock_pod_result(replacement_pod)

        actual_event = await trigger.run().asend(None)

        assert actual_event.payload["status"] == "error"
        assert actual_event.payload["name"] == POD_NAME
        assert actual_event.payload["namespace"] == NAMESPACE
        assert actual_event.payload["pod_uid"] == "uid-original"
        assert "original pod was replaced" in actual_event.payload["message"]
        assert "stack_trace" not in actual_event.payload

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}._wait_for_pod_start", autospec=True)
    async def test_run_includes_pod_uid_in_event_when_set(self, mock_wait_pod, trigger):
        trigger.pod_uid = "uid-123"
        mock_wait_pod.return_value = ContainerState.TERMINATED

        actual_event = await trigger.run().asend(None)

        assert actual_event.payload["pod_uid"] == "uid-123"
        assert actual_event.payload["status"] == "success"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="Triggerer invokes on_kill for user kills only on Airflow 3.3+",
    )
    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_on_kill_passes_pod_uid_to_delete_pod(self, mock_hook):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            pod_uid="uid-123",
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        await trigger.on_kill()
        mock_hook.delete_pod.assert_called_once_with(
            name=POD_NAME,
            namespace=NAMESPACE,
            grace_period_seconds=None,
            pod_uid="uid-123",
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.cncf.kubernetes.triggers.pod.AIRFLOW_V_3_3_PLUS", False)
    @mock.patch(f"{TRIGGER_PATH}.safe_to_cancel", autospec=True, return_value=True)
    @mock.patch(f"{TRIGGER_PATH}.hook", spec=AsyncKubernetesHook)
    async def test_legacy_cleanup_passes_pod_uid_to_delete_pod(self, mock_hook, _mock_safe_to_cancel):
        trigger = KubernetesPodTrigger(
            pod_name=POD_NAME,
            pod_namespace=NAMESPACE,
            pod_uid="uid-123",
            base_container_name=BASE_CONTAINER_NAME,
            trigger_start_time=TRIGGER_START_TIME,
            schedule_timeout=STARTUP_TIMEOUT_SECS,
            on_kill_action="delete_pod",
            on_finish_action="delete_pod",
        )
        await trigger.cleanup()
        mock_hook.delete_pod.assert_called_once_with(
            name=POD_NAME,
            namespace=NAMESPACE,
            grace_period_seconds=None,
            pod_uid="uid-123",
        )
