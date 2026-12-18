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

from unittest import mock

import pytest
from kubernetes.client import models as k8s

from airflow.providers.cncf.kubernetes.hooks.kubernetes import AsyncKubernetesHook
from airflow.providers.cncf.kubernetes.triggers.job import KubernetesJobTrigger
from airflow.providers.cncf.kubernetes.utils.pod_manager import PodCommandException, PodManager
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults
from airflow.triggers.base import TriggerEvent

TRIGGER_PATH = "airflow.providers.cncf.kubernetes.triggers.job.{}"
TRIGGER_CLASS = TRIGGER_PATH.format("KubernetesJobTrigger")
HOOK_PATH = "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook"
JOB_NAME = "test-job-name"
POD_NAME = "test-pod-name"
CONTAINER_NAME = "test-container-name"
NAMESPACE = "default"
CONN_ID = "test_kubernetes_conn_id"
POLL_INTERVAL = 2
CLUSTER_CONTEXT = "test-context"
CONFIG_FILE = "/path/to/config/file"
IN_CLUSTER = False
GET_LOGS = True
XCOM_PUSH = False


@pytest.fixture
def trigger():
    return KubernetesJobTrigger(
        job_name=JOB_NAME,
        job_namespace=NAMESPACE,
        pod_names=[
            POD_NAME,
        ],
        pod_namespace=NAMESPACE,
        base_container_name=CONTAINER_NAME,
        kubernetes_conn_id=CONN_ID,
        poll_interval=POLL_INTERVAL,
        cluster_context=CLUSTER_CONTEXT,
        config_file=CONFIG_FILE,
        in_cluster=IN_CLUSTER,
        get_logs=GET_LOGS,
        do_xcom_push=XCOM_PUSH,
    )


class TestKubernetesJobTrigger:
    def test_serialize(self, trigger):
        classpath, kwargs_dict = trigger.serialize()

        assert classpath == TRIGGER_CLASS
        assert kwargs_dict == {
            "job_name": JOB_NAME,
            "job_namespace": NAMESPACE,
            "pod_names": [
                POD_NAME,
            ],
            "pod_namespace": NAMESPACE,
            "base_container_name": CONTAINER_NAME,
            "kubernetes_conn_id": CONN_ID,
            "poll_interval": POLL_INTERVAL,
            "cluster_context": CLUSTER_CONTEXT,
            "config_file": CONFIG_FILE,
            "in_cluster": IN_CLUSTER,
            "get_logs": GET_LOGS,
            "do_xcom_push": XCOM_PUSH,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("poll_interval", [0.5, 60])
    @mock.patch(f"{TRIGGER_CLASS}.hook")
    async def test_run_success(self, mock_hook, trigger, poll_interval):
        trigger.poll_interval = poll_interval
        mock_job = mock.MagicMock()
        mock_job.metadata.name = JOB_NAME
        mock_job.metadata.namespace = NAMESPACE
        mock_hook.wait_until_job_complete.side_effect = mock.AsyncMock(return_value=mock_job)

        mock_pod = mock.MagicMock()
        mock_pod.metadata.name = POD_NAME
        mock_pod.metadata.namespace = NAMESPACE
        mock_hook.get_pod.side_effect = mock.AsyncMock(return_value=mock_pod)

        mock_is_job_failed = mock_hook.is_job_failed
        mock_is_job_failed.return_value = False

        mock_job_dict = mock_job.to_dict.return_value

        event_actual = await trigger.run().asend(None)

        mock_hook.wait_until_job_complete.assert_called_once_with(
            name=JOB_NAME, namespace=NAMESPACE, poll_interval=poll_interval
        )
        mock_job.to_dict.assert_called_once()
        mock_is_job_failed.assert_called_once_with(job=mock_job)
        assert event_actual == TriggerEvent(
            {
                "name": JOB_NAME,
                "namespace": NAMESPACE,
                "pod_names": [
                    POD_NAME,
                ],
                "pod_namespace": NAMESPACE,
                "status": "success",
                "message": "Job completed successfully",
                "job": mock_job_dict,
                "xcom_result": None,
            }
        )

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.hook")
    async def test_run_success_emits_pod_info_when_get_logs_false(self, mock_hook):
        """pod_names/pod_namespace must be in the event even with get_logs=False.

        The operator's execute_complete needs them to clean up monitoring pods.
        """
        trigger_no_logs = KubernetesJobTrigger(
            job_name=JOB_NAME,
            job_namespace=NAMESPACE,
            pod_names=[POD_NAME],
            pod_namespace=NAMESPACE,
            base_container_name=CONTAINER_NAME,
            kubernetes_conn_id=CONN_ID,
            poll_interval=POLL_INTERVAL,
            cluster_context=CLUSTER_CONTEXT,
            config_file=CONFIG_FILE,
            in_cluster=IN_CLUSTER,
            get_logs=False,
            do_xcom_push=XCOM_PUSH,
        )
        mock_job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=NAMESPACE))
        mock_hook.wait_until_job_complete.side_effect = mock.AsyncMock(return_value=mock_job)
        mock_hook.is_job_failed.return_value = False

        event_actual = await trigger_no_logs.run().asend(None)

        assert event_actual.payload["pod_names"] == [POD_NAME]
        assert event_actual.payload["pod_namespace"] == NAMESPACE
        assert event_actual.payload["status"] == "success"

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.hook")
    async def test_run_fail(self, mock_hook, trigger):
        mock_job = mock.MagicMock()
        mock_job.metadata.name = JOB_NAME
        mock_job.metadata.namespace = NAMESPACE
        mock_hook.wait_until_job_complete.side_effect = mock.AsyncMock(return_value=mock_job)

        mock_pod = mock.MagicMock()
        mock_pod.metadata.name = POD_NAME
        mock_pod.metadata.namespace = NAMESPACE
        mock_hook.get_pod.side_effect = mock.AsyncMock(return_value=mock_pod)

        mock_is_job_failed = mock_hook.is_job_failed
        mock_is_job_failed.return_value = "Error"

        mock_job_dict = mock_job.to_dict.return_value

        event_actual = await trigger.run().asend(None)

        mock_hook.wait_until_job_complete.assert_called_once_with(
            name=JOB_NAME, namespace=NAMESPACE, poll_interval=POLL_INTERVAL
        )
        mock_job.to_dict.assert_called_once()
        mock_is_job_failed.assert_called_once_with(job=mock_job)
        assert event_actual == TriggerEvent(
            {
                "name": JOB_NAME,
                "namespace": NAMESPACE,
                "pod_names": [
                    POD_NAME,
                ],
                "pod_namespace": NAMESPACE,
                "status": "error",
                "message": "Job failed with error: Error",
                "job": mock_job_dict,
                "xcom_result": None,
            }
        )

    @mock.patch(TRIGGER_PATH.format("AsyncKubernetesHook"))
    def test_hook(self, mock_hook, trigger):
        hook_expected = mock_hook.return_value

        hook_actual = trigger.hook

        mock_hook.assert_called_once_with(
            conn_id=CONN_ID,
            in_cluster=IN_CLUSTER,
            config_file=CONFIG_FILE,
            cluster_context=CLUSTER_CONTEXT,
        )
        assert hook_actual == hook_expected

    @pytest.mark.asyncio
    @mock.patch(f"{HOOK_PATH}.close", autospec=True)
    async def test_cleanup_closes_hook(self, mock_close, trigger):
        await trigger.cleanup()

        mock_close.assert_awaited_once_with(trigger.hook)

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.pod_manager", new_callable=mock.PropertyMock)
    @mock.patch(f"{TRIGGER_CLASS}.hook", new_callable=mock.PropertyMock)
    async def test_run_do_xcom_push_retry_after_sidecar_stopped(self, mock_hook_prop, mock_pod_manager_prop):
        """Retry pod appears only after the original pod's failed base container sidecar is stopped."""
        trigger = KubernetesJobTrigger(
            job_name=JOB_NAME,
            job_namespace=NAMESPACE,
            pod_names=["pod-1"],
            pod_namespace=NAMESPACE,
            base_container_name=CONTAINER_NAME,
            poll_interval=0,
            do_xcom_push=True,
        )

        mock_hook = mock.create_autospec(AsyncKubernetesHook, instance=True)
        mock_hook_prop.return_value = mock_hook
        mock_pod_manager = mock.create_autospec(PodManager, instance=True)
        mock_pod_manager_prop.return_value = mock_pod_manager

        def _make_pod(name: str, phase: str, base_exit_code: int | None, sidecar_running: bool) -> k8s.V1Pod:
            base_status = k8s.V1ContainerStatus(
                name=CONTAINER_NAME,
                image="img",
                image_id="id",
                ready=False,
                restart_count=0,
                state=k8s.V1ContainerState(
                    terminated=(
                        k8s.V1ContainerStateTerminated(exit_code=base_exit_code)
                        if base_exit_code is not None
                        else None
                    ),
                    running=k8s.V1ContainerStateRunning() if base_exit_code is None else None,
                ),
            )
            sidecar_status = k8s.V1ContainerStatus(
                name=PodDefaults.SIDECAR_CONTAINER_NAME,
                image="sidecar",
                image_id="id",
                ready=sidecar_running,
                restart_count=0,
                state=k8s.V1ContainerState(
                    running=k8s.V1ContainerStateRunning() if sidecar_running else None,
                    terminated=None if sidecar_running else k8s.V1ContainerStateTerminated(exit_code=0),
                ),
            )
            return k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(name=name, namespace=NAMESPACE),
                status=k8s.V1PodStatus(
                    phase=phase,
                    container_statuses=[base_status, sidecar_status],
                    init_container_statuses=[],
                ),
            )

        pod_1_failed_base = _make_pod("pod-1", "Running", base_exit_code=1, sidecar_running=True)
        pod_1_terminated = _make_pod("pod-1", "Failed", base_exit_code=1, sidecar_running=False)
        pod_2_running = _make_pod("pod-2", "Running", base_exit_code=None, sidecar_running=True)
        pod_2_succeeded = _make_pod("pod-2", "Running", base_exit_code=0, sidecar_running=True)

        mock_job = mock.create_autospec(k8s.V1Job, instance=True)
        mock_job.metadata = k8s.V1ObjectMeta(name=JOB_NAME, namespace=NAMESPACE)
        mock_job.to_dict.return_value = {"job": "dict"}

        mock_hook.get_job_status.return_value = mock_job
        mock_hook.is_job_complete.side_effect = [False, False, True]
        mock_hook.is_job_failed.return_value = False
        mock_hook.list_pods.side_effect = [
            [pod_1_failed_base],
            [pod_1_terminated, pod_2_running],
            [pod_1_terminated, pod_2_succeeded],
        ]
        mock_pod_manager.extract_xcom.return_value = '{"result": "ok"}'

        event = await trigger.run().asend(None)

        mock_pod_manager.extract_xcom_kill.assert_called_once_with(pod_1_failed_base)
        mock_hook.wait_until_container_started.assert_awaited_once_with(
            name="pod-2",
            namespace=NAMESPACE,
            container_name=PodDefaults.SIDECAR_CONTAINER_NAME,
            poll_interval=0,
        )
        mock_pod_manager.extract_xcom.assert_called_once_with(pod_2_succeeded)
        assert event.payload["status"] == "success"
        assert event.payload["xcom_result"] == ['{"result": "ok"}']

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.pod_manager", new_callable=mock.PropertyMock)
    @mock.patch(f"{TRIGGER_CLASS}.hook", new_callable=mock.PropertyMock)
    async def test_run_do_xcom_push_parallel_pods(self, mock_hook_prop, mock_pod_manager_prop):
        """For multi-pod parallel Jobs, XCom is extracted from every pod as it finishes."""
        trigger = KubernetesJobTrigger(
            job_name=JOB_NAME,
            job_namespace=NAMESPACE,
            pod_names=["pod-a", "pod-b"],
            pod_namespace=NAMESPACE,
            base_container_name=CONTAINER_NAME,
            poll_interval=0,
            do_xcom_push=True,
        )

        mock_hook = mock.create_autospec(AsyncKubernetesHook, instance=True)
        mock_hook_prop.return_value = mock_hook
        mock_pod_manager = mock.create_autospec(PodManager, instance=True)
        mock_pod_manager_prop.return_value = mock_pod_manager

        def _make_pod(name: str, base_exit_code: int | None) -> k8s.V1Pod:
            return k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(name=name, namespace=NAMESPACE),
                status=k8s.V1PodStatus(
                    phase="Running",
                    container_statuses=[
                        k8s.V1ContainerStatus(
                            name=CONTAINER_NAME,
                            image="img",
                            image_id="id",
                            ready=False,
                            restart_count=0,
                            state=k8s.V1ContainerState(
                                terminated=(
                                    k8s.V1ContainerStateTerminated(exit_code=base_exit_code)
                                    if base_exit_code is not None
                                    else None
                                ),
                                running=k8s.V1ContainerStateRunning() if base_exit_code is None else None,
                            ),
                        ),
                    ],
                    init_container_statuses=[],
                ),
            )

        pod_a_done = _make_pod("pod-a", base_exit_code=0)
        pod_b_running = _make_pod("pod-b", base_exit_code=None)
        pod_b_done = _make_pod("pod-b", base_exit_code=0)

        mock_job = mock.create_autospec(k8s.V1Job, instance=True)
        mock_job.metadata = k8s.V1ObjectMeta(name=JOB_NAME, namespace=NAMESPACE)
        mock_job.to_dict.return_value = {"job": "dict"}

        mock_hook.get_job_status.return_value = mock_job
        mock_hook.is_job_complete.side_effect = [False, True]
        mock_hook.is_job_failed.return_value = False
        mock_hook.list_pods.side_effect = [
            [pod_a_done, pod_b_running],
            [pod_a_done, pod_b_done],
        ]
        mock_pod_manager.extract_xcom.side_effect = ['{"pod": "a"}', '{"pod": "b"}']

        event = await trigger.run().asend(None)

        assert mock_pod_manager.extract_xcom.call_args_list == [
            mock.call(pod_a_done),
            mock.call(pod_b_done),
        ]
        assert event.payload["xcom_result"] == ['{"pod": "a"}', '{"pod": "b"}']

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.pod_manager", new_callable=mock.PropertyMock)
    @mock.patch(f"{TRIGGER_CLASS}.hook", new_callable=mock.PropertyMock)
    async def test_run_do_xcom_push_permanent_failure_stops_sidecars(
        self, mock_hook_prop, mock_pod_manager_prop
    ):
        """When all retry attempts fail, sidecars are stopped and the trigger yields error without hanging."""
        trigger = KubernetesJobTrigger(
            job_name=JOB_NAME,
            job_namespace=NAMESPACE,
            pod_names=["pod-1"],
            pod_namespace=NAMESPACE,
            base_container_name=CONTAINER_NAME,
            poll_interval=0,
            do_xcom_push=True,
        )

        mock_hook = mock.create_autospec(AsyncKubernetesHook, instance=True)
        mock_hook_prop.return_value = mock_hook
        mock_pod_manager = mock.create_autospec(PodManager, instance=True)
        mock_pod_manager_prop.return_value = mock_pod_manager

        def _make_failed_pod(name: str, sidecar_running: bool) -> k8s.V1Pod:
            return k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(name=name, namespace=NAMESPACE),
                status=k8s.V1PodStatus(
                    phase="Running" if sidecar_running else "Failed",
                    container_statuses=[
                        k8s.V1ContainerStatus(
                            name=CONTAINER_NAME,
                            image="img",
                            image_id="id",
                            ready=False,
                            restart_count=0,
                            state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=1)),
                        ),
                        k8s.V1ContainerStatus(
                            name=PodDefaults.SIDECAR_CONTAINER_NAME,
                            image="sidecar",
                            image_id="id",
                            ready=sidecar_running,
                            restart_count=0,
                            state=k8s.V1ContainerState(
                                running=k8s.V1ContainerStateRunning() if sidecar_running else None,
                                terminated=None
                                if sidecar_running
                                else k8s.V1ContainerStateTerminated(exit_code=0),
                            ),
                        ),
                    ],
                    init_container_statuses=[],
                ),
            )

        pod_1_running_sidecar = _make_failed_pod("pod-1", sidecar_running=True)
        pod_1_stopped = _make_failed_pod("pod-1", sidecar_running=False)
        pod_2_running_sidecar = _make_failed_pod("pod-2", sidecar_running=True)

        mock_job = mock.create_autospec(k8s.V1Job, instance=True)
        mock_job.metadata = k8s.V1ObjectMeta(name=JOB_NAME, namespace=NAMESPACE)
        mock_job.to_dict.return_value = {"job": "dict"}

        mock_hook.get_job_status.return_value = mock_job
        mock_hook.is_job_complete.side_effect = [False, True]
        mock_hook.is_job_failed.return_value = "BackoffLimitExceeded"
        mock_hook.list_pods.side_effect = [
            [pod_1_running_sidecar],
            [pod_1_stopped, pod_2_running_sidecar],
        ]

        event = await trigger.run().asend(None)

        assert mock_pod_manager.extract_xcom_kill.call_args_list == [
            mock.call(pod_1_running_sidecar),
            mock.call(pod_2_running_sidecar),
        ]
        mock_pod_manager.extract_xcom.assert_not_called()
        assert event.payload["status"] == "error"
        assert event.payload["message"] == "Job failed with error: BackoffLimitExceeded"
        assert event.payload["xcom_result"] == []

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.pod_manager", new_callable=mock.PropertyMock)
    @mock.patch(f"{TRIGGER_CLASS}.hook", new_callable=mock.PropertyMock)
    async def test_run_do_xcom_push_extract_xcom_kill_error_resilience(
        self, mock_hook_prop, mock_pod_manager_prop
    ):
        """If extract_xcom_kill raises PodCommandException, the trigger logs a warning and continues."""
        trigger = KubernetesJobTrigger(
            job_name=JOB_NAME,
            job_namespace=NAMESPACE,
            pod_names=["pod-1"],
            pod_namespace=NAMESPACE,
            base_container_name=CONTAINER_NAME,
            poll_interval=0,
            do_xcom_push=True,
        )

        mock_hook = mock.create_autospec(AsyncKubernetesHook, instance=True)
        mock_hook_prop.return_value = mock_hook
        mock_pod_manager = mock.create_autospec(PodManager, instance=True)
        mock_pod_manager_prop.return_value = mock_pod_manager

        pod_1_failed = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="pod-1", namespace=NAMESPACE),
            status=k8s.V1PodStatus(
                phase="Running",
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name=CONTAINER_NAME,
                        image="img",
                        image_id="id",
                        ready=False,
                        restart_count=0,
                        state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=1)),
                    ),
                    k8s.V1ContainerStatus(
                        name=PodDefaults.SIDECAR_CONTAINER_NAME,
                        image="sidecar",
                        image_id="id",
                        ready=True,
                        restart_count=0,
                        state=k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
                    ),
                ],
                init_container_statuses=[],
            ),
        )
        pod_2_succeeded = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="pod-2", namespace=NAMESPACE),
            status=k8s.V1PodStatus(
                phase="Running",
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name=CONTAINER_NAME,
                        image="img",
                        image_id="id",
                        ready=False,
                        restart_count=0,
                        state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0)),
                    ),
                ],
                init_container_statuses=[],
            ),
        )

        mock_job = mock.create_autospec(k8s.V1Job, instance=True)
        mock_job.metadata = k8s.V1ObjectMeta(name=JOB_NAME, namespace=NAMESPACE)
        mock_job.to_dict.return_value = {"job": "dict"}

        mock_hook.get_job_status.return_value = mock_job
        mock_hook.is_job_complete.side_effect = [False, True]
        mock_hook.is_job_failed.return_value = False
        mock_hook.list_pods.side_effect = [[pod_1_failed], [pod_1_failed, pod_2_succeeded]]
        mock_pod_manager.extract_xcom_kill.side_effect = PodCommandException("kill failed")
        mock_pod_manager.extract_xcom.return_value = '{"ok": true}'

        event = await trigger.run().asend(None)

        mock_pod_manager.extract_xcom_kill.assert_called_once_with(pod_1_failed)
        mock_pod_manager.extract_xcom.assert_called_once_with(pod_2_succeeded)
        assert event.payload["status"] == "success"
        assert event.payload["xcom_result"] == ['{"ok": true}']
