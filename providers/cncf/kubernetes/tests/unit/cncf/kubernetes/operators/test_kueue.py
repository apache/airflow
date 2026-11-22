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
from contextlib import nullcontext
from datetime import datetime, timedelta
from typing import cast
from unittest import mock

import pytest
import tenacity
from kubernetes.client import BatchV1Api, CoreV1Api, models as k8s
from kubernetes.client.rest import ApiException
from kubernetes.utils import FailToCreateError
from urllib3.exceptions import ProtocolError

from airflow.models.dag import DAG
from airflow.models.taskinstance import TaskInstance
from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.operators.job import KubernetesJobOperator
from airflow.providers.cncf.kubernetes.operators.kueue import (
    KubernetesInstallKueueOperator,
    KubernetesStartKueueJobOperator,
)
from airflow.providers.cncf.kubernetes.triggers.kueue import KubernetesKueueJobTrigger, build_job_event
from airflow.providers.cncf.kubernetes.utils.pod_manager import OnKillAction, PodManager, XComRetrievalError
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred

from unit.cncf.kubernetes.triggers.test_kueue import (
    JOB_NAME,
    NAMESPACE,
    POD_LABEL_SELECTOR,
    build_job,
    build_pod,
)

TEST_TASK_ID = "test_task"
TEST_K8S_CONN_ID = "test_kubernetes_conn_id"
TEST_ERROR_CLASS = "TestException"
TEST_ERROR_BODY = "Test Exception Body"
TEST_QUEUE_NAME = "test-queue-name"

KUEUE_VERSION = "9.0.1"
KUEUE_YAML_URL = f"https://github.com/kubernetes-sigs/kueue/releases/download/{KUEUE_VERSION}/manifests.yaml"
KUEUE_OPERATORS_PATH = "airflow.providers.cncf.kubernetes.operators.kueue.{}"


class TestKubernetesInstallKueueOperator:
    def setup_method(self):
        self.operator = KubernetesInstallKueueOperator(
            task_id=TEST_TASK_ID,
            kueue_version=KUEUE_VERSION,
            kubernetes_conn_id=TEST_K8S_CONN_ID,
        )

    def test_template_fields(self):
        expected_template_fields = {"kueue_version", "kubernetes_conn_id"}
        assert set(KubernetesInstallKueueOperator.template_fields) == expected_template_fields

    def test_kueue_yaml_url_uses_rendered_version(self):
        with DAG("kueue", schedule=None, start_date=datetime(2020, 1, 1)):
            op = KubernetesInstallKueueOperator(
                task_id=TEST_TASK_ID,
                kueue_version="{{ params.v }}",
                kubernetes_conn_id=TEST_K8S_CONN_ID,
            )
        op.render_template_fields({"params": {"v": "v0.9.1"}})
        assert (
            op._kueue_yaml_url
            == "https://github.com/kubernetes-sigs/kueue/releases/download/v0.9.1/manifests.yaml"
        )

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesHook"), autospec=True)
    def test_hook(self, mock_hook):
        mock_hook_instance = mock_hook.return_value

        actual_hook = self.operator.hook

        mock_hook.assert_called_once_with(conn_id=TEST_K8S_CONN_ID)
        assert actual_hook == mock_hook_instance

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesInstallKueueOperator.log"), autospec=True)
    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesHook"), autospec=True)
    def test_execute(self, mock_hook, mock_log):
        mock_get_yaml_content_from_file = mock_hook.return_value.get_yaml_content_from_file
        mock_yaml_objects = mock_get_yaml_content_from_file.return_value

        self.operator.execute(context={})

        mock_get_yaml_content_from_file.assert_called_once_with(kueue_yaml_url=KUEUE_YAML_URL)
        mock_hook.return_value.apply_from_yaml_file.assert_called_once_with(yaml_objects=mock_yaml_objects)
        mock_hook.return_value.check_kueue_deployment_running.assert_called_once_with(
            name="kueue-controller-manager",
            namespace="kueue-system",
        )
        mock_log.info.assert_called_once_with("Kueue installed successfully!")

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesInstallKueueOperator.log"), autospec=True)
    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesHook"), autospec=True)
    def test_execute_already_exist(self, mock_hook, mock_log):
        mock_get_yaml_content_from_file = mock_hook.return_value.get_yaml_content_from_file
        mock_yaml_objects = mock_get_yaml_content_from_file.return_value
        mock_apply_from_yaml_file = mock_hook.return_value.apply_from_yaml_file
        api_exceptions = [
            mock.MagicMock(body=json.dumps({"reason": "AlreadyExists"}), spec=ApiException) for _ in range(4)
        ]
        mock_apply_from_yaml_file.side_effect = FailToCreateError(api_exceptions)

        self.operator.execute(context={})

        mock_get_yaml_content_from_file.assert_called_once_with(kueue_yaml_url=KUEUE_YAML_URL)
        mock_apply_from_yaml_file.assert_called_once_with(yaml_objects=mock_yaml_objects)
        mock_hook.return_value.check_kueue_deployment_running.assert_not_called()
        mock_log.info.assert_called_once_with("Kueue is already enabled for the cluster")

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesInstallKueueOperator.log"), autospec=True)
    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesHook"), autospec=True)
    def test_execute_error(self, mock_hook, mock_log):
        mock_get_yaml_content_from_file = mock_hook.return_value.get_yaml_content_from_file
        mock_yaml_objects = mock_get_yaml_content_from_file.return_value
        mock_apply_from_yaml_file = mock_hook.return_value.apply_from_yaml_file
        api_exceptions = [
            mock.MagicMock(body=json.dumps({"reason": "AlreadyExists"}), spec=ApiException),
            mock.MagicMock(
                body=json.dumps({"reason": TEST_ERROR_CLASS, "body": TEST_ERROR_BODY}), spec=ApiException
            ),
            mock.MagicMock(
                body=json.dumps({"reason": TEST_ERROR_CLASS, "body": TEST_ERROR_BODY}), spec=ApiException
            ),
        ]
        mock_apply_from_yaml_file.side_effect = FailToCreateError(api_exceptions)
        expected_error_message = f"{TEST_ERROR_BODY}\n{TEST_ERROR_BODY}"

        with pytest.raises(AirflowException, match=expected_error_message):
            self.operator.execute(context={})

        mock_get_yaml_content_from_file.assert_called_once_with(kueue_yaml_url=KUEUE_YAML_URL)
        mock_apply_from_yaml_file.assert_called_once_with(yaml_objects=mock_yaml_objects)
        mock_hook.return_value.check_kueue_deployment_running.assert_not_called()
        mock_log.info.assert_called_once_with("Kueue is already enabled for the cluster")

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesInstallKueueOperator.log"), autospec=True)
    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesHook"), autospec=True)
    def test_execute_non_json_response(self, mock_hook, mock_log):
        """Test handling of non-JSON API response bodies (e.g., 429 errors)."""
        mock_get_yaml_content_from_file = mock_hook.return_value.get_yaml_content_from_file
        mock_yaml_objects = mock_get_yaml_content_from_file.return_value
        mock_apply_from_yaml_file = mock_hook.return_value.apply_from_yaml_file

        # Create mock exceptions with non-JSON bodies (simulating 429 errors)
        api_exceptions = [
            mock.MagicMock(
                body="Too many requests, please try again later.", reason="TooManyRequests", spec=ApiException
            ),
            mock.MagicMock(body="", reason="RateLimited", spec=ApiException),  # Empty body case
        ]
        mock_apply_from_yaml_file.side_effect = FailToCreateError(api_exceptions)
        expected_error_message = "Too many requests, please try again later.\nRateLimited"

        with pytest.raises(AirflowException, match=expected_error_message):
            self.operator.execute(context={})

        mock_get_yaml_content_from_file.assert_called_once_with(kueue_yaml_url=KUEUE_YAML_URL)
        mock_apply_from_yaml_file.assert_called_once_with(yaml_objects=mock_yaml_objects)
        mock_hook.return_value.check_kueue_deployment_running.assert_not_called()


class TestKubernetesStartKueueJobOperator:
    def test_template_fields(self):
        expected_template_fields = {"queue_name"} | set(KubernetesJobOperator.template_fields)
        assert set(KubernetesStartKueueJobOperator.template_fields) == expected_template_fields

    def test_init(self):
        operator = KubernetesStartKueueJobOperator(
            task_id=TEST_TASK_ID, queue_name=TEST_QUEUE_NAME, suspend=True
        )

        assert operator.queue_name == TEST_QUEUE_NAME
        assert operator.suspend is True
        assert operator.labels == {"kueue.x-k8s.io/queue-name": TEST_QUEUE_NAME}
        assert operator.annotations == {"kueue.x-k8s.io/queue-name": TEST_QUEUE_NAME}

    def test_init_suspend_is_false(self):
        expected_error_message = (
            "The `suspend` parameter can't be False. If you want to use Kueue for running Job"
            " in a Kubernetes cluster, set the `suspend` parameter to True."
        )
        with pytest.raises(AirflowException, match=expected_error_message):
            KubernetesStartKueueJobOperator(task_id=TEST_TASK_ID, queue_name=TEST_QUEUE_NAME, suspend=False)

    @mock.patch(KUEUE_OPERATORS_PATH.format("KubernetesStartKueueJobOperator.log"), autospec=True)
    def test_init_suspend_is_none(self, mock_log):
        expected_info_message = (
            "You have not set parameter `suspend` in class %s. "
            "For running a Job in Kueue the `suspend` parameter has been set to True."
        )
        operator = KubernetesStartKueueJobOperator(
            task_id=TEST_TASK_ID,
            queue_name=TEST_QUEUE_NAME,
        )

        assert operator.queue_name == TEST_QUEUE_NAME
        assert operator.suspend is True
        assert operator.labels == {"kueue.x-k8s.io/queue-name": TEST_QUEUE_NAME}
        assert operator.annotations == {"kueue.x-k8s.io/queue-name": TEST_QUEUE_NAME}
        mock_log.info.assert_called_once_with(expected_info_message, "KubernetesStartKueueJobOperator")


class TestKubernetesStartKueueJobOperatorWait:
    @pytest.fixture(autouse=True)
    def setup_mocks(self):
        operator_class = KubernetesStartKueueJobOperator
        with (
            mock.patch.object(
                operator_class, "hook", mock.create_autospec(KubernetesHook, instance=True)
            ) as self.mock_hook,
            mock.patch.object(
                operator_class, "client", mock.create_autospec(CoreV1Api, instance=True)
            ) as self.mock_client,
            mock.patch.object(
                operator_class, "pod_manager", mock.create_autospec(PodManager, instance=True)
            ) as self.mock_pod_manager,
            mock.patch.object(
                operator_class, "job_client", mock.create_autospec(BatchV1Api, instance=True)
            ) as self.mock_job_client,
            mock.patch.object(operator_class, "post_complete_action", autospec=True),
            mock.patch.object(
                operator_class, "build_job_request_obj", autospec=True, return_value=build_job(True)
            ),
            mock.patch.object(
                operator_class,
                "create_job",
                autospec=True,
                side_effect=lambda operator, job_request_obj: job_request_obj,
            ) as self.mock_create_job,
        ):
            self.mock_hook.get_pod.side_effect = lambda name, namespace: self.pods[name]
            yield

    @staticmethod
    def build_context() -> dict:
        return {"ti": mock.MagicMock(spec=TaskInstance, try_number=1)}

    def set_pods(self, *pod_lists: list[k8s.V1Pod]) -> None:
        """Make each list_namespaced_pod call return the next list of pods."""
        self.pods = {cast("k8s.V1ObjectMeta", pod.metadata).name: pod for pods in pod_lists for pod in pods}
        self.mock_client.list_namespaced_pod.side_effect = [k8s.V1PodList(items=pods) for pods in pod_lists]

    def build_operator(self, **kwargs) -> KubernetesStartKueueJobOperator:
        return KubernetesStartKueueJobOperator(
            task_id=TEST_TASK_ID,
            queue_name=TEST_QUEUE_NAME,
            namespace=NAMESPACE,
            wait_until_job_complete=True,
            job_poll_interval=0,
            **kwargs,
        )

    @mock.patch.object(KubernetesJobOperator, "execute", autospec=True)
    def test_execute_without_wait_runs_job_operator(self, mock_execute):
        operator = self.build_operator()
        operator.wait_until_job_complete = False

        assert operator.execute({}) == mock_execute.return_value
        self.mock_hook.get_job_status.assert_not_called()

    def test_execute_raises_when_parallelism_is_less_than_1(self):
        with pytest.raises(ValueError, match="parallelism cannot be less than 1"):
            self.build_operator(parallelism=0).execute(self.build_context())
        self.mock_create_job.assert_not_called()

    def test_execute_waits_through_preemption_and_reads_pods_of_last_run(self):
        """Kueue admits the Job, preempts it (its first pod is deleted), admits it again, then it completes."""
        last_run = build_pod("last-run", base="terminated", sidecar="running", phase="Succeeded")
        self.set_pods([build_pod("first-run", base="running", sidecar="running")], [last_run], [last_run])
        self.mock_hook.get_job_status.side_effect = [
            build_job(True),
            build_job(False),
            build_job(True),
            build_job(False),
            build_job(False, "Complete"),
        ]
        self.mock_pod_manager.extract_xcom.return_value = '{"a": 1}'

        result = self.build_operator(do_xcom_push=True, get_logs=True).execute(self.build_context())

        assert result == {"a": 1}
        self.mock_hook.get_job_status.assert_called_with(job_name=JOB_NAME, namespace=NAMESPACE)
        self.mock_client.list_namespaced_pod.assert_called_with(
            namespace=NAMESPACE, label_selector=POD_LABEL_SELECTOR
        )
        self.mock_pod_manager.extract_xcom.assert_called_once_with(last_run, ignore_kill_failure=False)
        self.mock_pod_manager.fetch_requested_container_logs.assert_called_once_with(
            pod=last_run, containers="base"
        )

    def test_execute_writes_logs_of_pods_when_job_failed(self):
        failed = build_pod("failed", base="terminated", phase="Failed")
        self.set_pods([failed])
        self.mock_hook.get_job_status.side_effect = [build_job(True), build_job(False, "Failed")]

        with pytest.raises(AirflowException, match="Job failed with error: BackoffLimitExceeded"):
            self.build_operator(get_logs=True, container_logs=["base", "side"]).execute(self.build_context())
        self.mock_pod_manager.fetch_requested_container_logs.assert_called_once_with(
            pod=failed, containers=["base", "side"]
        )

    def test_execute_complete_writes_logs_of_other_pods_when_logs_of_a_pod_cannot_be_read(self):
        evicted = build_pod("evicted", phase="Failed")
        succeeded = build_pod("succeeded", base="terminated", phase="Succeeded")
        self.set_pods([evicted, succeeded])
        self.mock_pod_manager.fetch_requested_container_logs.side_effect = [ApiException(status=400), []]
        event = build_job_event(build_job(False, "Complete", succeeded=1), {})

        self.build_operator(get_logs=True).execute_complete(self.build_context(), event)

        assert self.mock_pod_manager.fetch_requested_container_logs.call_args_list == [
            mock.call(pod=evicted, containers="base"),
            mock.call(pod=succeeded, containers="base"),
        ]

    def test_execute_deferrable_defers_to_kueue_job_trigger_until_execution_timeout(self):
        with pytest.raises(TaskDeferred) as deferred:
            self.build_operator(deferrable=True, execution_timeout=timedelta(minutes=5)).execute(
                self.build_context()
            )

        assert isinstance(deferred.value.trigger, KubernetesKueueJobTrigger)
        assert deferred.value.method_name == "execute_complete"
        assert deferred.value.timeout == timedelta(minutes=5)
        self.mock_client.list_namespaced_pod.assert_not_called()

    def test_execute_deferrable_hands_job_deletion_settings_of_on_kill_to_trigger(self):
        with pytest.raises(TaskDeferred) as deferred:
            self.build_operator(
                deferrable=True,
                on_kill_propagation_policy="Background",
                termination_grace_period=30,
                on_kill_action="keep_pod",
            ).execute(self.build_context())

        assert deferred.value.trigger.on_kill_propagation_policy == "Background"
        assert deferred.value.trigger.termination_grace_period == 30
        assert deferred.value.trigger.on_kill_action == OnKillAction.KEEP_POD

    @pytest.mark.parametrize(
        ("on_kill_action", "expect_deleted"),
        [pytest.param("delete_pod", True, id="delete-pod"), pytest.param("keep_pod", False, id="keep-pod")],
    )
    def test_on_kill_applies_on_kill_action_to_the_job(self, on_kill_action, expect_deleted):
        operator = self.build_operator(on_kill_action=on_kill_action)
        operator.job = build_job(False)

        operator.on_kill()

        if expect_deleted:
            self.mock_job_client.delete_namespaced_job.assert_called_once_with(
                name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Foreground"
            )
        else:
            self.mock_job_client.delete_namespaced_job.assert_not_called()

    def test_process_pod_deletion_keeps_pods_of_the_job(self):
        pod = build_pod("succeeded", base="terminated", phase="Succeeded")

        assert self.build_operator(on_finish_action="delete_pod").process_pod_deletion(pod) is False
        self.mock_pod_manager.delete_pod.assert_not_called()

    @pytest.mark.parametrize(
        ("on_finish_action", "condition", "expect_deleted"),
        [
            pytest.param("delete_pod", "Complete", True, id="delete-pod-complete"),
            pytest.param("delete_pod", "Failed", True, id="delete-pod-failed"),
            pytest.param("delete_succeeded_pod", "Complete", True, id="delete-succeeded-pod-complete"),
            pytest.param("delete_succeeded_pod", "Failed", False, id="delete-succeeded-pod-failed"),
            pytest.param("delete_active_pod", "Complete", False, id="delete-active-pod-complete"),
            pytest.param("keep_pod", "Complete", False, id="keep-pod-complete"),
        ],
    )
    def test_execute_complete_applies_on_finish_action_to_the_job(
        self, on_finish_action, condition, expect_deleted
    ):
        self.set_pods([])
        event = build_job_event(build_job(False, condition), {})

        with pytest.raises(AirflowException) if condition == "Failed" else nullcontext():
            self.build_operator(on_finish_action=on_finish_action).execute_complete(
                self.build_context(), event
            )

        if expect_deleted:
            self.mock_job_client.delete_namespaced_job.assert_called_once_with(
                name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Background"
            )
        else:
            self.mock_job_client.delete_namespaced_job.assert_not_called()

    @pytest.mark.parametrize(
        "delete_error",
        [ApiException(status=404), ApiException(status=403), ProtocolError("connection reset")],
        ids=["already-deleted", "forbidden", "connection-error"],
    )
    @mock.patch.object(
        KubernetesStartKueueJobOperator._delete_finished_job.retry, "wait", tenacity.wait_none()
    )
    def test_execute_complete_returns_result_when_job_cannot_be_deleted(self, delete_error):
        self.set_pods([build_pod("succeeded", base="terminated", phase="Succeeded")])
        self.mock_job_client.delete_namespaced_job.side_effect = delete_error
        event = build_job_event(build_job(False, "Complete", succeeded=1), {"succeeded": '{"a": 1}'})

        result = self.build_operator(do_xcom_push=True).execute_complete(self.build_context(), event)

        assert result == {"a": 1}
        self.mock_job_client.delete_namespaced_job.assert_called_with(
            name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Background"
        )

    @pytest.mark.parametrize(
        "delete_error", [None, ApiException(status=404)], ids=["job-deleted", "job-already-deleted"]
    )
    @pytest.mark.parametrize(
        "error", ["Trigger timeout", "Trigger/execution timeout"], ids=["airflow-3", "airflow-2"]
    )
    @mock.patch.object(KubernetesJobOperator, "resume_execution", autospec=True)
    @mock.patch.object(
        KubernetesStartKueueJobOperator,
        "job_client",
        new_callable=lambda: mock.create_autospec(BatchV1Api, instance=True),
    )
    def test_resume_execution_deletes_job_when_deferral_timed_out(
        self, mock_job_client, mock_resume_execution, error, delete_error
    ):
        mock_resume_execution.side_effect = AirflowException(error)
        mock_job_client.delete_namespaced_job.side_effect = delete_error
        context = self.build_context()
        context["ti"].task_id = TEST_TASK_ID
        context["ti"].map_index = 1
        context["ti"].xcom_pull.side_effect = lambda task_ids, key, map_indexes: {
            ("job_name", 1): JOB_NAME,
            ("job_namespace", 1): NAMESPACE,
        }[(key, map_indexes)]

        with pytest.raises(AirflowException, match=error):
            self.build_operator(deferrable=True).resume_execution("__fail__", {"error": error}, context)
        mock_job_client.delete_namespaced_job.assert_called_once_with(
            name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Foreground"
        )

    @pytest.mark.parametrize(
        ("delete_errors", "expected_calls"),
        [
            ([ApiException(status=503), None], 2),
            ([ProtocolError("connection reset"), None], 2),
            ([ApiException(status=503), ApiException(status=404)], 2),
            ([ApiException(status=403)], 1),
        ],
        ids=["retried-api-error", "retried-connection-error", "deleted-by-first-try", "not-retried"],
    )
    @mock.patch.object(KubernetesJobOperator._delete_job.retry, "wait", tenacity.wait_none())
    @mock.patch.object(KubernetesJobOperator, "resume_execution", autospec=True)
    @mock.patch.object(
        KubernetesStartKueueJobOperator,
        "job_client",
        new_callable=lambda: mock.create_autospec(BatchV1Api, instance=True),
    )
    def test_resume_execution_retries_job_deletion_when_deferral_timed_out(
        self, mock_job_client, mock_resume_execution, delete_errors, expected_calls
    ):
        mock_resume_execution.side_effect = AirflowException("Trigger timeout")
        mock_job_client.delete_namespaced_job.side_effect = delete_errors
        context = self.build_context()
        context["ti"].xcom_pull.side_effect = lambda task_ids, key, map_indexes: {
            "job_name": JOB_NAME,
            "job_namespace": NAMESPACE,
        }[key]

        # The deferral timeout is raised, whatever happened to the Job
        with pytest.raises(AirflowException, match="Trigger timeout"):
            self.build_operator(deferrable=True).resume_execution(
                "__fail__", {"error": "Trigger timeout"}, context
            )
        assert (
            mock_job_client.delete_namespaced_job.call_args_list
            == [mock.call(name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Foreground")]
            * expected_calls
        )

    @mock.patch.object(KubernetesJobOperator, "resume_execution", autospec=True)
    def test_resume_execution_keeps_job_when_deferral_timed_out_with_keep_pod(self, mock_resume_execution):
        mock_resume_execution.side_effect = AirflowException("Trigger timeout")
        context = self.build_context()
        context["ti"].xcom_pull.side_effect = lambda task_ids, key, map_indexes: {
            "job_name": JOB_NAME,
            "job_namespace": NAMESPACE,
        }[key]

        with pytest.raises(AirflowException, match="Trigger timeout"):
            self.build_operator(deferrable=True, on_kill_action="keep_pod").resume_execution(
                "__fail__", {"error": "Trigger timeout"}, context
            )
        self.mock_job_client.delete_namespaced_job.assert_not_called()

    @mock.patch.object(KubernetesJobOperator, "resume_execution", autospec=True)
    @mock.patch.object(
        KubernetesStartKueueJobOperator,
        "job_client",
        new_callable=lambda: mock.create_autospec(BatchV1Api, instance=True),
    )
    def test_resume_execution_deletes_no_job_when_job_name_was_not_pushed(
        self, mock_job_client, mock_resume_execution
    ):
        mock_resume_execution.side_effect = AirflowException("Trigger timeout")
        context = self.build_context()
        context["ti"].xcom_pull.return_value = None

        with pytest.raises(AirflowException, match="Trigger timeout"):
            self.build_operator(deferrable=True).resume_execution(
                "__fail__", {"error": "Trigger timeout"}, context
            )
        mock_job_client.delete_namespaced_job.assert_not_called()

    @mock.patch.object(KubernetesJobOperator, "resume_execution", autospec=True)
    @mock.patch.object(
        KubernetesStartKueueJobOperator,
        "job_client",
        new_callable=lambda: mock.create_autospec(BatchV1Api, instance=True),
    )
    def test_resume_execution_keeps_job_when_trigger_failed(self, mock_job_client, mock_resume_execution):
        mock_resume_execution.side_effect = AirflowException("Trigger failure")

        with pytest.raises(AirflowException, match="Trigger failure"):
            self.build_operator(deferrable=True).resume_execution(
                "__fail__", {"error": "Trigger failure"}, self.build_context()
            )
        mock_job_client.delete_namespaced_job.assert_not_called()

    @pytest.mark.parametrize("xcom_result", [None, ['{"a": 1}']], ids=["without-xcom", "with-xcom"])
    @mock.patch.object(KubernetesJobOperator, "execute_complete", autospec=True)
    def test_execute_complete_hands_event_of_job_trigger_to_job_operator(
        self, mock_execute_complete, xcom_result
    ):
        """A task deferred to KubernetesJobTrigger by an earlier provider version resumes after the upgrade."""
        event = {
            "name": JOB_NAME,
            "namespace": NAMESPACE,
            "pod_names": ["pod"],
            "pod_namespace": NAMESPACE,
            "status": "success",
            "message": "Job completed successfully",
            "job": build_job(False, "Complete", succeeded=1).to_dict(),
            "xcom_result": xcom_result,
        }
        operator = self.build_operator(do_xcom_push=True)
        context = self.build_context()

        assert operator.execute_complete(context, event) == mock_execute_complete.return_value
        mock_execute_complete.assert_called_once_with(operator, context, event)
        self.mock_client.list_namespaced_pod.assert_not_called()
        self.mock_job_client.delete_namespaced_job.assert_called_once_with(
            name=JOB_NAME, namespace=NAMESPACE, propagation_policy="Background"
        )

    def test_execute_complete_returns_xcom_of_succeeded_pods_of_the_job(self):
        self.set_pods(
            [
                build_pod("succeeded", base="terminated", phase="Succeeded"),
                build_pod("failed", base="terminated", phase="Failed"),
                build_pod("other-job", base="terminated", phase="Succeeded", owner_uid="other-job-uid"),
            ]
        )
        event = build_job_event(
            build_job(False, "Complete", succeeded=1),
            {"succeeded": '{"a": 1}', "failed": '{"b": 2}', "preempted": "3", "other-job": '{"c": 3}'},
        )

        result = self.build_operator(do_xcom_push=True, unwrap_single=False).execute_complete(
            self.build_context(), event
        )

        assert result == [{"a": 1}]

    def test_execute_complete_orders_xcom_by_pod_name(self):
        self.set_pods(
            [build_pod(name, base="terminated", phase="Succeeded") for name in ("job-1-b", "job-0-a")]
        )
        event = build_job_event(
            build_job(False, "Complete", succeeded=2), {"job-1-b": '{"index": 1}', "job-0-a": '{"index": 0}'}
        )

        result = self.build_operator(do_xcom_push=True).execute_complete(self.build_context(), event)

        assert result == [{"index": 0}, {"index": 1}]

    @pytest.mark.parametrize(
        ("pod_names", "xcom_results"),
        [
            pytest.param(["read"], {"read": '{"a": 1}', "deleted": '{"b": 2}'}, id="succeeded-pod-deleted"),
            pytest.param(["read", "not-read"], {"read": '{"a": 1}'}, id="xcom-of-succeeded-pod-not-read"),
        ],
    )
    def test_execute_complete_raises_when_xcom_of_a_succeeded_pod_is_missing(self, pod_names, xcom_results):
        self.set_pods([build_pod(name, base="terminated", phase="Succeeded") for name in pod_names])
        event = build_job_event(build_job(False, "Complete", succeeded=2), xcom_results)

        with pytest.raises(XComRetrievalError, match="Read the XComs of only 1 of the 2 pods that succeeded"):
            self.build_operator(do_xcom_push=True).execute_complete(self.build_context(), event)
        self.mock_pod_manager.fetch_requested_container_logs.assert_called()
