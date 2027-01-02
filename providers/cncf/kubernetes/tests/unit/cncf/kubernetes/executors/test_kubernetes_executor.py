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

import logging
import random
import re
import string
import time
from datetime import datetime, timedelta
from functools import partial
from queue import Queue
from unittest import mock
from uuid import uuid4

import pytest
import yaml
from aiohttp import ClientConnectionError
from kubernetes.client import ApiClient, CoreV1Api, models as k8s
from kubernetes.client.rest import ApiException
from kubernetes.dynamic.resource import ResourceInstance
from kubernetes_asyncio import client as async_client
from sqlalchemy import inspect
from sqlalchemy.orm import Session
from urllib3 import HTTPConnectionPool, HTTPResponse
from urllib3.exceptions import MaxRetryError, ProtocolError

from airflow.exceptions import AirflowConfigException
from airflow.executors.base_executor import BaseExecutor
from airflow.jobs.job import Job
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.providers.cncf.kubernetes import pod_generator
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor import (
    KubernetesExecutor,
    PodReconciliationError,
    _PodLaunchAttempt,
)
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import (
    ADOPTED,
    TASK_INSTANCE_ID_LABEL,
    KubernetesJob,
    KubernetesResults,
    KubernetesWatch,
)
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils import (
    AirflowKubernetesScheduler,
    KubernetesJobWatcher,
    ResourceVersion,
    _format_pod_log_key,
    collect_pod_failure_details,
    get_base_pod_from_template,
)
from airflow.providers.cncf.kubernetes.kube_client import _get_executor_async_kube_client
from airflow.providers.cncf.kubernetes.kube_config import KubeConfig
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    add_unique_suffix,
    annotations_for_logging_task_metadata,
    annotations_to_key,
    create_unique_id,
    get_logs_task_metadata,
)
from airflow.providers.common.compat.sdk import AirflowException, timezone
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.state import State, TaskInstanceState
from airflow.version import version as airflow_version

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

CORE_V1_API_SPEC = [
    "api_client",
    "create_namespaced_pod",
    "delete_namespaced_pod",
    "list_namespaced_pod",
    "patch_namespaced_pod",
    "read_namespaced_pod",
    "read_namespaced_pod_log",
]

try:
    # Check whether a module-level function from stats is importable.
    from airflow._shared.observability.metrics.stats import gauge  # noqa: F401

    stats_reference = "airflow._shared.observability.metrics.stats"
    _executor_name_tag_key = "executor_class_name"
except ImportError:
    stats_reference = "airflow.executors.base_executor.Stats"
    _executor_name_tag_key = "name"

if AIRFLOW_V_3_0_PLUS:
    from airflow.executors.workloads import BundleInfo, ExecuteTask, TaskInstance as WorkloadTaskInstance

    LOGICAL_DATE_KEY = "logical_date"
else:
    LOGICAL_DATE_KEY = "execution_date"

if AIRFLOW_V_3_3_PLUS:
    from airflow.executors.workloads import ExecuteCallback
    from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod
    from airflow.models.callback import CallbackKey
    from airflow.models.connection_test import ConnectionTestKey, ConnectionTestState
    from airflow.utils.state import CallbackState

if AIRFLOW_V_3_4_PLUS:
    from airflow.executors.workloads.base import WorkloadType

CALLBACK_ID = "12345678-1234-5678-1234-567812345678"
CONNECTION_TEST_ID = "87654321-4321-8765-4321-876543218765"


def test_collect_pod_failure_details_skips_containers_without_state():
    pod = k8s.V1Pod(
        status=k8s.V1PodStatus(
            phase="Failed",
            container_statuses=[
                k8s.V1ContainerStatus(
                    name="pending", image="image", image_id="id", ready=False, restart_count=0
                ),
                k8s.V1ContainerStatus(
                    name="failed",
                    image="image",
                    image_id="id",
                    ready=False,
                    restart_count=0,
                    state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=42)),
                ),
            ],
        )
    )

    details = collect_pod_failure_details(pod, logging.getLogger(__name__))

    assert details is not None
    assert details["container_name"] == "failed"
    assert details["exit_code"] == 42


class TestAirflowKubernetesScheduler:
    @staticmethod
    def _gen_random_string(seed, str_len):
        char_list = []
        for char_seed in range(str_len):
            random.seed(str(seed) * char_seed)
            char_list.append(random.choice(string.printable))
        return "".join(char_list)

    def _cases(self):
        cases = [
            ("my_dag_id", "my-task-id"),
            ("my.dag.id", "my.task.id"),
            ("MYDAGID", "MYTASKID"),
            ("my_dag_id", "my_task_id"),
            ("mydagid" * 200, "my_task_id" * 200),
            ("my_dág_id", "my_tásk_id"),
            ("Компьютер", "niedołężność"),
            ("影師嗎", "中華民國;$"),
        ]

        cases.extend(
            [(self._gen_random_string(seed, 200), self._gen_random_string(seed, 200)) for seed in range(100)]
        )

        return cases

    @staticmethod
    def _is_valid_pod_id(name):
        regex = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
        return len(name) <= 253 and name.islower() and re.match(regex, name)

    @staticmethod
    def _is_safe_label_value(value):
        regex = r"^[^a-z0-9A-Z]*|[^a-zA-Z0-9_\-\.]|[^a-z0-9A-Z]*$"
        return len(value) <= 63 and re.match(regex, value)

    def test_create_pod_id(self):
        for dag_id, task_id in self._cases():
            pod_name = add_unique_suffix(name=create_unique_id(dag_id, task_id))
            assert self._is_valid_pod_id(pod_name), f"dag_id={dag_id!r}, task_id={task_id!r}"

    @mock.patch("airflow.providers.cncf.kubernetes.pod_generator.PodGenerator", autospec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubeConfig", autospec=True)
    def test_get_base_pod_from_template(self, mock_kubeconfig, mock_generator, data_file):
        # Provide non-existent file path,
        # so None will be passed to deserialize_model_dict().
        pod_template_file_path = "/bar/biz"
        get_base_pod_from_template(pod_template_file_path, None)
        assert mock_generator.mock_calls[0][0] == "deserialize_model_dict"
        assert mock_generator.mock_calls[0][1][0] is None

        mock_kubeconfig.pod_template_file = "/foo/bar"
        get_base_pod_from_template(None, mock_kubeconfig)
        assert mock_generator.mock_calls[1][0] == "deserialize_model_dict"
        assert mock_generator.mock_calls[1][1][0] is None

        # Provide existent file path,
        # so loaded YAML file content should be used to call deserialize_model_dict(), rather than None.
        pod_template_file = data_file("pods/template.yaml")
        with open(pod_template_file) as stream:
            expected_pod_dict = yaml.safe_load(stream)

        pod_template_file_path = pod_template_file.as_posix()
        get_base_pod_from_template(pod_template_file_path, None)
        assert mock_generator.mock_calls[2][0] == "deserialize_model_dict"
        assert mock_generator.mock_calls[2][1][0] == expected_pod_dict

        mock_kubeconfig.pod_template_file = pod_template_file.as_posix()
        get_base_pod_from_template(None, mock_kubeconfig)
        assert mock_generator.mock_calls[3][0] == "deserialize_model_dict"
        assert mock_generator.mock_calls[3][1][0] == expected_pod_dict

    def test_make_safe_label_value(self):
        for dag_id, task_id in self._cases():
            case = f"dag_id={dag_id!r}, task_id={task_id!r}"
            safe_dag_id = pod_generator.make_safe_label_value(dag_id)
            assert self._is_safe_label_value(safe_dag_id), case
            safe_task_id = pod_generator.make_safe_label_value(task_id)
            assert self._is_safe_label_value(safe_task_id), case

        dag_id = "my_dag_id"
        assert dag_id == pod_generator.make_safe_label_value(dag_id)
        dag_id = "my_dag_id_" + "a" * 64
        assert pod_generator.make_safe_label_value(dag_id) == "my_dag_id_" + "a" * 43 + "-0ce114c45"

    def test_execution_date_serialize_deserialize(self):
        datetime_obj = datetime.now()
        serialized_datetime = pod_generator.datetime_to_label_safe_datestring(datetime_obj)
        new_datetime_obj = pod_generator.label_safe_datestring_to_datetime(serialized_datetime)

        assert datetime_obj == new_datetime_obj

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_delete_pod_successfully(self, mock_watcher, mock_client, mock_kube_client):
        pod_name = "my-pod-1"
        namespace = "my-namespace-1"

        mock_client.V1DeleteOptions = mock.Mock(
            spec=k8s.V1DeleteOptions, return_value=mock.sentinel.delete_options
        )
        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)
        mock_delete_namespace = mock_kube_client.return_value.delete_namespaced_pod

        kube_executor = KubernetesExecutor()
        kube_executor.job_id = 1
        kube_executor.start()
        try:
            kube_executor.kube_scheduler.delete_pod(pod_name, namespace)
            mock_delete_namespace.assert_called_once()
            assert mock_delete_namespace.call_args.args == (pod_name, namespace)
            assert mock_delete_namespace.call_args.kwargs["body"] is mock.sentinel.delete_options
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_delete_pod_raises_404(self, mock_watcher, mock_client, mock_kube_client):
        pod_name = "my-pod-1"
        namespace = "my-namespace-2"

        mock_client.V1DeleteOptions = mock.Mock(
            spec=k8s.V1DeleteOptions, return_value=mock.sentinel.delete_options
        )
        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)
        mock_delete_namespace = mock_kube_client.return_value.delete_namespaced_pod

        # ApiException is raised because status is not 404
        mock_kube_client.return_value.delete_namespaced_pod.side_effect = ApiException(status=400)
        kube_executor = KubernetesExecutor()
        kube_executor.job_id = 1
        kube_executor.start()

        with pytest.raises(ApiException):
            kube_executor.kube_scheduler.delete_pod(pod_name, namespace)
        mock_delete_namespace.assert_called_once()
        assert mock_delete_namespace.call_args.args == (pod_name, namespace)
        assert mock_delete_namespace.call_args.kwargs["body"] is mock.sentinel.delete_options

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_delete_pod_404_not_raised(self, mock_watcher, mock_client, mock_kube_client):
        pod_name = "my-pod-1"
        namespace = "my-namespace-3"

        mock_client.V1DeleteOptions = mock.Mock(
            spec=k8s.V1DeleteOptions, return_value=mock.sentinel.delete_options
        )
        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)
        mock_delete_namespace = mock_kube_client.return_value.delete_namespaced_pod

        # ApiException not raised because the status is 404
        mock_kube_client.return_value.delete_namespaced_pod.side_effect = ApiException(status=404)
        kube_executor = KubernetesExecutor()
        kube_executor.job_id = 1
        kube_executor.start()
        try:
            kube_executor.kube_scheduler.delete_pod(pod_name, namespace)
            mock_delete_namespace.assert_called_once()
            assert mock_delete_namespace.call_args.args == (pod_name, namespace)
            assert mock_delete_namespace.call_args.kwargs["body"] is mock.sentinel.delete_options
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(
                None,
                {},
                {"status": "200"},
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "200", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_run_pod_async_emits_metrics_on_success(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(namespace="default"))

        mock_api_client = mock.Mock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}

        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)
        mock_kube_client.return_value.api_client = mock_api_client

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name
        kube_executor.job_id = 1
        kube_executor.start()

        try:
            kube_executor.kube_scheduler.run_pod_async(pod)

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_creation",
                tags=timer_tags,
            )

            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_creation_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(
                None,
                {},
                {"status": "429"},
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "429", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_run_pod_async_emits_metrics_on_failure(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(namespace="default"))

        mock_api_client = mock.Mock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}

        mock_kube_client.return_value.api_client = mock_api_client
        mock_kube_client.return_value.create_namespaced_pod.side_effect = ApiException(status=429)

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name
        kube_executor.job_id = 1
        kube_executor.start()

        try:
            with pytest.raises(ApiException):
                kube_executor.kube_scheduler.run_pod_async(pod)

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_creation",
                tags=timer_tags,
            )

            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_creation_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(
                None,
                {},
                {"status": "200"},
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "200", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_delete_pod_emits_metrics_on_success(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        pod_name = "my-pod-1"
        namespace = "my-namespace-1"
        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name

        kube_executor.job_id = 1
        kube_executor.start()
        try:
            kube_executor.kube_scheduler.delete_pod(pod_name, namespace)

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_deletion",
                tags=timer_tags,
            )

            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_deletion_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(
                None,
                {},
                {"status": "429"},
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "429", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_delete_pod_emits_metrics_on_failure(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        pod_name = "my-pod-1"
        namespace = "my-namespace-2"
        mock_kube_client.return_value.delete_namespaced_pod.side_effect = ApiException(status=429)

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name

        kube_executor.job_id = 1
        kube_executor.start()
        try:
            with pytest.raises(ApiException):
                kube_executor.kube_scheduler.delete_pod(pod_name, namespace)

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_deletion",
                tags=timer_tags,
            )
            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_deletion_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(None, {}, {"status": "200"}, id="without_team"),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "200", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_patch_pod_emits_metrics_on_success(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        mock_kube_client.return_value = mock.create_autospec(CoreV1Api, instance=True)

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name
        kube_executor.job_id = 1
        kube_executor.start()

        try:
            kube_executor.kube_scheduler.patch_pod_executor_done(
                pod_name="pod",
                namespace="default",
            )

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_patching",
                tags=timer_tags,
            )

            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_patching_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("team_name", "timer_tags", "status_tags"),
        [
            pytest.param(None, {}, {"status": "429"}, id="without_team"),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                {"status": "429", "team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.Stats",
        spec=["incr", "timer"],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_patch_pod_emits_metrics_on_failure(
        self,
        mock_watcher,
        mock_client,
        mock_kube_client,
        mock_stats,
        team_name,
        timer_tags,
        status_tags,
    ):
        mock_kube_client.return_value.patch_namespaced_pod.side_effect = ApiException(status=429)

        kube_executor = KubernetesExecutor()
        kube_executor.team_name = team_name
        kube_executor.job_id = 1
        kube_executor.start()

        try:
            kube_executor.kube_scheduler.patch_pod_executor_done(
                pod_name="pod",
                namespace="default",
            )

            mock_stats.timer.assert_any_call(
                "kubernetes_executor.pod_patching",
                tags=timer_tags,
            )

            mock_stats.incr.assert_any_call(
                "kubernetes_executor.pod_patching_status",
                tags=status_tags,
            )
        finally:
            kube_executor.end()

    def test_running_pod_log_lines(self):
        # default behaviour
        kube_executor = KubernetesExecutor()
        assert kube_executor.RUNNING_POD_LOG_LINES == 100

        # monkey-patching for second executor
        kube_executor_2 = KubernetesExecutor()
        kube_executor_2.RUNNING_POD_LOG_LINES = 200

        # monkey-patching should not affect the class constant
        assert kube_executor.RUNNING_POD_LOG_LINES == 100
        assert kube_executor_2.RUNNING_POD_LOG_LINES == 200

    @conf_vars({("kubernetes_executor", "running_pod_log_lines"): "500"})
    def test_running_pod_log_lines_from_config(self):
        kube_executor = KubernetesExecutor()

        assert kube_executor.RUNNING_POD_LOG_LINES == 500
        assert KubernetesExecutor.RUNNING_POD_LOG_LINES == 100

    @pytest.mark.parametrize("invalid_value", ["0", "-1"])
    def test_running_pod_log_lines_invalid_config(self, invalid_value):
        with conf_vars({("kubernetes_executor", "running_pod_log_lines"): invalid_value}):
            with pytest.raises(
                ValueError, match="running_pod_log_lines configuration must be greater than 0"
            ):
                KubernetesExecutor()


@pytest.mark.usefixtures("coordinate_key_contract")
class TestKubernetesExecutor:
    """
    Tests if an ApiException from the Kube Client will cause the task to
    be rescheduled.
    """

    @pytest.fixture
    def coordinate_key_contract(self, monkeypatch):
        monkeypatch.setattr(KubernetesExecutor, "supports_task_instance_uuid", False)

    def setup_method(self) -> None:
        self.kubernetes_executor = KubernetesExecutor()
        self.kubernetes_executor.job_id = 5
        self.kubernetes_executor._last_completed_pod_adoption = time.monotonic()

    def test_resource_version_singleton(self):
        """Test that ResourceVersion returns the same instance."""
        rv1 = ResourceVersion()
        rv2 = ResourceVersion()

        assert rv1 is rv2

        rv1.resource_version["ns"] = "123"
        assert rv2.resource_version["ns"] == "123"

        rv1.resource_version.clear()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("response", "task_publish_max_retries", "should_requeue", "task_expected_state", "retry_delay"),
        [
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=400),
                0,
                False,
                State.FAILED,
                None,
                id="400 BadRequest",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=400),
                1,
                False,
                State.FAILED,
                None,
                id="400 BadRequest (task_publish_max_retries=1)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=403),
                0,
                False,
                State.FAILED,
                None,
                id="403 Forbidden (permission denied)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=403),
                1,
                False,
                State.FAILED,
                None,
                id="403 Forbidden (permission denied) (task_publish_max_retries=1)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "pods pod1 is forbidden: exceeded quota: '
                    b"resouece-quota, requested: pods=1, used: pods=10, "
                    b'limited: pods=10"}',
                    status=403,
                ),
                0,
                False,
                State.FAILED,
                None,
                id="403 Forbidden (exceeded quota)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "pods pod1 is forbidden: exceeded quota: '
                    b"resouece-quota, requested: pods=1, used: pods=10, "
                    b'limited: pods=10"}',
                    status=403,
                ),
                1,
                True,
                State.SUCCESS,
                None,
                id="403 Forbidden (exceeded quota) (task_publish_max_retries=1) (retry succeeded)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "pods pod1 is forbidden: exceeded quota: '
                    b"resouece-quota, requested: pods=1, used: pods=10, "
                    b'limited: pods=10"}',
                    status=403,
                ),
                1,
                True,
                State.FAILED,
                None,
                id="403 Forbidden (exceeded quota) (task_publish_max_retries=1)  (retry failed)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=404),
                0,
                False,
                State.FAILED,
                None,
                id="404 Not Found",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=404),
                1,
                False,
                State.FAILED,
                None,
                id="404 Not Found (task_publish_max_retries=1)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=422),
                0,
                False,
                State.FAILED,
                None,
                id="422 Unprocessable Entity",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=422),
                1,
                False,
                State.FAILED,
                None,
                id="422 Unprocessable Entity (task_publish_max_retries=1)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=12345),
                0,
                False,
                State.FAILED,
                None,
                id="12345 fake-unhandled-reason",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=12345),
                1,
                False,
                State.FAILED,
                None,
                id="12345 fake-unhandled-reason (task_publish_max_retries=1) (retry succeeded)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "any message"}', status=12345),
                1,
                False,
                State.FAILED,
                None,
                id="12345 fake-unhandled-reason (task_publish_max_retries=1) (retry failed)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "the object has been modified; please apply your changes to the latest version and try again"}',
                    status=409,
                ),
                1,
                True,
                State.SUCCESS,
                None,
                id="409 conflict",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "too old resource version: 65442975 (65489651)"}',
                    status=410,
                ),
                1,
                True,
                State.SUCCESS,
                None,
                id="410 gone",
            ),
            pytest.param(
                HTTPResponse(
                    body=b"Too many requests, please try again later.",
                    status=429,
                    headers={"Retry-After": "3"},
                ),
                1,
                True,
                State.SUCCESS,
                3,
                id="429 Too Many Requests (non-JSON body) (requeued after retry delay)",
            ),
            pytest.param(
                HTTPResponse(body=b"", status=429),
                0,
                False,
                State.FAILED,
                None,
                id="429 Too Many Requests (empty body)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "Internal error occurred: failed calling webhook \\"mutation.azure-workload-identity.io\\": failed to call webhook: Post \\"https://azure-wi-webhook-webhook-service.kube-system.svc:443/mutate-v1-pod?timeout=10s\\""}',
                    status=500,
                ),
                1,
                True,
                State.SUCCESS,
                None,
                id="500 Internal Server Error (webhook failure)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "Internal error occurred: failed calling webhook"}',
                    status=500,
                ),
                1,
                True,
                State.FAILED,
                None,
                id="500 Internal Server Error (webhook failure) (retry failed)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "Bad Gateway"}', status=502),
                1,
                True,
                State.SUCCESS,
                None,
                id="502 Bad Gateway (transient, requeued, retry next loop)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "apiserver is shutting down"}',
                    status=503,
                    headers={"Retry-After": "1"},
                ),
                1,
                True,
                State.SUCCESS,
                1,
                id="503 Service Unavailable (Retry-After honored, requeued after retry delay)",
            ),
            pytest.param(
                HTTPResponse(body=b'{"message": "Gateway Timeout"}', status=504),
                1,
                True,
                State.SUCCESS,
                None,
                id="504 Gateway Timeout (transient, requeued, retry next loop)",
            ),
            pytest.param(
                HTTPResponse(
                    body=b'{"message": "apiserver is shutting down"}',
                    status=503,
                    headers={"Retry-After": "1"},
                ),
                1,
                True,
                State.FAILED,
                1,
                id="503 Service Unavailable (retries exhausted, failed)",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_run_next_exception_requeue(
        self,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        response,
        task_publish_max_retries,
        should_requeue,
        task_expected_state,
        retry_delay: int | None,
        data_file,
    ):
        """
        When pod scheduling fails with any reason not yet
        handled in the relevant try-except block and task publish retries not exhausted, the task should stay
        in the ``task_queue`` and be attempted on a subsequent executor sync.
        When reason is 'Unprocessable Entity' or 'BadRequest' or task publish retries exhausted,
        the task should be failed without being re-queued.

        Note on error scenarios:

        - 400 BadRequest will returns in scenarios like
            - your request parameters are invalid e.g. asking for cpu=100ABC123.
        - 403 Forbidden will returns in scenarios like
            - your request exceeds the namespace quota
            - scheduler role doesn't have permission to launch the pod
        - 404 Not Found will returns in scenarios like
            - your requested namespace doesn't exists
        - 422 Unprocessable Entity will returns in scenarios like
            - your request parameters are valid but unsupported e.g. limits lower than requests.
        - 500 Internal Server Error will returns in scenarios like
            - failed calling webhook - typically transient API server or webhook service issues
            - should be retried if task_publish_max_retries > 0

        """
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        # A mock kube_client that throws errors when making a pod
        mock_kube_client = mock.create_autospec(CoreV1Api, instance=True)
        mock_kube_client.create_namespaced_pod.side_effect = ApiException(http_resp=response)
        mock_get_kube_client.return_value = mock_kube_client
        mock_api_client = mock.MagicMock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}
        mock_kube_client.api_client = mock_api_client  # type: ignore[attr-defined]
        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
        }
        with conf_vars(config):
            kubernetes_executor = self.kubernetes_executor
            kubernetes_executor.task_publish_max_retries = task_publish_max_retries
            kubernetes_executor.start()
            task_queue = kubernetes_executor.task_queue
            assert task_queue is not None
            try:
                # Execute a task while the Api Throws errors
                try_number = 1
                task_instance_key = TaskInstanceKey("dag", "task", "run_id", try_number)
                kubernetes_executor.execute_async(
                    key=task_instance_key,
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                )
                kubernetes_executor.sync()

                assert mock_kube_client.create_namespaced_pod.call_count == 1  # type: ignore[attr-defined]

                if should_requeue:
                    assert not task_queue.empty()

                    # Disable the ApiException
                    if task_expected_state == State.SUCCESS or task_expected_state == State.QUEUED:
                        mock_kube_client.create_namespaced_pod.side_effect = None  # type: ignore[attr-defined]

                    # Execute the task without errors should empty the queue
                    mock_kube_client.create_namespaced_pod.reset_mock()  # type: ignore[attr-defined]

                    if retry_delay:
                        time.sleep(retry_delay + 1)

                    kubernetes_executor.sync()
                    assert mock_kube_client.create_namespaced_pod.called  # type: ignore[attr-defined]
                    assert task_queue.empty()
                    if task_expected_state != State.SUCCESS:
                        assert kubernetes_executor.event_buffer[task_instance_key][0] == task_expected_state
                else:
                    assert task_queue.empty()
                    assert kubernetes_executor.event_buffer[task_instance_key][0] == task_expected_state
            finally:
                kubernetes_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_skip_pod_creation_on_create_pods_after(
        self,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        data_file,
    ):
        """
        Skip pod creation when create_pods_after is in the future
        """

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        # A mock kube_client that throws errors when making a pod
        mock_kube_client = mock.create_autospec(CoreV1Api, instance=True)
        mock_kube_client.create_namespaced_pod.side_effect = ApiException(
            http_resp=HTTPResponse(
                body=b"Too many requests, please try again later.",
                status=429,
                headers={"Retry-After": "999999"},
            ),
        )
        mock_get_kube_client.return_value = mock_kube_client
        mock_api_client = mock.MagicMock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}
        mock_kube_client.api_client = mock_api_client  # type: ignore[attr-defined]
        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
        }
        with conf_vars(config):
            kubernetes_executor = self.kubernetes_executor
            kubernetes_executor.task_publish_max_retries = 1
            kubernetes_executor.start()
            try:
                try_number = 1
                task_instance_key = TaskInstanceKey("dag", "task", "run_id", try_number)
                kubernetes_executor.execute_async(
                    key=task_instance_key,
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                )
                kubernetes_executor.sync()

                # There should be only one request to create pod which fails
                assert mock_kube_client.create_namespaced_pod.call_count == 1  # type: ignore[attr-defined]
                # The task is queued
                assert not kubernetes_executor.task_queue.empty()

                # sync multiple times to make sure that no other pod is trying to be created
                kubernetes_executor.sync()
                kubernetes_executor.sync()
                kubernetes_executor.sync()

                assert not kubernetes_executor.task_queue.empty()
                assert mock_kube_client.create_namespaced_pod.call_count == 1  # type: ignore[attr-defined]

                kubernetes_executor.create_pods_after = datetime.now() - timedelta(hours=1)

                mock_kube_client.create_namespaced_pod.side_effect = None
                mock_kube_client.create_namespaced_pod.reset_mock()

                kubernetes_executor.sync()

                assert mock_kube_client.create_namespaced_pod.call_count == 1

                assert kubernetes_executor.task_queue.empty()
                assert kubernetes_executor.event_buffer[task_instance_key][0] == State.QUEUED

            finally:
                kubernetes_executor.end()

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="workloads are used on Airflow 3+")
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_sync_drops_stale_execute_task_workload_before_pod_creation(
        self,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        create_task_instance,
        session,
    ):
        """A delayed Kubernetes workload should not create a pod after the DB task moved on."""
        from airflow.executors.workloads import ExecuteTask

        executor = self.kubernetes_executor
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            ti.queued_by_job_id = executor.job_id
            session.merge(ti)
            session.commit()

            workload = ExecuteTask.make(ti)
            # Enqueue the pod-creation job directly: `BaseExecutor.queue_workload` only accepts
            # `ExecuteTask` from Airflow 3.1, and the provider compat jobs also run this on 3.0.
            executor.execute_async(key=ti.key, command=[workload], queue=ti.queue, executor_config={})
            executor.running.add(ti.key)

            ti.state = TaskInstanceState.SUCCESS
            session.merge(ti)
            session.commit()

            assert executor.kube_scheduler is not None
            executor.kube_scheduler.run_next = mock.create_autospec(
                AirflowKubernetesScheduler.run_next, instance=True
            )

            executor.sync()

            executor.kube_scheduler.run_next.assert_not_called()
            assert executor.task_queue is not None
            assert executor.task_queue.empty()
            assert ti.key not in executor.running
            assert ti.key not in executor.event_buffer
        finally:
            executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch("airflow.settings.pod_mutation_hook", autospec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_run_next_pmh_error(self, mock_get_kube_client, mock_pmh):
        """
        Exception during Pod Mutation Hook execution should be handled gracefully.
        """
        exception_in_pmh = Exception("Purposely generate error for test")
        mock_pmh.side_effect = exception_in_pmh

        mock_kube_client = mock.create_autospec(CoreV1Api, instance=True)
        mock_get_kube_client.return_value = mock_kube_client

        kubernetes_executor = self.kubernetes_executor
        kubernetes_executor.start()
        try:
            try_number = 1
            task_instance_key = TaskInstanceKey("dag", "task", "run_id", try_number)
            kubernetes_executor.execute_async(
                key=task_instance_key,
                queue=None,
                command=["airflow", "tasks", "run", "true", "some_parameter"],
            )
            kubernetes_executor.sync()

            # The pod_mutation_hook should have been called once.
            assert mock_pmh.call_count == 1
            # There should be no pod creation request sent
            assert mock_kube_client.create_namespaced_pod.call_count == 0
            # The task is not re-queued and there is the failed record in event_buffer
            assert kubernetes_executor.task_queue.empty()
            assert kubernetes_executor.event_buffer[task_instance_key][0] == State.FAILED
            assert kubernetes_executor.event_buffer[task_instance_key][1].__cause__ == exception_in_pmh
        finally:
            kubernetes_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_run_next_pod_reconciliation_error(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, data_file
    ):
        """
        When construct_pod raises PodReconciliationError, we should fail the task.
        """
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()

        mock_kube_client = mock.create_autospec(CoreV1Api, instance=True)
        fail_msg = "test message"
        mock_kube_client.create_namespaced_pod.side_effect = PodReconciliationError(fail_msg)
        mock_get_kube_client.return_value = mock_kube_client
        mock_api_client = mock.MagicMock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}
        mock_kube_client.api_client = mock_api_client

        config = {("kubernetes_executor", "pod_template_file"): template_file}
        with conf_vars(config):
            kubernetes_executor = self.kubernetes_executor
            kubernetes_executor.start()
            try:
                # Execute a task while the Api Throws errors
                try_number = 1
                task_instance_key = TaskInstanceKey("dag", "task", "run_id", try_number)
                kubernetes_executor.execute_async(
                    key=task_instance_key,
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                )
                kubernetes_executor.sync()

                assert kubernetes_executor.task_queue.empty()
                assert kubernetes_executor.event_buffer[task_instance_key][0] == State.FAILED
                assert kubernetes_executor.event_buffer[task_instance_key][1].args[0] == fail_msg
            finally:
                kubernetes_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("exc", "task_publish_max_retries", "should_requeue"),
        [
            pytest.param(ProtocolError("Connection aborted."), 1, True, id="connection reset (requeued)"),
            pytest.param(
                MaxRetryError(
                    HTTPConnectionPool("localhost"), "/api/v1/namespaces/default/pods", Exception("refused")
                ),
                1,
                True,
                id="client connect retries exhausted (requeued)",
            ),
            pytest.param(
                ProtocolError("Connection aborted."), 0, False, id="connection reset, retries off (failed)"
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_run_next_connection_error_requeue(
        self,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        exc,
        task_publish_max_retries,
        should_requeue,
        data_file,
    ):
        """A transient connection error on the sync client re-queues the task instead of failing it."""
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()

        mock_kube_client = mock.create_autospec(CoreV1Api, instance=True)
        mock_kube_client.create_namespaced_pod.side_effect = exc
        mock_get_kube_client.return_value = mock_kube_client
        mock_api_client = mock.MagicMock(spec=ApiClient)
        mock_api_client.sanitize_for_serialization.return_value = {}
        mock_kube_client.api_client = mock_api_client

        config = {("kubernetes_executor", "pod_template_file"): template_file}
        with conf_vars(config):
            kubernetes_executor = self.kubernetes_executor
            kubernetes_executor.task_publish_max_retries = task_publish_max_retries
            kubernetes_executor.start()
            try:
                task_instance_key = TaskInstanceKey("dag", "task", "run_id", 1)
                kubernetes_executor.execute_async(
                    key=task_instance_key,
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                )
                kubernetes_executor.sync()

                assert mock_kube_client.create_namespaced_pod.call_count == 1
                if should_requeue:
                    assert not kubernetes_executor.task_queue.empty()
                else:
                    assert kubernetes_executor.task_queue.empty()
                    assert kubernetes_executor.event_buffer[task_instance_key][0] == State.FAILED
            finally:
                kubernetes_executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_creates_all_pods(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """With async_pod_creation enabled, every dequeued pod is created via the async client."""
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
            ("kubernetes_executor", "pod_creation_max_concurrency"): "0",
            ("kubernetes_executor", "worker_pods_creation_batch_size"): "16",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.start()
            try:
                for i in range(5):
                    executor.execute_async(
                        key=TaskInstanceKey("dag", f"task{i}", "run_id", 1),
                        queue=None,
                        command=["airflow", "tasks", "run", "true", "x"],
                    )
                executor.sync()
                assert mock_async_api.create_namespaced_pod.await_count == 5
                assert executor.task_queue.empty()
                # max_concurrency=0 falls back to worker_pods_creation_batch_size
                assert executor.kube_scheduler.pod_creation_max_concurrency == 16
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_respects_concurrency_limit(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """The number of in-flight create calls never exceeds pod_creation_max_concurrency."""
        import asyncio as _asyncio

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        inflight = {"current": 0, "peak": 0}

        async def _tracked_create(*args, **kwargs):
            inflight["current"] += 1
            inflight["peak"] = max(inflight["peak"], inflight["current"])
            await _asyncio.sleep(0.02)
            inflight["current"] -= 1

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_async_api.create_namespaced_pod.side_effect = _tracked_create
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
            ("kubernetes_executor", "pod_creation_max_concurrency"): "3",
            ("kubernetes_executor", "worker_pods_creation_batch_size"): "16",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.start()
            try:
                for i in range(9):
                    executor.execute_async(
                        key=TaskInstanceKey("dag", f"task{i}", "run_id", 1),
                        queue=None,
                        command=["airflow", "tasks", "run", "true", "x"],
                    )
                executor.sync()
                assert mock_async_api.create_namespaced_pod.await_count == 9
                assert inflight["peak"] <= 3
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_requeues_on_exceeded_quota(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """An async-client quota error requeues the task via the shared pod-publish error handler."""
        from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        quota_exc = AsyncApiException(status=403, reason="Forbidden")
        quota_exc.body = '{"message": "pods \\"x\\" is forbidden: exceeded quota: my-quota"}'
        quota_exc.headers = {}

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_async_api.create_namespaced_pod.side_effect = quota_exc
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.task_publish_max_retries = 1
            executor.start()
            try:
                executor.execute_async(
                    key=TaskInstanceKey("dag", "task", "run_id", 1),
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "x"],
                )
                executor.sync()
                assert mock_async_api.create_namespaced_pod.await_count == 1
                # Quota error is retryable -> task is requeued rather than failed.
                assert not executor.task_queue.empty()
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_rate_limit_sets_create_pods_after(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """A 429 from the async client sets create_pods_after so the next loop backs off."""
        from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        rate_exc = AsyncApiException(status=429, reason="Too Many Requests")
        rate_exc.body = '{"message": "slow down"}'
        rate_exc.headers = {"Retry-After": "1"}

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_async_api.create_namespaced_pod.side_effect = rate_exc
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.task_publish_max_retries = 1
            executor.start()
            try:
                executor.execute_async(
                    key=TaskInstanceKey("dag", "task", "run_id", 1),
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "x"],
                )
                executor.sync()
                assert executor.create_pods_after is not None
                assert not executor.task_queue.empty()
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_requeues_and_backs_off_on_503(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """A 503 + Retry-After from the async client (apiserver shutting down) requeues and backs off."""
        from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        unavailable_exc = AsyncApiException(status=503, reason="Service Unavailable")
        unavailable_exc.body = '{"message": "apiserver is shutting down"}'
        unavailable_exc.headers = {"Retry-After": "1"}

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_async_api.create_namespaced_pod.side_effect = unavailable_exc
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.task_publish_max_retries = 1
            executor.start()
            try:
                executor.execute_async(
                    key=TaskInstanceKey("dag", "task", "run_id", 1),
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "x"],
                )
                executor.sync()
                assert mock_async_api.create_namespaced_pod.await_count == 1
                assert executor.create_pods_after is not None
                assert not executor.task_queue.empty()
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_requeues_on_connection_error(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, mock_get_async_client, data_file
    ):
        """A connection error from the async (aiohttp) client requeues the task via the shared handler."""
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_async_api.create_namespaced_pod.side_effect = ClientConnectionError("Cannot connect to host")
        mock_get_async_client.return_value = mock_async_api

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.task_publish_max_retries = 1
            executor.start()
            try:
                executor.execute_async(
                    key=TaskInstanceKey("dag", "task", "run_id", 1),
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "x"],
                )
                executor.sync()
                assert mock_async_api.create_namespaced_pod.await_count == 1
                # Connection error is transient -> requeued (not failed).
                assert not executor.task_queue.empty()
            finally:
                executor.end()

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_concurrent_path_fails_errored_and_completes_successful(
        self, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        """A build/create failure for one job in a batch must not affect the others (isolation)."""
        from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import KubernetesJob

        executor = self.kubernetes_executor
        executor.kube_config.worker_pods_creation_batch_size = 16
        executor.kube_scheduler = mock.MagicMock(spec=AirflowKubernetesScheduler)
        # start() is not called here, so the lazily-created task_queue (None until start) is
        # supplied directly — this unit-tests _create_pods_concurrently's error isolation without
        # spinning up the executor's Manager process.
        executor.task_queue = Queue()
        ok_key = TaskInstanceKey("dag", "ok", "run_id", 1)
        bad_key = TaskInstanceKey("dag", "bad", "run_id", 1)
        ok_job = KubernetesJob(ok_key, ["airflow", "tasks", "run"], {}, None)
        bad_job = KubernetesJob(bad_key, ["airflow", "tasks", "run"], {}, None)
        executor.task_queue.put(ok_job)
        executor.task_queue.put(bad_job)
        executor.kube_scheduler.run_next_batch.return_value = [
            (ok_job, None),
            (bad_job, PodReconciliationError("boom")),
        ]

        executor._create_pods_concurrently()

        executor.kube_scheduler.run_next_batch.assert_called_once()
        assert executor.task_queue.empty()
        assert executor.event_buffer[bad_key][0] == State.FAILED
        assert ok_key not in executor.event_buffer

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="ExecuteTask workloads require Airflow 3.0+")
    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        new_callable=lambda: mock.AsyncMock(spec=_get_executor_async_kube_client),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_async_pod_creation_with_executetask_workload(
        self,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        mock_get_async_client,
        create_task_instance,
        data_file,
    ):
        """The concurrent path builds and creates a pod from an AF3 ExecuteTask workload.

        Real AF3 schedulers feed the executor ExecuteTask workloads (command == [workload]),
        not the legacy ["airflow", "tasks", "run", ...] list. This exercises that branch of
        the pod build through the concurrent creation path.
        """
        from airflow.executors import workloads
        from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import KubernetesJob

        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_client.api_client.sanitize_for_serialization.return_value = {}
        mock_get_kube_client.return_value = mock_kube_client

        mock_async_api = mock.create_autospec(async_client.CoreV1Api, instance=True)
        mock_async_api.create_namespaced_pod = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.create_namespaced_pod, mock.sentinel.spec_instance)
        )
        mock_async_api.api_client = mock.create_autospec(async_client.ApiClient, instance=True)
        mock_get_async_client.return_value = mock_async_api

        ti = create_task_instance(dag_id="wl_dag", task_id="wl_task", run_id="wl_run")
        workload = workloads.ExecuteTask.make(ti)

        config = {
            ("kubernetes_executor", "pod_template_file"): template_file,
            ("kubernetes_executor", "async_pod_creation"): "True",
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 5
            executor._last_completed_pod_adoption = time.monotonic()
            executor.start()
            try:
                job = KubernetesJob(ti.key, [workload], None, template_file)
                results = executor.kube_scheduler.run_next_batch([job])
                assert len(results) == 1
                assert results[0][1] is None  # workload built + pod created, no error
                mock_async_api.create_namespaced_pod.assert_awaited_once()
            finally:
                executor.end()

    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubeConfig", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor.sync",
        autospec=True,
    )
    @mock.patch(
        "airflow.executors.base_executor.BaseExecutor."
        + ("trigger_workloads" if AIRFLOW_V_3_4_PLUS else "trigger_tasks"),
        autospec=True,
    )
    @mock.patch(f"{stats_reference}.gauge", autospec=True)
    def test_gauge_executor_metrics(self, mock_stats_gauge, mock_trigger, mock_sync, mock_kube_config):
        executor = self.kubernetes_executor
        executor.heartbeat()
        calls = [
            mock.call(
                "executor.open_slots",
                value=mock.ANY,
                tags={"status": "open", _executor_name_tag_key: "KubernetesExecutor"},
            ),
            mock.call(
                "executor.queued_tasks",
                value=mock.ANY,
                tags={"status": "queued", _executor_name_tag_key: "KubernetesExecutor"},
            ),
            mock.call(
                "executor.running_tasks",
                value=mock.ANY,
                tags={"status": "running", _executor_name_tag_key: "KubernetesExecutor"},
            ),
        ]
        mock_stats_gauge.assert_has_calls(calls)

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor.execute_async",
        autospec=True,
    )
    @pytest.mark.parametrize("native_uuid", [False, True])
    def test_process_workloads(self, mock_execute_async, monkeypatch, native_uuid):
        """Test that _process_workloads dequeues an ExecuteTask and hands it to execute_async."""
        executor = self.kubernetes_executor
        native_uuid = native_uuid and hasattr(executor, "get_task_key")
        monkeypatch.setattr(KubernetesExecutor, "supports_task_instance_uuid", native_uuid)
        workload = ExecuteTask(
            ti=WorkloadTaskInstance(
                id=uuid4(),
                dag_version_id=uuid4(),
                dag_id="dag",
                task_id="task",
                run_id="run_id",
                try_number=1,
                map_index=-1,
                pool_slots=1,
                priority_weight=1,
                queue="default",
            ),
            dag_rel_path="dag.py",
            bundle_info=BundleInfo(name="bundle"),
            token="",
            log_path=None,
        )
        key = executor.get_task_key(workload.ti) if native_uuid else workload.ti.key

        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            task_queue = executor.executor_queues[WorkloadType.EXECUTE_TASK]
        else:
            task_queue = executor.queued_tasks
        if AIRFLOW_V_3_1_PLUS:
            executor.queue_workload(workload, session=None)
        else:
            executor.queue_command(workload.ti, [workload], workload.ti.priority_weight, workload.ti.queue)

        executor._process_workloads([workload])

        assert len(task_queue) == 0
        assert key in executor.running
        mock_execute_async.assert_called_once_with(
            executor, key=key, command=[workload], queue="default", executor_config={}
        )
        executor.success(key)
        assert key not in executor.running
        assert executor.get_event_buffer() == {key: (TaskInstanceState.SUCCESS, None)}

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    def test_process_workloads_invalid_executor_config_is_not_tracked_as_running(self):
        """A task failed by execute_async must not stay in ``running``.

        Otherwise ``has_task`` keeps returning True and the scheduler ignores the FAILED event,
        leaving the task instance stuck in queued until ``task_queued_timeout``.
        """
        executor = self.kubernetes_executor
        workload = ExecuteTask(
            ti=WorkloadTaskInstance(
                id=uuid4(),
                dag_version_id=uuid4(),
                dag_id="dag",
                task_id="task",
                run_id="run_id",
                try_number=1,
                map_index=-1,
                pool_slots=1,
                priority_weight=1,
                queue="default",
                executor_config={"KubernetesExecutor": {"config_file": "/some/path/kubeconfig.yaml"}},
            ),
            dag_rel_path="dag.py",
            bundle_info=BundleInfo(name="bundle"),
            token="",
            log_path=None,
        )
        key = executor.get_task_key(workload.ti) if executor.supports_task_instance_uuid else workload.ti.key
        if AIRFLOW_V_3_1_PLUS:
            executor.queue_workload(workload, session=None)
        else:
            executor.queue_command(workload.ti, [workload], workload.ti.priority_weight, workload.ti.queue)

        executor._process_workloads([workload])

        assert key not in executor.running
        assert executor.get_event_buffer() == {
            key: (TaskInstanceState.FAILED, "Invalid executor_config passed")
        }

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    def test_queue_workload_queues_execute_task(self):
        """queue_workload must queue an ExecuteTask on every supported Airflow 3 version.

        On Airflow 3.0.x ``BaseExecutor.queue_workload`` raises unconditionally and the scheduler falls back
        to ``queue_command`` for executors without their own override, which this executor cannot process.
        """
        from airflow.executors.workloads import ExecuteTask

        executor = self.kubernetes_executor
        key = TaskInstanceKey("dag", "task", "run_id", 1, -1)
        workload = mock.Mock(spec=ExecuteTask)
        workload.ti = mock.Mock(spec=["id", "task_id", "dag_id", "run_id"])
        workload.ti.key = key

        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_TASK
            workload.key = key
            task_queue = executor.executor_queues[WorkloadType.EXECUTE_TASK]
        else:
            task_queue = executor.queued_tasks

        executor.queue_workload(workload, session=mock.MagicMock(spec=Session))

        assert task_queue[key] is workload
        if not AIRFLOW_V_3_1_PLUS:
            from airflow.executors.base_executor import BaseExecutor

            assert KubernetesExecutor.queue_workload is not BaseExecutor.queue_workload

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_invalid_executor_config(self, mock_get_kube_client, mock_kubernetes_job_watcher):
        executor = self.kubernetes_executor
        executor.start()
        try:
            assert executor.event_buffer == {}
            executor.execute_async(
                key=TaskInstanceKey("dag", "task", "run_id", 1, -1),
                queue=None,
                command=["airflow", "tasks", "run", "true", "some_parameter"],
                executor_config=k8s.V1Pod(
                    spec=k8s.V1PodSpec(
                        containers=[k8s.V1Container(name="base", image="myimage", image_pull_policy="Always")]
                    )
                ),
            )

            assert next(iter(executor.event_buffer.values()))[1] == "Invalid executor_config passed"
        finally:
            executor.end()

    @pytest.mark.execution_timeout(30)
    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.run_pod_async",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).run_pod_async),
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_pod_template_file_override_in_executor_config(
        self, mock_get_kube_client, mock_run_pod_async, data_file
    ):
        executor_template_file = data_file("executor/basic_template.yaml")
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_get_kube_client.return_value = mock_kube_client

        with conf_vars({("kubernetes_executor", "pod_template_file"): None}):
            executor = self.kubernetes_executor
            executor.start()
            try:
                assert executor.event_buffer == {}
                assert executor.task_queue.empty()

                executor.execute_async(
                    key=TaskInstanceKey("dag", "task", "run_id", 1),
                    queue=None,
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                    executor_config={
                        "pod_template_file": executor_template_file,
                        "pod_override": k8s.V1Pod(
                            metadata=k8s.V1ObjectMeta(labels={"release": "stable"}),
                            spec=k8s.V1PodSpec(
                                containers=[k8s.V1Container(name="base", image="airflow:3.6")],
                            ),
                        ),
                    },
                )

                assert not executor.task_queue.empty()
                task = executor.task_queue.get_nowait()
                executor.task_queue.task_done()
                # Test that the correct values have been put to queue
                assert task.kube_executor_config.metadata.labels == {"release": "stable"}
                assert task.pod_template_file == executor_template_file

                self.kubernetes_executor.kube_scheduler.run_next(task)
                expected_pod = k8s.V1Pod(
                    api_version="v1",
                    kind="Pod",
                    metadata=k8s.V1ObjectMeta(
                        name=mock_run_pod_async.call_args.args[0].metadata.name,
                        namespace="default",
                        annotations={
                            "dag_id": "dag",
                            "run_id": "run_id",
                            "task_id": "task",
                            "try_number": "1",
                        },
                        labels={
                            "airflow-worker": "5",
                            "airflow_version": airflow_version.replace("+", "-"),
                            "dag_id": "dag",
                            "run_id": "run_id",
                            "kubernetes_executor": "True",
                            "mylabel": "foo",
                            "release": "stable",
                            "task_id": "task",
                            "try_number": "1",
                        },
                    ),
                    spec=k8s.V1PodSpec(
                        containers=[
                            k8s.V1Container(
                                name="base",
                                image="airflow:3.6",
                                args=["airflow", "tasks", "run", "true", "some_parameter"],
                                env=[k8s.V1EnvVar(name="AIRFLOW_IS_K8S_EXECUTOR_POD", value="True")],
                            )
                        ],
                        image_pull_secrets=[
                            k8s.V1LocalObjectReference(name="all-right-then-keep-your-secrets")
                        ],
                        scheduler_name="default-scheduler",
                        security_context=k8s.V1PodSecurityContext(fs_group=50000, run_as_user=50001),
                    ),
                )
                assert mock_run_pod_async.call_count == 1
                assert mock_run_pod_async.call_args.args[0].to_dict() == expected_pod.to_dict()
            finally:
                executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    @pytest.mark.parametrize(
        ("coordinator_extra", "executor_config", "expected_template"),
        [
            pytest.param(
                {"pod_template_file": "/coord/java.yaml"},
                None,
                "/coord/java.yaml",
                id="coordinator-template-used",
            ),
            pytest.param(
                {"pod_template_file": "/coord/java.yaml"},
                {"pod_template_file": "/from/executor_config.yaml"},
                "/coord/java.yaml",
                id="coordinator-template-wins",
            ),
            pytest.param(
                None,
                {"pod_template_file": "/from/executor_config.yaml"},
                "/from/executor_config.yaml",
                id="executor-config-used-without-coordinator",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch.object(KubernetesExecutor, "_coordinator_extra", autospec=True)
    def test_coordinator_pod_template_file_used_for_queue(
        self,
        mock_coordinator_extra,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        coordinator_extra,
        executor_config,
        expected_template,
    ):
        """A queue coordinator's template overrides executor_config; without a coordinator, executor_config is used."""
        mock_coordinator_extra.return_value = coordinator_extra
        executor = self.kubernetes_executor
        executor.start()
        try:
            executor.execute_async(
                key=TaskInstanceKey("dag", "task", "run_id", 1, -1),
                queue="java",
                command=["airflow", "tasks", "run", "true", "some_parameter"],
                executor_config=executor_config,
            )
            assert not executor.task_queue.empty()
            queued_job = executor.task_queue.get_nowait()
            executor.task_queue.task_done()
            assert queued_job.pod_template_file == expected_template
        finally:
            executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param({"pod_template_file": "/coord/go.yaml"}, "/coord/go.yaml", id="template-in-extra"),
            pytest.param({"other": "value"}, None, id="extra-without-template"),
        ],
    )
    def test_coordinator_pod_template_file_reads_extra(self, extra, expected):
        """The template is read straight from the coordinator ``extra`` mapping passed in."""
        assert self.kubernetes_executor._coordinator_pod_template_file(extra) == expected

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch.object(
        KubernetesExecutor,
        "_coordinator_extra",
        return_value={"worker_container_repository": "repo/java", "worker_container_tag": "1"},
        autospec=True,
    )
    def test_coordinator_kube_image_carried_on_job(
        self,
        mock_coordinator_extra,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
    ):
        """A coordinator base image resolved by queue rides on the queued job."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            executor.execute_async(
                key=TaskInstanceKey("dag", "task", "run_id", 1, -1),
                queue="java",
                command=["airflow", "tasks", "run", "true", "some_parameter"],
            )
            queued_job = executor.task_queue.get_nowait()
            executor.task_queue.task_done()
            assert queued_job.kube_image == "repo/java:1"
        finally:
            executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param(
                {"worker_container_repository": "repo/java", "worker_container_tag": "17"},
                "repo/java:17",
                id="repository-and-tag",
            ),
            pytest.param({"worker_container_repository": "repo/java"}, None, id="repository-only"),
            pytest.param({"worker_container_tag": "17"}, None, id="tag-only"),
            pytest.param({"other": "value"}, None, id="extra-without-image"),
        ],
    )
    def test_coordinator_kube_image_reads_extra(self, extra, expected):
        """The base image is composed straight from the coordinator ``extra`` mapping passed in."""
        assert self.kubernetes_executor._coordinator_kube_image(extra) == expected

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    def test_coordinator_extra_skips_lookup_without_queue(self):
        """No queue means no coordinator lookup (and no Task SDK import)."""
        with mock.patch(
            "airflow.sdk.execution_time.coordinator.get_coordinator_manager", autospec=True
        ) as mock_get_manager:
            assert self.kubernetes_executor._coordinator_extra(None) is None
            mock_get_manager.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    def test_coordinator_extra_returns_none_on_old_task_sdk(self):
        """Pre-3.3 Task SDKs lack get_coordinator_manager; the import error falls back to None."""
        with mock.patch.dict("sys.modules", {"airflow.sdk.execution_time.coordinator": None}):
            assert self.kubernetes_executor._coordinator_extra("java") is None

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="The coordinator interface only support since 3.3+")
    @pytest.mark.parametrize("exc_type", ["airflow_config_exception", "value_error"])
    def test_coordinator_extra_falls_back_on_invalid_config(self, exc_type):
        """A malformed ``[sdk]`` coordinator config must degrade gracefully, not crash the scheduler."""
        if exc_type == "airflow_config_exception":
            from airflow.sdk.exceptions import AirflowConfigException

            exc = AirflowConfigException("invalid json")
        else:
            exc = ValueError("invalid coordinator key")
        with mock.patch(
            "airflow.sdk.execution_time.coordinator.get_coordinator_manager", autospec=True
        ) as mock_get_manager:
            mock_get_manager.return_value.extra_for_queue.side_effect = exc
            assert self.kubernetes_executor._coordinator_extra("java") is None

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.parametrize(
        ("job_image", "use_default"),
        [
            pytest.param("repo/java:17", False, id="job-image-wins"),
            pytest.param(None, True, id="falls-back-to-kube_config"),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.run_pod_async",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).run_pod_async),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.PodGenerator", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.get_base_pod_from_template",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_run_next_applies_job_kube_image(
        self,
        mock_get_kube_client,
        mock_get_base_pod,
        mock_pod_generator,
        mock_run_pod_async,
        job_image,
        use_default,
    ):
        """``run_next`` uses the job's coordinator image, falling back to the kube_config default."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            scheduler = executor.kube_scheduler
            scheduler.run_next(
                KubernetesJob(
                    key=TaskInstanceKey("dag", "task", "run_id", 1, -1),
                    command=["airflow", "tasks", "run", "true", "some_parameter"],
                    kube_executor_config=None,
                    pod_template_file=None,
                    kube_image=job_image,
                )
            )
            expected = scheduler.kube_config.kube_image if use_default else job_image
            assert mock_pod_generator.construct_pod.call_args.kwargs["kube_image"] == expected
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_running(self, mock_get_kube_client, mock_kubernetes_job_watcher):
        executor = self.kubernetes_executor
        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=1)
            executor.running = {key}
            results = KubernetesResults(key, State.RUNNING, "pod_name", "default", "resource_version", None)
            executor._change_state(results)
            assert executor.event_buffer[key][0] == State.RUNNING
            assert executor.running == {key}
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_change_state_success(self, mock_delete_pod, mock_get_kube_client, mock_kubernetes_job_watcher):
        executor = self.kubernetes_executor
        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=2)
            executor.running = {key}
            results = KubernetesResults(key, State.SUCCESS, "pod_name", "default", "resource_version", None)
            executor._change_state(results)
            assert executor.event_buffer[key][0] == State.SUCCESS
            assert executor.running == set()
            assert mock_delete_pod.call_count == 1
            assert mock_delete_pod.call_args.kwargs == {"pod_name": "pod_name", "namespace": "default"}
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    def test_change_state_failed_no_deletion(
        self, mock_kubescheduler, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        mock_delete_pod = mock_kubescheduler.return_value.delete_pod
        mock_patch_pod = mock_kubescheduler.return_value.patch_pod_executor_done
        executor = self.kubernetes_executor
        executor.kube_config.delete_worker_pods = False
        executor.kube_config.delete_worker_pods_on_failure = False
        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=3)
            executor.running = {key}
            results = KubernetesResults(
                key, State.FAILED, "pod_id", "test-namespace", "resource_version", None
            )
            executor._change_state(results)
            assert executor.event_buffer[key][0] == State.FAILED
            assert executor.running == set()
            mock_delete_pod.assert_not_called()
            mock_patch_pod.assert_called_once_with(pod_name="pod_id", namespace="test-namespace")
        finally:
            executor.end()

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "ti_state", [TaskInstanceState.SUCCESS, TaskInstanceState.FAILED, TaskInstanceState.DEFERRED]
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_change_state_none(
        self,
        mock_delete_pod,
        mock_get_kube_client,
        mock_kubernetes_job_watcher,
        ti_state,
        create_task_instance,
    ):
        """Ensure that when change_state gets state=None, it looks up the TI state from the db"""
        executor = self.kubernetes_executor
        executor.start()
        try:
            ti = create_task_instance(state=ti_state)
            key = ti.key
            executor.running = {key}
            results = KubernetesResults(key, None, "pod_name", "default", "resource_version", None)
            executor._change_state(results)
            assert executor.event_buffer[key][0] == ti_state
            assert executor.running == set()
            assert mock_delete_pod.call_count == 1
            assert mock_delete_pod.call_args.kwargs == {"pod_name": "pod_name", "namespace": "default"}
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_change_state_adopted(self, mock_delete_pod, mock_get_kube_client, mock_kubernetes_job_watcher):
        executor = self.kubernetes_executor
        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=2)
            executor.running = {key}
            results = KubernetesResults(key, ADOPTED, "pod_name", "default", "resource_version", None)
            executor._change_state(results)
            assert len(executor.event_buffer) == 0
            assert len(executor.running) == 0
            mock_delete_pod.assert_not_called()
        finally:
            executor.end()

    @pytest.mark.parametrize(
        ("state", "ti_state", "failure_details", "expected"),
        [
            pytest.param(
                TaskInstanceState.FAILED,
                TaskInstanceState.QUEUED,
                None,
                True,
                id="failed-queued-no-details",
            ),
            pytest.param(
                TaskInstanceState.FAILED,
                TaskInstanceState.QUEUED,
                {"container_reason": "ContainerStatusUnknown"},
                True,
                id="failed-queued-node-killed",
            ),
            pytest.param(
                TaskInstanceState.FAILED,
                TaskInstanceState.QUEUED,
                {"container_reason": "ImagePullBackOff"},
                True,
                id="failed-queued-transient-image-pull",
            ),
            pytest.param(
                TaskInstanceState.FAILED,
                TaskInstanceState.QUEUED,
                {"container_reason": "Error"},
                False,
                id="failed-queued-excluded-error-reason",
            ),
            pytest.param(
                TaskInstanceState.FAILED,
                TaskInstanceState.RUNNING,
                {"container_reason": "ContainerStatusUnknown"},
                False,
                id="failed-but-task-was-running",
            ),
            pytest.param(
                TaskInstanceState.SUCCESS,
                TaskInstanceState.QUEUED,
                None,
                False,
                id="not-a-failed-pod",
            ),
            pytest.param(
                TaskInstanceState.FAILED,
                None,
                None,
                False,
                id="ti-state-missing",
            ),
        ],
    )
    def test_is_pre_execution_failure(self, state, ti_state, failure_details, expected):
        assert (
            KubernetesExecutor._is_pre_execution_failure(
                state, ti_state, failure_details, frozenset({"Error"})
            )
            is expected
        )

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_requeues(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """A pod that fails while the TI is still queued is requeued without reporting a failure."""
        executor = self.kubernetes_executor
        executor.pod_launch_failure_max_retries = 1
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            job = KubernetesJob(key, ["airflow", "tasks", "run"], None, None)
            executor.running = {key}
            executor.pod_launch_attempts = {key: _PodLaunchAttempt(job=job)}
            results = KubernetesResults(
                key,
                State.FAILED,
                "pod_name",
                "default",
                "resource_version",
                {"container_reason": "ContainerStatusUnknown", "exit_code": 137},
            )
            executor._change_state(results)

            # Requeued (job re-put on the queue): the key stays in running, no
            # failure is reported, and the attempt is recorded. These together
            # are reached only via the requeue branch.
            assert executor.pod_launch_attempts[key].attempts == 1
            assert executor.pod_launch_attempts[key].requeued_for_pod == "pod_name"
            assert key in executor.running
            assert key not in executor.event_buffer
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_exhausts_retries(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """Once the requeue budget is spent, the task is failed normally."""
        executor = self.kubernetes_executor
        executor.pod_launch_failure_max_retries = 1
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            job = KubernetesJob(key, ["airflow", "tasks", "run"], None, None)
            executor.running = {key}
            # Already requeued once (for a different pod); budget is now spent.
            executor.pod_launch_attempts = {
                key: _PodLaunchAttempt(job=job, attempts=1, requeued_for_pod="earlier_pod")
            }
            results = KubernetesResults(
                key,
                State.FAILED,
                "pod_name",
                "default",
                "resource_version",
                {"container_reason": "ContainerStatusUnknown"},
            )
            executor._change_state(results)

            assert executor.event_buffer[key][0] == State.FAILED
            assert key not in executor.running
            assert key not in executor.pod_launch_attempts
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_excluded_reason(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """An excluded container reason consumes a normal task retry instead of requeuing."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            executor.running = {key}
            executor.pod_launch_attempts = {
                key: _PodLaunchAttempt(job=KubernetesJob(key, ["airflow"], None, None))
            }
            results = KubernetesResults(
                key,
                State.FAILED,
                "pod_name",
                "default",
                "resource_version",
                {"container_reason": "Error", "exit_code": 1},
            )
            executor._change_state(results)

            assert executor.event_buffer[key][0] == State.FAILED
            assert key not in executor.running
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_without_job_spec(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """Without a retained job spec the task cannot be requeued and is failed normally."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            executor.running = {key}
            executor.pod_launch_attempts = {}
            results = KubernetesResults(
                key,
                State.FAILED,
                "pod_name",
                "default",
                "resource_version",
                {"container_reason": "ContainerStatusUnknown"},
            )
            executor._change_state(results)

            assert executor.event_buffer[key][0] == State.FAILED
            assert key not in executor.running
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_disabled_skips_lookup(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """With pod_launch_failure_retries=0 the task fails immediately and the TI-state lookup is skipped."""
        executor = self.kubernetes_executor
        executor.pod_launch_failure_max_retries = 0
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            executor.running = {key}
            executor.pod_launch_attempts = {
                key: _PodLaunchAttempt(job=KubernetesJob(key, ["airflow"], None, None))
            }
            results = KubernetesResults(
                key,
                State.FAILED,
                "pod_name",
                "default",
                "resource_version",
                {"container_reason": "ContainerStatusUnknown"},
            )
            with mock.patch.object(executor, "_get_task_instance_state", autospec=True) as mock_lookup:
                executor._change_state(results)

            mock_lookup.assert_not_called()
            assert executor.event_buffer[key][0] == State.FAILED
            assert key not in executor.running
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_pre_execution_failure_dedupes_repeated_events(
        self, mock_get_kube_client, mock_kubernetes_job_watcher, create_task_instance
    ):
        """Repeated Failed events for one pod requeue once; a new pod requeues again."""
        executor = self.kubernetes_executor
        executor.pod_launch_failure_max_retries = 5
        executor.start()
        try:
            ti = create_task_instance(state=TaskInstanceState.QUEUED)
            key = ti.key
            job = KubernetesJob(key, ["airflow", "tasks", "run"], None, None)
            executor.running = {key}
            executor.pod_launch_attempts = {key: _PodLaunchAttempt(job=job)}

            def _failed(pod_name):
                return KubernetesResults(
                    key,
                    State.FAILED,
                    pod_name,
                    "default",
                    "rv",
                    {"container_reason": "ContainerStatusUnknown"},
                )

            # Three Failed events for the same pod -> a single requeue.
            executor._change_state(_failed("pod_a"))
            executor._change_state(_failed("pod_a"))
            executor._change_state(_failed("pod_a"))
            assert executor.pod_launch_attempts[key].attempts == 1
            assert executor.pod_launch_attempts[key].requeued_for_pod == "pod_a"

            # A failure of the requeued (distinct) pod requeues again.
            executor._change_state(_failed("pod_b"))
            assert executor.pod_launch_attempts[key].attempts == 2
            assert executor.pod_launch_attempts[key].requeued_for_pod == "pod_b"
            assert key in executor.running
            assert key not in executor.event_buffer
        finally:
            executor.end()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_execute_async_retains_job_spec(self, mock_get_kube_client, mock_kubernetes_job_watcher):
        """execute_async stashes the job spec so a pre-execution failure can be requeued."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            key = TaskInstanceKey("dag", "task", "run_id", 1, -1)
            executor.execute_async(
                key=key,
                queue=None,
                command=["airflow", "tasks", "run", "true", "some_parameter"],
                executor_config=None,
            )
            assert key in executor.pod_launch_attempts
            assert executor.pod_launch_attempts[key].job.key == key
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_change_state_key_not_in_running(self, mock_get_kube_client, mock_kubernetes_job_watcher):
        executor = self.kubernetes_executor
        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=1)
            executor.running = set()
            results = KubernetesResults(key, State.SUCCESS, "pod_name", "default", "resource_version", None)
            executor._change_state(results)
            assert executor.event_buffer.get(key) is None
            assert executor.running == set()
        finally:
            executor.end()

    @pytest.mark.parametrize(
        ("multi_namespace_mode_namespace_list", "watchers_keys"),
        [
            pytest.param(["A", "B", "C"], ["A", "B", "C"]),
            pytest.param(None, ["ALL_NAMESPACES"]),
        ],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_watchers_under_multi_namespace_mode(
        self, mock_get_kube_client, multi_namespace_mode_namespace_list, watchers_keys
    ):
        executor = self.kubernetes_executor
        executor.kube_config.multi_namespace_mode = True
        executor.kube_config.multi_namespace_mode_namespace_list = multi_namespace_mode_namespace_list
        executor.start()
        try:
            assert list(executor.kube_scheduler.kube_watchers.keys()) == watchers_keys
            assert all(
                isinstance(v, KubernetesJobWatcher) for v in executor.kube_scheduler.kube_watchers.values()
            )
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    def test_change_state_skip_pod_deletion(
        self, mock_kubescheduler, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        mock_delete_pod = mock_kubescheduler.return_value.delete_pod
        mock_patch_pod = mock_kubescheduler.return_value.patch_pod_executor_done
        executor = self.kubernetes_executor
        executor.kube_config.delete_worker_pods = False
        executor.kube_config.delete_worker_pods_on_failure = False

        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=2)
            executor.running = {key}
            results = KubernetesResults(
                key, State.SUCCESS, "pod_name", "test-namespace", "resource_version", None
            )
            executor._change_state(results)
            assert executor.event_buffer[key][0] == State.SUCCESS
            assert executor.running == set()
            mock_delete_pod.assert_not_called()
            mock_patch_pod.assert_called_once_with(pod_name="pod_name", namespace="test-namespace")
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    def test_change_state_failed_pod_deletion(
        self, mock_kubescheduler, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        mock_delete_pod = mock_kubescheduler.return_value.delete_pod
        mock_patch_pod = mock_kubescheduler.return_value.patch_pod_executor_done
        executor = self.kubernetes_executor
        executor.kube_config.delete_worker_pods_on_failure = True

        executor.start()
        try:
            key = TaskInstanceKey(dag_id="dag_id", task_id="task_id", run_id="run_id", try_number=2)
            executor.running = {key}
            results = KubernetesResults(
                key, State.FAILED, "pod_name", "test-namespace", "resource_version", None
            )
            executor._change_state(results)
            assert executor.event_buffer[key][0] == State.FAILED
            assert executor.running == set()
            mock_delete_pod.assert_called_once_with(pod_name="pod_name", namespace="test-namespace")
            mock_patch_pod.assert_not_called()
        finally:
            executor.end()

    @pytest.mark.parametrize(
        ("team_name", "timer_tags"),
        [
            pytest.param(None, {}, id="without_team"),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS,
                    reason="team_name metrics require Airflow 3.1+",
                ),
            ),
        ],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.Stats.timer", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor.adopt_launched_task",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor).adopt_launched_task),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor._adopt_completed_pods",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor)._adopt_completed_pods),
    )
    def test_try_adopt_task_instances(
        self,
        mock_adopt_completed_pods,
        mock_adopt_launched_task,
        mock_kube_dynamic_client,
        mock_stats_timer,
        team_name,
        timer_tags,
    ):
        executor = self.kubernetes_executor
        executor.team_name = team_name
        executor.scheduler_job_id = "10"
        ti_key = annotations_to_key(
            {
                "dag_id": "dag",
                "run_id": "run_id",
                "task_id": "task",
                "try_number": "1",
            }
        )
        mock_ti = mock.MagicMock(
            queued_by_job_id="1",
            external_executor_id="1",
            key=ti_key,
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="foo"))
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource
        mock_kube_dynamic_client.return_value.get.return_value.items = [pod]

        # First adoption
        reset_tis = executor.try_adopt_task_instances([mock_ti])
        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="default",
            field_selector="status.phase!=Succeeded",
            label_selector="kubernetes_executor=True,airflow-worker=1,airflow_executor_done!=True",
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )
        assert mock_adopt_launched_task.call_count == 1
        adopt_args = mock_adopt_launched_task.call_args.args
        assert adopt_args[0] is mock_kube_client
        assert adopt_args[1] is pod
        assert adopt_args[2].keys() == {ti_key}
        assert adopt_args[2][ti_key] is mock_ti
        mock_adopt_completed_pods.assert_called_once()
        assert reset_tis == [mock_ti]  # assume failure adopting when checking return

        # Second adoption (queued_by_job_id and external_executor_id no longer match)
        mock_kube_dynamic_client.return_value.reset_mock()
        mock_adopt_launched_task.reset_mock()
        mock_adopt_completed_pods.reset_mock()

        mock_ti.queued_by_job_id = "10"  # scheduler_job would have updated this after the first adoption
        executor.scheduler_job_id = "20"
        # assume success adopting, `adopt_launched_task` pops `ti_key` from `tis_to_flush_by_key`
        mock_adopt_launched_task.side_effect = lambda client, pod, tis_to_flush_by_key: (
            tis_to_flush_by_key.pop(ti_key)
        )

        reset_tis = executor.try_adopt_task_instances([mock_ti])
        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="default",
            field_selector="status.phase!=Succeeded",
            label_selector="kubernetes_executor=True,airflow-worker=10,airflow_executor_done!=True",
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )
        mock_adopt_launched_task.assert_called_once()  # Won't check args this time around as they get mutated
        mock_adopt_completed_pods.assert_called_once()
        assert reset_tis == []  # This time our return is empty - no TIs to reset

        mock_stats_timer.assert_any_call(
            "kubernetes_executor.adopt_task_instances.duration",
            tags=timer_tags,
        )

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor._adopt_completed_pods",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor)._adopt_completed_pods),
    )
    def test_try_adopt_task_instances_multiple_scheduler_ids(
        self, mock_adopt_completed_pods, mock_kube_dynamic_client
    ):
        """We try to find pods only once per scheduler id"""
        executor = self.kubernetes_executor
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource

        mock_tis = [
            mock.MagicMock(
                spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
                queued_by_job_id="10",
                external_executor_id="1",
                key=TaskInstanceKey("dag", "task", "run_id", 1),
                dag_id="dag",
                task_id="task",
            ),
            mock.MagicMock(
                spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
                queued_by_job_id="40",
                external_executor_id="1",
                key=TaskInstanceKey("dag", "task2", "run_id", 1),
                dag_id="dag",
                task_id="task2",
            ),
            mock.MagicMock(
                spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
                queued_by_job_id="40",
                external_executor_id="1",
                key=TaskInstanceKey("dag", "task3", "run_id", 1),
                dag_id="dag",
                task_id="task3",
            ),
        ]

        executor.try_adopt_task_instances(mock_tis)
        assert mock_kube_dynamic_client.return_value.get.call_count == 2
        mock_kube_dynamic_client.return_value.get.assert_has_calls(
            [
                mock.call(
                    resource=mock_pod_resource,
                    namespace="default",
                    field_selector="status.phase!=Succeeded",
                    label_selector="kubernetes_executor=True,airflow-worker=10,airflow_executor_done!=True",
                    header_params={
                        "Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"
                    },
                ),
                mock.call(
                    resource=mock_pod_resource,
                    namespace="default",
                    field_selector="status.phase!=Succeeded",
                    label_selector="kubernetes_executor=True,airflow-worker=40,airflow_executor_done!=True",
                    header_params={
                        "Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"
                    },
                ),
            ],
            any_order=True,
        )

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor.adopt_launched_task",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor).adopt_launched_task),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor._adopt_completed_pods",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor)._adopt_completed_pods),
    )
    def test_try_adopt_task_instances_no_matching_pods(
        self, mock_adopt_completed_pods, mock_adopt_launched_task, mock_kube_dynamic_client
    ):
        executor = self.kubernetes_executor
        mock_ti = mock.MagicMock(
            queued_by_job_id="1",
            external_executor_id="1",
            dag_id="dag",
            task_id="task",
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_kube_dynamic_client.return_value.get.return_value.items = []

        tis_to_flush = executor.try_adopt_task_instances([mock_ti])
        assert tis_to_flush == [mock_ti]
        assert executor.running == set()
        mock_adopt_launched_task.assert_not_called()
        mock_adopt_completed_pods.assert_called_once()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor.adopt_launched_task",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor).adopt_launched_task),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor._adopt_completed_pods",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesExecutor)._adopt_completed_pods),
    )
    def test_try_adopt_already_adopted_task_instances(
        self, mock_adopt_completed_pods, mock_adopt_launched_task, mock_kube_dynamic_client
    ):
        """For TIs that are already adopted, we should not flush them"""
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_kube_dynamic_client.return_value.get.return_value.items = []
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        executor = self.kubernetes_executor
        executor.kube_client = mock_kube_client
        ti_key = TaskInstanceKey("dag", "task", "run_id", 1)
        mock_ti = mock.MagicMock(
            queued_by_job_id="1",
            external_executor_id="1",
            key=ti_key,
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )
        executor.running = {ti_key}

        tis_to_flush = executor.try_adopt_task_instances([mock_ti])
        mock_adopt_launched_task.assert_not_called()
        mock_adopt_completed_pods.assert_called_once()
        assert tis_to_flush == []
        assert executor.running == {ti_key}

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_launched_task(self, mock_kube_client):
        mock_kube_client = mock_kube_client.return_value
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        annotations = {
            "dag_id": "dag",
            "run_id": "run_id",
            "task_id": "task",
            "try_number": "1",
        }
        ti_key = annotations_to_key(annotations)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="foo", labels={"airflow-worker": "bar"}, annotations=annotations)
        )
        tis_to_flush_by_key = {ti_key: {}}

        executor.adopt_launched_task(mock_kube_client, pod=pod, tis_to_flush_by_key=tis_to_flush_by_key)
        mock_kube_client.patch_namespaced_pod.assert_called_once_with(
            body={"metadata": {"labels": {"airflow-worker": "modified"}}},
            name="foo",
            namespace=None,
        )
        assert tis_to_flush_by_key == {}
        assert executor.running == {ti_key}

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_launched_task_api_exception(self, mock_kube_client):
        """We shouldn't think we are running the task if aren't able to patch the pod"""
        mock_kube_client = mock_kube_client.return_value
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        annotations = {
            "dag_id": "dag",
            "run_id": "run_id",
            "task_id": "task",
            "try_number": "1",
        }
        ti_key = annotations_to_key(annotations)
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="foo", annotations=annotations))
        tis_to_flush_by_key = {ti_key: {}}

        mock_kube_client.patch_namespaced_pod.side_effect = ApiException(status=400)
        executor.adopt_launched_task(mock_kube_client, pod=pod, tis_to_flush_by_key=tis_to_flush_by_key)
        mock_kube_client.patch_namespaced_pod.assert_called_once_with(
            body={"metadata": {"labels": {"airflow-worker": "modified"}}},
            name="foo",
            namespace=None,
        )
        assert tis_to_flush_by_key == {ti_key: {}}
        assert executor.running == set()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_completed_pods(self, mock_kube_client, mock_kube_dynamic_client):
        """We should adopt all completed pods from other schedulers"""
        mock_kube_client = mock_kube_client.return_value
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource
        mock_kube_dynamic_client.return_value.get.return_value.items = []
        executor.kube_config.kube_namespace = "somens"
        pod_names = ["one", "two"]

        def get_annotations(pod_name):
            return {
                "dag_id": "dag",
                "run_id": "run_id",
                "task_id": pod_name,
                "try_number": "1",
            }

        mock_kube_dynamic_client.return_value.get.return_value.items = [
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name=pod_name,
                    labels={"airflow-worker": pod_name},
                    annotations=get_annotations(pod_name),
                    namespace="somens",
                )
            )
            for pod_name in pod_names
        ]
        expected_running_ti_keys = {annotations_to_key(get_annotations(pod_name)) for pod_name in pod_names}

        executor._adopt_completed_pods(mock_kube_client)
        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="somens",
            field_selector="status.phase=Succeeded",
            label_selector="kubernetes_executor=True,airflow-worker!=modified,airflow_executor_done!=True",
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )
        assert len(pod_names) == mock_kube_client.patch_namespaced_pod.call_count
        mock_kube_client.patch_namespaced_pod.assert_has_calls(
            [
                mock.call(
                    body={"metadata": {"labels": {"airflow-worker": "modified"}}},
                    name=pod_name,
                    namespace="somens",
                )
                for pod_name in pod_names
            ],
            any_order=True,
        )
        assert {k8s_res.key for k8s_res in executor.completed.values()} == expected_running_ti_keys

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_completed_pods_api_exception(self, mock_kube_client, mock_kube_dynamic_client):
        """We should gracefully handle exceptions when adopting completed pods from other schedulers"""
        mock_kube_client = mock_kube_client.return_value
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        executor.kube_client = mock_kube_client
        executor.kube_config.kube_namespace = "somens"
        pod_names = ["one", "two"]

        def get_annotations(pod_name):
            return {
                "dag_id": "dag",
                "run_id": "run_id",
                "task_id": pod_name,
                "try_number": "1",
            }

        mock_kube_dynamic_client.return_value.get.return_value.items = [
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name=pod_name,
                    labels={"airflow-worker": pod_name},
                    annotations=get_annotations(pod_name),
                    namespace="somens",
                )
            )
            for pod_name in pod_names
        ]

        mock_kube_client.patch_namespaced_pod.side_effect = ApiException(status=400)
        executor._adopt_completed_pods(mock_kube_client)
        assert len(pod_names) == mock_kube_client.patch_namespaced_pod.call_count
        assert executor.running == set()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._alive_other_scheduler_job_ids",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_completed_pods_excludes_alive_siblings(
        self, mock_kube_client, mock_kube_dynamic_client, mock_alive_ids
    ):
        """
        With multiple alive schedulers, the label selector must exclude pods owned
        by every alive sibling — not just self — so the schedulers do not thrash
        relabeling each other's completed pods (see #66396).
        """
        mock_kube_client = mock_kube_client.return_value
        mock_alive_ids.return_value = {7, 9}
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "5"
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource
        mock_kube_dynamic_client.return_value.get.return_value.items = []
        executor.kube_config.kube_namespace = "somens"

        executor._adopt_completed_pods(mock_kube_client)

        # Selector must use set-based `notin (...)` listing self + every alive sibling,
        # sorted for determinism. Anything outside that set is a pod whose owning
        # scheduler is gone and therefore safe for this scheduler to adopt.
        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="somens",
            field_selector="status.phase=Succeeded",
            label_selector=(
                "kubernetes_executor=True,airflow-worker notin (5,7,9),airflow_executor_done!=True"
            ),
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._alive_other_scheduler_job_ids",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_adopt_completed_pods_single_scheduler_unchanged(
        self, mock_kube_client, mock_kube_dynamic_client, mock_alive_ids
    ):
        """
        With only one scheduler (no alive siblings), the selector must remain
        identical to the pre-#66396-fix equality form so single-scheduler
        deployments see no behavior change.
        """
        mock_kube_client = mock_kube_client.return_value
        mock_alive_ids.return_value = set()
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        executor.kube_client = mock_kube_client
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource
        mock_kube_dynamic_client.return_value.get.return_value.items = []
        executor.kube_config.kube_namespace = "somens"

        executor._adopt_completed_pods(mock_kube_client)

        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="somens",
            field_selector="status.phase=Succeeded",
            label_selector="kubernetes_executor=True,airflow-worker!=modified,airflow_executor_done!=True",
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )

    @pytest.mark.db_test
    def test_alive_other_scheduler_job_ids_does_not_detach_caller_session(self, session):
        """``_alive_other_scheduler_job_ids`` must use an independent (non-scoped) session.

        Regression test for #67813. ``try_adopt_task_instances`` runs inside the scheduler's
        own scoped transaction (``adopt_or_reset_orphaned_tasks``). If this helper opens a
        *scoped* ``create_session()``, the context manager's ``commit()``/``close()`` on exit
        tears down that shared transaction: it commits the scheduler's in-flight work early
        (releasing its ``FOR UPDATE SKIP LOCKED`` row locks) and detaches the orphaned
        TaskInstances it still holds, crashing the reset path with ``DetachedInstanceError``.
        """
        # An object attached to the caller's scoped session, standing in for the orphaned
        # TaskInstances the scheduler holds while adopting.
        job = Job()
        session.add(job)
        session.flush()
        assert inspect(job).session is not None

        executor = self.kubernetes_executor
        executor.scheduler_job_id = "5"

        executor._alive_other_scheduler_job_ids()

        # A scoped create_session() inside the helper would have closed this session and
        # detached ``job``; an independent session leaves the caller's session untouched.
        assert inspect(job).session is not None, (
            "_alive_other_scheduler_job_ids closed/detached the caller's scoped session"
        )

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._cleanup_zombie_kpo_pods"
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._adopt_completed_pods"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient")
    def test_try_adopt_task_instances_respects_delete_zombie_kpo_pods_config(
        self, mock_kube_dynamic_client, mock_adopt_completed_pods, mock_cleanup_zombie_kpo
    ):
        executor = self.kubernetes_executor
        executor.kube_client = mock.MagicMock()

        executor.kube_config.delete_zombie_kpo_pods = False
        executor.try_adopt_task_instances([])
        mock_cleanup_zombie_kpo.assert_not_called()

        executor.kube_config.delete_zombie_kpo_pods = True
        executor.try_adopt_task_instances([])
        mock_cleanup_zombie_kpo.assert_called_once_with(executor.kube_client)

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._active_ti_try_numbers"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient")
    def test_cleanup_zombie_kpo_pods_deletes_zombies_and_keeps_active(
        self, mock_kube_dynamic_client, mock_active_ti_try_numbers
    ):
        executor = self.kubernetes_executor
        mock_kube_client = mock.MagicMock()
        executor.kube_client = mock_kube_client
        executor.kube_config.kube_namespace = "somens"
        mock_pod_resource = mock.MagicMock()
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource

        def make_pod(name, labels):
            return k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=name, namespace="somens", labels=labels))

        # Normalized active TIs: unmapped healthy (try 1), unmapped retrying (try 2), mapped index 1 (try 1)
        mock_active_ti_try_numbers.return_value = {
            ("dag_a", "healthy_task", "run_1", None): 1,
            ("dag_a", "retry_task", "run_1", None): 2,
            ("dag_a", "mapped_task", "run_1", "1"): 1,
        }
        mock_kube_dynamic_client.return_value.get.return_value.items = [
            # Active unmapped pod -> keep
            make_pod(
                "pod-healthy",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "healthy_task",
                    "run_id": "run_1",
                    "try_number": "1",
                },
            ),
            # Terminal/missing TI unmapped pod -> zombie, delete
            make_pod(
                "pod-terminal-zombie",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "finished_task",
                    "run_id": "run_1",
                    "try_number": "1",
                },
            ),
            # Stale retry pod (try 1 < active try 2) -> zombie, delete
            make_pod(
                "pod-stale-retry",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "retry_task",
                    "run_id": "run_1",
                    "try_number": "1",
                },
            ),
            # Current retry pod (try 2 == active try 2) -> keep
            make_pod(
                "pod-current-retry",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "retry_task",
                    "run_id": "run_1",
                    "try_number": "2",
                },
            ),
            # Mapped zombie pod (map_index 0 has no active TI) -> delete
            make_pod(
                "pod-mapped-zombie",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "mapped_task",
                    "run_id": "run_1",
                    "map_index": "0",
                    "try_number": "1",
                },
            ),
            # Mapped active pod (map_index 1 is active) -> keep
            make_pod(
                "pod-mapped-healthy",
                {
                    "kubernetes_pod_operator": "True",
                    "dag_id": "dag_a",
                    "task_id": "mapped_task",
                    "run_id": "run_1",
                    "map_index": "1",
                    "try_number": "1",
                },
            ),
            # Pod missing required TI labels -> never touch
            make_pod("pod-unlabeled", {"kubernetes_pod_operator": "True"}),
        ]

        executor._cleanup_zombie_kpo_pods(mock_kube_client)

        mock_kube_dynamic_client.return_value.get.assert_called_once_with(
            resource=mock_pod_resource,
            namespace="somens",
            field_selector="status.phase=Running",
            label_selector="kubernetes_pod_operator=True,already_checked!=True",
            header_params={"Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
        )
        deleted_names = [
            call.kwargs["name"] for call in mock_kube_client.delete_namespaced_pod.call_args_list
        ]
        assert deleted_names == ["pod-terminal-zombie", "pod-stale-retry", "pod-mapped-zombie"]
        for call in mock_kube_client.delete_namespaced_pod.call_args_list:
            assert call.kwargs["namespace"] == "somens"
            assert call.kwargs["body"].grace_period_seconds == 0

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._active_ti_try_numbers"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient")
    def test_cleanup_zombie_kpo_pods_skips_db_when_no_running_kpo_pods(
        self, mock_kube_dynamic_client, mock_active_ti_try_numbers
    ):
        executor = self.kubernetes_executor
        mock_kube_client = mock.MagicMock()
        executor.kube_client = mock_kube_client
        executor.kube_config.kube_namespace = "somens"
        mock_kube_dynamic_client.return_value.get.return_value.items = []

        executor._cleanup_zombie_kpo_pods(mock_kube_client)

        mock_active_ti_try_numbers.assert_not_called()
        mock_kube_client.delete_namespaced_pod.assert_not_called()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._active_ti_try_numbers",
        return_value=None,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient")
    def test_cleanup_zombie_kpo_pods_aborts_on_db_error(
        self, mock_kube_dynamic_client, mock_active_ti_try_numbers
    ):
        executor = self.kubernetes_executor
        mock_kube_client = mock.MagicMock()
        executor.kube_client = mock_kube_client
        executor.kube_config.kube_namespace = "somens"
        mock_kube_dynamic_client.return_value.get.return_value.items = [
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name="pod-1",
                    namespace="somens",
                    labels={
                        "kubernetes_pod_operator": "True",
                        "dag_id": "dag_a",
                        "task_id": "task_a",
                        "run_id": "run_1",
                    },
                )
            )
        ]

        executor._cleanup_zombie_kpo_pods(mock_kube_client)

        mock_kube_client.delete_namespaced_pod.assert_not_called()

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor."
        "KubernetesExecutor._active_ti_try_numbers",
        return_value={},
    )
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient")
    def test_cleanup_zombie_kpo_pods_continues_on_delete_api_exception(
        self, mock_kube_dynamic_client, mock_active_ti_try_numbers
    ):
        executor = self.kubernetes_executor
        mock_kube_client = mock.MagicMock()
        executor.kube_client = mock_kube_client
        executor.kube_config.kube_namespace = "somens"
        mock_kube_dynamic_client.return_value.get.return_value.items = [
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name=name,
                    namespace="somens",
                    labels={
                        "kubernetes_pod_operator": "True",
                        "dag_id": "dag_a",
                        "task_id": name,
                        "run_id": "run_1",
                    },
                )
            )
            for name in ("pod-404", "pod-500", "pod-ok")
        ]
        mock_kube_client.delete_namespaced_pod.side_effect = [
            ApiException(status=404),
            ApiException(status=500),
            None,
        ]

        executor._cleanup_zombie_kpo_pods(mock_kube_client)

        deleted_names = [
            call.kwargs["name"] for call in mock_kube_client.delete_namespaced_pod.call_args_list
        ]
        assert deleted_names == ["pod-404", "pod-500", "pod-ok"]

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_sync_processes_completed_pods_once(
        self, mock_delete_pod, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        """Adopted completed pods must not be re-deleted for every result-queue item."""
        executor = self.kubernetes_executor
        executor.start()
        try:
            completed_key = TaskInstanceKey(dag_id="dag", task_id="completed", run_id="run_id", try_number=1)
            queue_key = TaskInstanceKey(dag_id="dag", task_id="queued", run_id="run_id", try_number=1)
            executor.completed = {
                ("default", "completed-pod"): KubernetesResults(
                    completed_key,
                    "completed",
                    "completed-pod",
                    "default",
                    "1",
                    None,
                )
            }
            executor.result_queue.put(KubernetesResults(queue_key, None, "queue-pod", "default", "2", None))
            executor.result_queue.put(KubernetesResults(queue_key, None, "queue-pod-2", "default", "3", None))

            executor.sync()

            assert mock_delete_pod.call_count == 3
            assert executor.completed == {}
        finally:
            executor.end()

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    def test_sync_processes_completed_pods_once_without_deletion(
        self, mock_kubescheduler, mock_get_kube_client, mock_kubernetes_job_watcher
    ):
        """Adopted completed pods must not be re-patched for every result-queue item."""
        mock_delete_pod = mock_kubescheduler.return_value.delete_pod
        mock_patch_pod = mock_kubescheduler.return_value.patch_pod_executor_done
        executor = self.kubernetes_executor
        executor.kube_config.delete_worker_pods = False
        executor.start()
        try:
            completed_key = TaskInstanceKey(dag_id="dag", task_id="completed", run_id="run_id", try_number=1)
            queue_key = TaskInstanceKey(dag_id="dag", task_id="queued", run_id="run_id", try_number=1)
            executor.completed = {
                ("default", "completed-pod"): KubernetesResults(
                    completed_key,
                    "completed",
                    "completed-pod",
                    "default",
                    "1",
                    None,
                )
            }
            executor.result_queue.put(KubernetesResults(queue_key, None, "queue-pod", "default", "2", None))
            executor.result_queue.put(KubernetesResults(queue_key, None, "queue-pod-2", "default", "3", None))

            executor.sync()

            mock_delete_pod.assert_not_called()
            assert mock_patch_pod.call_count == 3
            mock_patch_pod.assert_has_calls(
                [
                    mock.call(pod_name="completed-pod", namespace="default"),
                    mock.call(pod_name="queue-pod", namespace="default"),
                    mock.call(pod_name="queue-pod-2", namespace="default"),
                ],
                any_order=True,
            )
            assert executor.completed == {}
        finally:
            executor.end()

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_not_adopt_unassigned_task(self, mock_kube_client):
        """
        We should not adopt any tasks that were not assigned by the scheduler.
        This ensures that there is no contention over pod management.
        """

        mock_kube_client = mock_kube_client.return_value
        executor = self.kubernetes_executor
        executor.scheduler_job_id = "modified"
        tis_to_flush_by_key = {"foobar": {}}
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="foo",
                labels={"airflow-worker": "bar"},
                annotations={
                    "dag_id": "dag",
                    "run_id": "run_id",
                    "task_id": "task",
                    "try_number": "1",
                },
            )
        )
        executor.adopt_launched_task(mock_kube_client, pod=pod, tis_to_flush_by_key=tis_to_flush_by_key)
        assert not mock_kube_client.patch_namespaced_pod.called
        assert tis_to_flush_by_key == {"foobar": {}}

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
    )
    def test_revoke_task(self, mock_kube_dynamic_client, dag_maker, create_dummy_dag, session):
        """
        It's expected that ``revoke_tasks`` will patch the pod
        such that it is ignored by watcher, delete the pod and remove from running set.
        """
        mock_kube_client = mock.MagicMock(spec=CORE_V1_API_SPEC)
        mock_kube_dynamic_client.return_value = mock.MagicMock(spec=["resources", "get"])
        mock_pod_resource = mock.MagicMock(spec=ResourceInstance)
        mock_kube_dynamic_client.return_value.resources.get.return_value = mock_pod_resource
        mock_kube_dynamic_client.return_value.get.return_value = k8s.V1PodList(
            items=[
                k8s.V1Pod(
                    metadata=k8s.V1ObjectMeta(
                        annotations={
                            "dag_id": "test_cleanup_stuck_queued_tasks",
                            "task_id": "bash",
                            "run_id": "test",
                            "try_number": "0",
                        },
                        labels={
                            "role": "airflow-worker",
                            "dag_id": "test_cleanup_stuck_queued_tasks",
                            "task_id": "bash",
                            "airflow-worker": "123",
                            "run_id": "test",
                            "try_number": "0",
                        },
                    ),
                    status=k8s.V1PodStatus(phase="Pending"),
                )
            ]
        )
        create_dummy_dag(dag_id="test_cleanup_stuck_queued_tasks", task_id="bash", with_dagrun_type=None)
        dag_run = dag_maker.create_dagrun()
        ti = dag_run.task_instances[0]
        ti.state = State.QUEUED
        ti.queued_by_job_id = 123
        session.flush()

        executor = self.kubernetes_executor
        executor.job_id = 123
        executor.kube_client = mock_kube_client
        executor.kube_scheduler = mock.MagicMock(spec=AirflowKubernetesScheduler)
        ti.refresh_from_db()
        if hasattr(executor, "_register_task"):
            executor._register_task(ti)
        executor.running.add(ti.key)  # so we can verify it gets removed after revoke
        assert executor.has_task(task_instance=ti)
        executor.revoke_task(ti=ti)
        assert not executor.has_task(task_instance=ti)
        executor.kube_scheduler.patch_pod_revoked.assert_called_once()
        executor.kube_scheduler.delete_pod.assert_called_once()
        mock_kube_client.patch_namespaced_pod.assert_not_called()
        assert executor.running == set()

    @pytest.mark.parametrize(
        ("raw_multi_namespace_mode", "raw_value_namespace_list", "expected_value_in_kube_config"),
        [
            pytest.param("true", "A,B,C", ["A", "B", "C"]),
            pytest.param("true", "", None),
            pytest.param("false", "A,B,C", None),
            pytest.param("false", "", None),
        ],
    )
    def test_kube_config_get_namespace_list(
        self, raw_multi_namespace_mode, raw_value_namespace_list, expected_value_in_kube_config
    ):
        config = {
            ("kubernetes_executor", "multi_namespace_mode"): raw_multi_namespace_mode,
            ("kubernetes_executor", "multi_namespace_mode_namespace_list"): raw_value_namespace_list,
        }
        with conf_vars(config):
            executor = KubernetesExecutor()

        assert executor.kube_config.multi_namespace_mode_namespace_list == expected_value_in_kube_config

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_get_streaming_task_log(self, mock_get_kube_client):
        """fetch task log from pod"""
        mock_kube_client = mock_get_kube_client.return_value

        mock_kube_client.read_namespaced_pod_log.return_value = [b"a_", b"b_", b"c_"]
        mock_pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="x"))
        mock_kube_client.list_namespaced_pod.return_value.items = [mock_pod]
        ti = mock.MagicMock(
            dag_id="test_k8s_log_dag",
            task_id="test_task",
            map_index=-1,
            run_id="test_run",
            queued_by_job_id=None,
            hostname="",
            executor_config={},
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )

        executor = KubernetesExecutor()
        messages, log_streams = executor.get_streaming_task_log(ti=ti, try_number=1)

        mock_kube_client.read_namespaced_pod_log.assert_called_once()
        assert messages == [
            "Attempting to fetch logs from pod through kube API",
            "Found logs through kube API",
        ]
        assert list(log_streams[0]) == ["a_", "b_", "c_"]

        mock_kube_client.reset_mock()
        mock_kube_client.read_namespaced_pod_log.side_effect = Exception("error_fetching_pod_log")

        messages, log_streams = executor.get_streaming_task_log(ti=ti, try_number=1)
        assert log_streams == []
        assert messages == [
            "Attempting to fetch logs from pod through kube API",
            "Reading from k8s pod logs failed: error_fetching_pod_log",
        ]

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_get_task_log(self, mock_get_kube_client):
        """Fetch legacy task log response from pod."""
        mock_kube_client = mock_get_kube_client.return_value
        mock_kube_client.read_namespaced_pod_log.return_value = [b"a_", b"b_", b"c_"]
        mock_pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="x"))
        mock_kube_client.list_namespaced_pod.return_value.items = [mock_pod]
        ti = mock.MagicMock(
            dag_id="test_k8s_log_dag",
            task_id="test_task",
            map_index=-1,
            run_id="test_run",
            queued_by_job_id=None,
            hostname="",
            executor_config={},
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )

        executor = KubernetesExecutor()
        messages, logs = executor.get_task_log(ti=ti, try_number=1)

        assert messages == [
            "Attempting to fetch logs from pod through kube API",
            "Found logs through kube API",
        ]
        assert logs == ["a_\nb_\nc_"]

        mock_kube_client.reset_mock()
        mock_kube_client.read_namespaced_pod_log.side_effect = Exception("error_fetching_pod_log")

        messages, logs = executor.get_task_log(ti=ti, try_number=1)

        assert logs == [""]
        assert messages == [
            "Attempting to fetch logs from pod through kube API",
            "Reading from k8s pod logs failed: error_fetching_pod_log",
        ]

    def test_init_does_not_create_manager_process(self):
        """Constructing the executor must not spawn a ``multiprocessing.Manager``."""
        executor = KubernetesExecutor()

        assert executor._manager is None
        assert executor.task_queue is None
        assert executor.result_queue is None

    @pytest.mark.db_test
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_get_task_log_does_not_create_manager_process(
        self, mock_get_kube_client, create_task_instance_of_operator
    ):
        """Reading a running task's logs must not spawn a ``multiprocessing.Manager``."""
        mock_kube_client = mock_get_kube_client.return_value
        mock_kube_client.read_namespaced_pod_log.return_value = [b"a_"]
        mock_pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="x"))
        mock_kube_client.list_namespaced_pod.return_value.items = [mock_pod]
        ti = create_task_instance_of_operator(EmptyOperator, dag_id="test_k8s_log_dag", task_id="test_task")

        executor = KubernetesExecutor()
        executor.get_task_log(ti=ti, try_number=1)

        assert executor._manager is None

    def test_end_without_start_is_noop(self):
        """``end()`` on an executor that was never started must not raise."""
        executor = KubernetesExecutor()

        executor.end()

        assert executor._manager is None

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_start_creates_manager_and_queues(self, mock_watcher, mock_client, mock_kube_client):
        """``start()`` creates the Manager and queues; ``end()`` tears them down idempotently."""
        executor = KubernetesExecutor()
        executor.job_id = 1
        try:
            executor.start()

            assert executor._manager is not None
            assert executor.task_queue is not None
            assert executor.result_queue is not None
        finally:
            executor.end()

        # end() returns the executor to the unstarted state, so a second end() is a safe no-op.
        assert executor._manager is None
        assert executor.task_queue is None
        assert executor.result_queue is None
        executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ prefers new configuration")
    def test_sentry_integration(self):
        assert not KubernetesExecutor.sentry_integration

    @pytest.mark.skipif(AIRFLOW_V_3_2_PLUS, reason="Test only for Airflow < 3.2")
    def test_supports_sentry(self):
        assert not KubernetesExecutor.supports_sentry

    def test_cli_commands_vended(self):
        assert KubernetesExecutor.get_cli_commands()

    def test_annotations_for_logging_task_metadata(self):
        annotations_test = {
            "dag_id": "dag",
            "run_id": "run_id",
            "task_id": "task",
            "try_number": "1",
        }
        get_logs_task_metadata.cache_clear()
        try:
            with conf_vars({("kubernetes_executor", "logs_task_metadata"): "True"}):
                expected_annotations = {
                    "dag_id": "dag",
                    "run_id": "run_id",
                    "task_id": "task",
                    "try_number": "1",
                }
                annotations_actual = annotations_for_logging_task_metadata(annotations_test)
                assert annotations_actual == expected_annotations
        finally:
            get_logs_task_metadata.cache_clear()

    def test_annotations_for_logging_task_metadata_fallback(self):
        annotations_test = {
            "dag_id": "dag",
            "run_id": "run_id",
            "task_id": "task",
            "try_number": "1",
        }
        get_logs_task_metadata.cache_clear()
        try:
            with conf_vars({("kubernetes_executor", "logs_task_metadata"): "False"}):
                expected_annotations = "<omitted>"
                annotations_actual = annotations_for_logging_task_metadata(annotations_test)
                assert annotations_actual == expected_annotations
        finally:
            get_logs_task_metadata.cache_clear()


class TestKubernetesJobWatcher:
    test_namespace = "airflow"

    def setup_method(self):
        self.watcher = KubernetesJobWatcher(
            namespace=self.test_namespace,
            watcher_queue=mock.MagicMock(spec=Queue),
            resource_version="0",
            scheduler_job_id="123",
            kube_config=mock.MagicMock(
                spec=["worker_pod_pending_fatal_container_state_reasons", "kube_client_request_args"]
            ),
        )
        self.watcher.kube_config.worker_pod_pending_fatal_container_state_reasons = [
            "CreateContainerConfigError",
            "CrashLoopBackOff",
            "ErrImagePull",
            "CreateContainerError",
            "ImageInspectError",
            "InvalidImageName",
        ]
        self.kube_client = mock.MagicMock(spec=[*CORE_V1_API_SPEC, "kube_client_request_args"])
        self.core_annotations = {
            "dag_id": "dag",
            "task_id": "task",
            "run_id": "run_id",
            "try_number": "1",
        }
        self.pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="foo",
                annotations={"airflow-worker": "bar", **self.core_annotations},
                namespace="airflow",
                resource_version="456",
                labels={},
            ),
            status=k8s.V1PodStatus(phase="Pending"),
        )
        self.core_annotations[LOGICAL_DATE_KEY] = None
        self.events = []

    def _run(self):
        with (
            mock.patch(
                "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.watch", autospec=True
            ) as mock_watch,
            mock.patch.object(
                KubernetesJobWatcher,
                "_pod_events",
                new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesJobWatcher)._pod_events),
            ) as mock_pod_events,
        ):
            mock_watch.Watch.return_value.stream.return_value = self.events
            mock_pod_events.return_value = self.events
            latest_resource_version = self.watcher._run(
                self.kube_client,
                self.watcher.resource_version,
                self.watcher.scheduler_job_id,
                self.watcher.kube_config,
            )
            assert self.pod.metadata.resource_version == latest_resource_version
            assert mock_pod_events.call_count == 1
            assert mock_pod_events.call_args.kwargs == {
                "kube_client": self.kube_client,
                "query_kwargs": {
                    "label_selector": "airflow-worker=123,airflow_executor_done!=True",
                    "resource_version": "0",
                    "_request_timeout": 30,
                    "timeout_seconds": 3600,
                },
            }

    def assert_watcher_queue_called_once_with_state(self, state):
        self.watcher.watcher_queue.put.assert_called_once_with(
            KubernetesWatch(
                self.pod.metadata.name,
                self.watcher.namespace,
                state,
                self.core_annotations,
                self.pod.metadata.resource_version,
                mock.ANY,  # failure_details can be any value including None
            )
        )

    @pytest.mark.parametrize(
        ("raw_object", "is_watcher_queue_called"),
        [
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {
                                        "reason": "CreateContainerConfigError",
                                        "message": 'secret "my-secret" not found',
                                    }
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                True,
                id="CreateContainerConfigError",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {"reason": "ErrImagePull", "message": "pull QPS exceeded"}
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                False,
                id="ErrImagePull Image QPS Exceeded",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {
                                        "reason": "ErrImagePull",
                                        "message": "rpc error: code = Unknown desc = Error response from daemon: manifest for dockerhub.com/apache/airflow:xyz not found: manifest unknown: Requested image not found",
                                    }
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:xyz",
                                "imageID": "",
                            }
                        ],
                    }
                },
                True,
                id="ErrImagePull Image Not Found",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {
                                        "reason": "CreateContainerError",
                                        "message": r'Error: Error response from daemon: create \invalid\path: "\invalid\path" includes invalid characters for a local volume name, only "[a-zA-Z0-9][a-zA-Z0-9_.-]" are allowed. If you intended to pass a host directory, use absolute path',
                                    }
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                True,
                id="CreateContainerError",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {
                                        "reason": "ImageInspectError",
                                        "message": 'Failed to inspect image "dockerhub.com/apache/airflow:latest": rpc error: code = Unknown desc = Error response from daemon: readlink /var/lib/docker/overlay2: invalid argument',
                                    }
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                True,
                id="ImageInspectError",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {
                                    "waiting": {
                                        "reason": "InvalidImageName",
                                        "message": 'Failed to apply default image tag "dockerhub.com/apache/airflow:latest+07": couldnot parse image reference "dockerhub.com/apache/airflow:latest+07": invalid reference format',
                                    }
                                },
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest+07",
                                "imageID": "",
                            }
                        ],
                    }
                },
                True,
                id="InvalidImageName",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {"waiting": {"reason": "OtherReasons", "message": ""}},
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                False,
                id="OtherReasons",
            ),
            pytest.param(
                {
                    "status": {
                        "startTime": "2020-05-12T03:49:57Z",
                        "containerStatuses": [
                            {
                                "name": "base",
                                "state": {"waiting": {}},  # No "reason" key - optional per K8s API spec
                                "lastState": {},
                                "ready": False,
                                "restartCount": 0,
                                "image": "dockerhub.com/apache/airflow:latest",
                                "imageID": "",
                            }
                        ],
                    }
                },
                False,
                id="MissingReason",
            ),
        ],
    )
    def test_process_status_pending(self, raw_object, is_watcher_queue_called):
        self.events.append({"type": "MODIFIED", "object": self.pod, "raw_object": raw_object})

        self._run()
        if is_watcher_queue_called:
            self.assert_watcher_queue_called_once_with_state(State.FAILED)
        else:
            self.watcher.watcher_queue.put.assert_not_called()

    def test_process_status_pending_deleted(self):
        self.events.append({"type": "DELETED", "object": self.pod})
        self.pod.metadata.deletion_timestamp = timezone.utcnow()

        self._run()
        self.watcher.watcher_queue.put.assert_not_called()

    def test_process_status_failed(self):
        self.pod.status.phase = "Failed"
        self.events.append({"type": "MODIFIED", "object": self.pod})

        self._run()
        self.assert_watcher_queue_called_once_with_state(State.FAILED)

    def test_process_status_provider_failed(self):
        self.pod.status.reason = "ProviderFailed"
        self.events.append({"type": "MODIFIED", "object": self.pod})

        self._run()
        self.assert_watcher_queue_called_once_with_state(State.FAILED)

    def test_process_status_succeeded(self):
        self.pod.status.phase = "Succeeded"
        self.events.append({"type": "MODIFIED", "object": self.pod})

        self._run()
        # We don't know the TI state, so we send in None
        self.assert_watcher_queue_called_once_with_state(None)

    @pytest.mark.parametrize(
        "ti_state",
        [
            TaskInstanceState.SUCCESS,
            TaskInstanceState.FAILED,
            TaskInstanceState.RUNNING,
            TaskInstanceState.QUEUED,
            TaskInstanceState.UP_FOR_RETRY,
        ],
    )
    def test_process_status_pod_adopted(self, ti_state):
        self.pod.status.phase = ti_state
        self.events.append({"type": "DELETED", "object": self.pod})
        self.pod.metadata.deletion_timestamp = None

        self._run()
        self.watcher.watcher_queue.put.assert_called_once_with(
            KubernetesWatch(
                self.pod.metadata.name,
                self.watcher.namespace,
                ADOPTED,
                self.core_annotations,
                self.pod.metadata.resource_version,
                None,  # failure_details is None for ADOPTED state
            )
        )

    def test_process_status_running_deleted(self):
        self.pod.status.phase = "Running"
        self.pod.metadata.deletion_timestamp = timezone.utcnow()
        self.events.append({"type": "DELETED", "object": self.pod})

        self._run()
        self.assert_watcher_queue_called_once_with_state(State.FAILED)

    def test_process_status_running(self):
        self.pod.status.phase = "Running"
        self.events.append({"type": "MODIFIED", "object": self.pod})

        self._run()
        self.watcher.watcher_queue.put.assert_not_called()

    def test_process_status_catchall(self):
        self.pod.status.phase = "Unknown"
        self.events.append({"type": "MODIFIED", "object": self.pod})

        self._run()
        self.watcher.watcher_queue.put.assert_not_called()

    @mock.patch.object(
        KubernetesJobWatcher,
        "process_error",
        new_callable=lambda: mock.Mock(spec=object.__new__(KubernetesJobWatcher).process_error),
    )
    def test_process_error_event_for_410(self, mock_process_error):
        message = "too old resource version: 27272 (43334)"
        self.pod.status.phase = "Pending"
        self.pod.metadata.resource_version = "0"
        mock_process_error.return_value = "0"
        raw_object = {"code": 410, "message": message}
        self.events.append({"type": "ERROR", "object": self.pod, "raw_object": raw_object})
        self._run()
        assert mock_process_error.call_count == 1
        assert mock_process_error.call_args.args[0] is self.events[0]

    def test_process_error_event_for_raise_if_not_410(self):
        message = "Failure message"
        self.pod.status.phase = "Pending"
        raw_object = {"code": 422, "message": message, "reason": "Test"}
        self.events.append({"type": "ERROR", "object": self.pod, "raw_object": raw_object})
        error_message = (
            rf"Kubernetes failure for {raw_object['reason']} "
            rf"with code {raw_object['code']} and message: {raw_object['message']}"
        )
        with pytest.raises(AirflowException, match=error_message):
            self._run()

    def test_recover_from_resource_too_old(self):
        # too old resource
        mock_underscore_run = mock.create_autospec(self.watcher._run)

        def effect():
            yield "500"
            while True:
                yield SystemError("sentinel")

        mock_underscore_run.side_effect = effect()

        self.watcher._run = mock_underscore_run

        with mock.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_kube_client",
            autospec=True,
        ):
            with pytest.raises(SystemError, match="sentinel"):
                # self.watcher._run() is mocked and return "500" as last resource_version
                self.watcher.run()

            # both resource_version should be 0 after _run raises an exception
            assert self.watcher.resource_version == "0"
            assert ResourceVersion().resource_version[self.test_namespace] == "0"

            # check that in the next run, _run is invoked with resource_version = 0
            mock_underscore_run.reset_mock()
            with pytest.raises(SystemError, match="sentinel"):
                self.watcher.run()

            assert mock_underscore_run.call_count == 1
            assert len(mock_underscore_run.call_args.args) == 4
            assert mock_underscore_run.call_args.args[1] == "0"

    @pytest.mark.parametrize(
        ("state_reasons", "expected_result"),
        [
            pytest.param("e1,e2,e3", ["e1", "e2", "e3"]),
            pytest.param("e1, e2,e3", ["e1", "e2", "e3"]),
            pytest.param(" e1,e2, e3", ["e1", "e2", "e3"]),
            pytest.param("e1", ["e1"]),
            pytest.param("e1 ", ["e1"]),
        ],
    )
    def test_kube_config_parse_worker_pod_pending_fatal_container_state_reasons(
        self, state_reasons, expected_result
    ):
        config = {
            ("kubernetes_executor", "worker_pod_pending_fatal_container_state_reasons"): state_reasons,
        }
        with conf_vars(config):
            executor = KubernetesExecutor()

        assert executor.kube_config.worker_pod_pending_fatal_container_state_reasons == expected_result


class TestKubernetesExecutorMultiTeam:
    """Tests for AIP-67 multi-team support in KubernetesExecutor."""

    def test_supports_multi_team(self):
        """Test that KubernetesExecutor declares multi-team support."""
        assert KubernetesExecutor.supports_multi_team is True

    def test_global_executor_without_team_name(self):
        """Test that global executor (no team) works correctly with backwards compatibility."""
        executor = KubernetesExecutor()

        # Verify executor has conf
        assert hasattr(executor, "conf")
        # On older Airflow versions, conf is the global AirflowConfigParser (no team_name attr).
        # On newer versions, conf is an ExecutorConf with team_name=None.
        assert getattr(executor.conf, "team_name", None) is None

        # Verify KubeConfig was created with the executor's conf
        assert executor.kube_config is not None

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    def test_executor_with_team_name(self):
        """Test that executor created with a team_name has team-specific conf."""
        executor = KubernetesExecutor(team_name="ml_team")

        assert executor.conf.team_name == "ml_team"
        assert executor.team_name == "ml_team"
        assert executor.kube_config is not None

    @pytest.mark.skipif(
        AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed"
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_multiple_team_executors_isolation(
        self, mock_watcher, mock_client, mock_kube_client, monkeypatch
    ):
        """Test that multiple team executors can coexist with isolated resources."""
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__WORKER_PODS_CREATION_BATCH_SIZE", "4")
        monkeypatch.setenv("AIRFLOW__TEAM_B___KUBERNETES_EXECUTOR__WORKER_PODS_CREATION_BATCH_SIZE", "8")

        team_a_executor = KubernetesExecutor(team_name="team_a")
        team_b_executor = KubernetesExecutor(team_name="team_b")
        team_a_executor.job_id = 1
        team_b_executor.job_id = 2

        try:
            team_a_executor.start()
            team_b_executor.start()

            assert team_a_executor.task_queue is not team_b_executor.task_queue
            assert team_a_executor.result_queue is not team_b_executor.result_queue
            assert team_a_executor.running is not team_b_executor.running
            assert team_a_executor.queued_tasks is not team_b_executor.queued_tasks

            assert team_a_executor.conf.team_name == "team_a"
            assert team_b_executor.conf.team_name == "team_b"

            assert team_a_executor.kube_config.worker_pods_creation_batch_size == 4
            assert team_b_executor.kube_config.worker_pods_creation_batch_size == 8

        finally:
            team_a_executor.end()
            team_b_executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    def test_team_specific_kube_config(self, monkeypatch):
        """Test that KubeConfig uses team-specific configuration when provided via env vars."""
        # Set team-specific namespace via environment variable
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__NAMESPACE", "team-a-namespace")
        monkeypatch.setenv(
            "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__DELETE_WORKER_PODS",
            "false",
        )

        team_a_executor = KubernetesExecutor(team_name="team_a")

        try:
            # Verify the KubeConfig picked up the team-specific namespace
            assert team_a_executor.kube_config.kube_namespace == "team-a-namespace"
            assert team_a_executor.kube_config.delete_worker_pods is False
        finally:
            team_a_executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    def test_team_and_global_config_isolation(self, monkeypatch):
        """Test that team-specific and global executors use correct configurations side-by-side."""
        global_namespace = "default"
        team_namespace = "team-ml-namespace"

        # Set up global configuration
        config_overrides = {
            ("kubernetes_executor", "namespace"): global_namespace,
        }

        # Set up team-specific config via environment variable
        monkeypatch.setenv("AIRFLOW__ML_TEAM___KUBERNETES_EXECUTOR__NAMESPACE", team_namespace)

        with conf_vars(config_overrides):
            # Create team-specific executor
            team_executor = KubernetesExecutor(team_name="ml_team")

            # Create global executor (no team)
            global_executor = KubernetesExecutor()

            try:
                # Verify team-specific namespace was used
                assert team_executor.kube_config.kube_namespace == team_namespace

                # Verify global namespace was used for global executor
                assert global_executor.kube_config.kube_namespace == global_namespace
            finally:
                team_executor.end()
                global_executor.end()

    def test_kube_config_fallback_to_global_conf(self):
        """Test that KubeConfig falls back to global conf when no executor_conf is provided."""
        from airflow.providers.cncf.kubernetes.kube_config import KubeConfig

        # KubeConfig without executor_conf should fall back to global configuration
        kube_config = KubeConfig()

        # Should still have valid configuration from global defaults
        assert kube_config.kube_namespace is not None
        assert kube_config.airflow_home is not None

    def test_executor_conf_passed_to_kube_config(self):
        """Test that the executor's conf is passed through to KubeConfig."""
        executor = KubernetesExecutor()

        # The executor should pass its conf to KubeConfig
        assert executor.kube_config._conf is executor.conf

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    def test_task_publish_max_retries_uses_team_conf(self, monkeypatch):
        """Test that task_publish_max_retries reads from team-specific conf."""
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__TASK_PUBLISH_MAX_RETRIES", "5")

        executor = KubernetesExecutor(team_name="team_a")

        try:
            assert executor.task_publish_max_retries == 5
        finally:
            executor.end()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    def test_get_pod_namespace_uses_instance_conf(self, monkeypatch):
        """Test that _get_pod_namespace uses self.conf instead of global conf."""
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__NAMESPACE", "team-a-ns")

        executor = KubernetesExecutor(team_name="team_a")

        try:
            mock_ti = mock.MagicMock(
                spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"]
            )
            mock_ti.executor_config = {}

            namespace = executor._get_pod_namespace(mock_ti)

            # Should return the team-specific namespace from the executor's conf
            assert namespace == "team-a-ns"
        finally:
            executor.end()


class _ExecutorWithOwnClients(KubernetesExecutor):
    client_factory = "my_company.build_client"
    async_client_factory = "my_company.build_async_client"


EXECUTOR_CLIENT_FACTORIES = pytest.mark.parametrize(
    ("executor_class", "client_factory", "async_client_factory"),
    [
        pytest.param(KubernetesExecutor, None, None, id="kubernetes-executor"),
        pytest.param(
            _ExecutorWithOwnClients,
            "my_company.build_client",
            "my_company.build_async_client",
            id="subclass-with-own-clients",
        ),
    ],
)


@pytest.mark.skipif(AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed")
class TestClientFactoryCallSites:
    """
    Pin the call sites that must go through the executor's client helpers.

    If any of them calls ``get_kube_client`` directly instead, the factory silently stops applying
    there while every other test stays green. Each site also has to pass its team and the
    executor's own factory, or the client would be built for the wrong team or by the wrong
    factory.
    """

    @EXECUTOR_CLIENT_FACTORIES
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._get_executor_kube_client", spec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_start_uses_executor_client(
        self,
        mock_watcher,
        mock_client,
        mock_get_executor_kube_client,
        executor_class,
        client_factory,
        async_client_factory,
    ):
        executor = executor_class()
        executor.team_name = "team_a"
        executor.job_id = 1
        try:
            executor.start()
            assert executor.kube_scheduler.async_client_factory == async_client_factory
        finally:
            executor.end()

        mock_get_executor_kube_client.assert_called_once_with(
            team_name="team_a", executor_client_factory=client_factory
        )
        assert mock_watcher.call_args.kwargs["client_factory"] == client_factory

    @EXECUTOR_CLIENT_FACTORIES
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._get_executor_kube_client", spec=True)
    def test_get_streaming_task_log_uses_executor_client(
        self, mock_get_executor_kube_client, executor_class, client_factory, async_client_factory
    ):
        ti = mock.MagicMock(
            dag_id="dag",
            task_id="task",
            map_index=-1,
            run_id="run",
            queued_by_job_id=None,
            hostname="",
            executor_config={},
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )
        executor = executor_class()
        executor.team_name = "team_a"

        executor.get_streaming_task_log(ti=ti, try_number=1)

        mock_get_executor_kube_client.assert_called_once_with(
            team_name="team_a", executor_client_factory=client_factory
        )

    @mock.patch.object(KubernetesJobWatcher, "_run", side_effect=RuntimeError("stop"), autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_kube_client",
        autospec=True,
    )
    def test_job_watcher_run_uses_executor_client(self, mock_get_executor_kube_client, mock_run):
        watcher = KubernetesJobWatcher(
            namespace="ns",
            watcher_queue=mock.MagicMock(spec=Queue),
            resource_version="0",
            scheduler_job_id="1",
            kube_config=mock.MagicMock(spec=KubeConfig),
            team_name="team_a",
            client_factory="my_company.build_client",
        )

        with pytest.raises(RuntimeError, match="stop"):
            watcher.run()

        mock_get_executor_kube_client.assert_called_once_with(
            team_name="team_a", executor_client_factory="my_company.build_client"
        )

    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
        autospec=True,
    )
    def test_make_kube_watcher_passes_the_team_to_the_watcher(self, mock_watcher):
        """The watcher runs in its own process, so it only learns its team and factory by being told."""
        mock_watcher.return_value.watcher_queue = mock.MagicMock(spec=Queue)
        scheduler = mock.Mock(
            team_name="team_a",
            scheduler_job_id="1",
            client_factory="my_company.build_client",
            watcher_queue=mock.MagicMock(spec=Queue),
            supports_task_instance_uuid=True,
            spec=[
                "team_name",
                "scheduler_job_id",
                "client_factory",
                "kube_config",
                "watcher_queue",
                "supports_task_instance_uuid",
                "_make_kube_watcher",
            ],
        )

        AirflowKubernetesScheduler._make_kube_watcher(scheduler, "ns")

        assert mock_watcher.call_args.kwargs["team_name"] == "team_a"
        assert mock_watcher.call_args.kwargs["client_factory"] == "my_company.build_client"

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils._get_executor_async_kube_client",
        autospec=True,
    )
    async def test_create_pods_async_uses_executor_client(self, mock_get_executor_async_kube_client):
        scheduler = mock.Mock(
            pod_creation_max_concurrency=1,
            _async_pod_client=None,
            team_name="team_a",
            async_client_factory="my_company.build_async_client",
            spec=[
                "pod_creation_max_concurrency",
                "_async_pod_client",
                "team_name",
                "async_client_factory",
                "kube_config",
            ],
        )
        scheduler.kube_config.kube_client_request_args = {}

        await AirflowKubernetesScheduler._create_pods_async(scheduler, [])

        mock_get_executor_async_kube_client.assert_awaited_once_with(
            team_name="team_a", executor_client_factory="my_company.build_async_client"
        )


@pytest.mark.skipif(AirflowKubernetesScheduler is None, reason="kubernetes python package is not installed")
class TestAsyncClientFactoryValidation:
    @pytest.mark.parametrize(
        ("async_pod_creation", "async_client_factory", "expect_raise"),
        [
            pytest.param("True", "", True, id="async-without-async-factory"),
            pytest.param("False", "", False, id="sync-only"),
            pytest.param("True", "my_company.build_async_client", False, id="async-with-both-factories"),
        ],
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._get_executor_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.multiprocessing.Manager",
        autospec=True,
    )
    def test_start_requires_async_client_factory(
        self,
        mock_manager,
        mock_scheduler,
        mock_get_executor_kube_client,
        async_pod_creation,
        async_client_factory,
        expect_raise,
    ):
        config = {
            ("kubernetes_executor", "async_pod_creation"): async_pod_creation,
            ("kubernetes_executor", "client_factory"): "my_company.build_client",
            ("kubernetes_executor", "async_client_factory"): async_client_factory,
        }
        with conf_vars(config):
            executor = KubernetesExecutor()
            executor.job_id = 1
            if expect_raise:
                with pytest.raises(AirflowConfigException, match="async_client_factory is required"):
                    executor.start()
                mock_get_executor_kube_client.assert_not_called()
            else:
                executor.start()
                mock_get_executor_kube_client.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._get_executor_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.multiprocessing.Manager",
        autospec=True,
    )
    def test_start_requires_async_client_factory_for_team(
        self, mock_manager, mock_scheduler, mock_get_executor_kube_client, monkeypatch
    ):
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__ASYNC_POD_CREATION", "True")
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__CLIENT_FACTORY", "my_company.build_client")

        executor = KubernetesExecutor(team_name="team_a")
        executor.job_id = 1
        with pytest.raises(AirflowConfigException, match="async_client_factory is required"):
            executor.start()
        mock_get_executor_kube_client.assert_not_called()

    @pytest.mark.parametrize(
        ("async_client_factory", "expect_raise"),
        [
            pytest.param(None, True, id="subclass-without-async-factory"),
            pytest.param("my_company.build_async_client", False, id="subclass-with-both-factories"),
        ],
    )
    @conf_vars(
        {
            ("kubernetes_executor", "async_pod_creation"): "True",
            ("kubernetes_executor", "client_factory"): "my_company.build_config_client",
        }
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._get_executor_kube_client", spec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.multiprocessing.Manager",
        autospec=True,
    )
    def test_start_checks_the_subclass_factories_not_the_config(
        self, mock_manager, mock_scheduler, mock_get_executor_kube_client, async_client_factory, expect_raise
    ):
        """A subclass's own factories replace the config ones, so its pair is what has to be complete."""
        executor_class = type(
            "ExecutorWithOwnClients",
            (KubernetesExecutor,),
            {"client_factory": "my_company.build_client", "async_client_factory": async_client_factory},
        )
        executor = executor_class()
        executor.job_id = 1
        if expect_raise:
            with pytest.raises(
                AirflowConfigException, match="sets client_factory but not async_client_factory"
            ):
                executor.start()
        else:
            executor.start()
            mock_get_executor_kube_client.assert_called_once()


@pytest.fixture
def kubernetes_scheduler_factory(mocker):
    mocker.patch("multiprocessing.Manager", autospec=True)
    mocker.patch.object(AirflowKubernetesScheduler, "_make_kube_watchers", autospec=True, return_value={})

    def make_scheduler(*, supports_task_instance_uuid=None):
        executor = KubernetesExecutor()
        if supports_task_instance_uuid is None:
            supports_task_instance_uuid = executor.supports_task_instance_uuid
        return AirflowKubernetesScheduler(
            kube_config=executor.kube_config,
            result_queue=Queue(),
            kube_client=mocker.create_autospec(CoreV1Api, instance=True),
            scheduler_job_id="5",
            supports_task_instance_uuid=supports_task_instance_uuid,
        )

    return make_scheduler


@pytest.fixture
def uuid_workload():
    return ExecuteTask(
        ti=WorkloadTaskInstance(
            id=uuid4(),
            dag_version_id=uuid4(),
            dag_id="uuid_dag",
            task_id="task",
            run_id="run",
            try_number=1,
            map_index=-1,
            pool_slots=1,
            priority_weight=1,
            queue="default",
        ),
        dag_rel_path="dag.py",
        bundle_info=BundleInfo(name="bundle"),
        token="",
        log_path=None,
    )


@pytest.fixture
def callback_workload():
    return ExecuteCallback(
        callback=CallbackDTO(
            id=CALLBACK_ID,
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "my_dag.deadline_alert", "kwargs": {}},
        ),
        dag_rel_path="my_dag.py",
        bundle_info=BundleInfo(name="default", version="1"),
        token="test_token",
        log_path=f"executor_callbacks/my_dag/run_id_1/{CALLBACK_ID}",
    )


@pytest.fixture
def connection_test_workload():
    # Imported here because pytest would collect a module-level ``TestConnection`` as a test class.
    from airflow.executors.workloads import TestConnection

    return TestConnection(
        connection_test_id=CONNECTION_TEST_ID,
        connection_id="test_conn",
        timeout=60,
        queue="ct-queue",
        token="test_token",
    )


if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid


@pytest.mark.skipif(not hasattr(BaseExecutor, "get_task_key"), reason="Requires executor UUID support")
class TestKubernetesExecutorUuid:
    def test_submission_keeps_distinct_uuids_with_identical_coordinates(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.task_queue = Queue()
        executor.scheduler_job_id = "5"
        mocker.patch.object(executor, "_coordinator_extra", autospec=True, return_value=None)
        second = uuid_workload.model_copy(update={"ti": uuid_workload.ti.model_copy(update={"id": uuid4()})})
        executor.queue_workload(uuid_workload, session=None)
        executor.queue_workload(second, session=None)

        executor._process_workloads([uuid_workload, second])

        jobs = [executor.task_queue.get_nowait(), executor.task_queue.get_nowait()]
        assert [job.key for job in jobs] == [
            TaskInstanceUuid(uuid_workload.ti.id),
            TaskInstanceUuid(second.ti.id),
        ]
        assert executor.running == {TaskInstanceUuid(uuid_workload.ti.id), TaskInstanceUuid(second.ti.id)}
        assert executor.get_event_buffer() == {
            TaskInstanceUuid(uuid_workload.ti.id): (State.QUEUED, "5"),
            TaskInstanceUuid(second.ti.id): (State.QUEUED, "5"),
        }

    @pytest.mark.parametrize("state", [State.FAILED, None, ADOPTED])
    def test_watcher_result_preserves_uuid_annotation(
        self, uuid_workload, state, kubernetes_scheduler_factory
    ):
        scheduler = kubernetes_scheduler_factory()
        annotations = {
            "dag_id": "uuid_dag",
            "task_id": "task",
            "run_id": "run",
            "try_number": "1",
            "task_instance_id": str(uuid_workload.ti.id),
        }

        scheduler.process_watcher_task(KubernetesWatch("pod", "ns", state, annotations, "1", None))

        result = scheduler.result_queue.get_nowait()
        assert result.key == TaskInstanceUuid(uuid_workload.ti.id)
        assert result.state == state

    @pytest.mark.parametrize("annotated", [False, True])
    def test_adoption_uses_pod_identity_and_patches_uuid(self, uuid_workload, mocker, annotated):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        annotations = {
            "dag_id": "uuid_dag",
            "task_id": "task",
            "run_id": "run",
            "try_number": "1",
        }
        if annotated:
            annotations["task_instance_id"] = str(uuid_workload.ti.id)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="old-pod", namespace="ns", annotations=annotations),
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(name="base", args=pod_generator.workload_to_command_args(uuid_workload))
                ]
            ),
        )
        kube_client = mocker.create_autospec(CoreV1Api)
        kube_client.read_namespaced_pod.return_value = pod
        candidates = {uuid_workload.ti.key: uuid_workload.ti}

        metadata = k8s.V1Pod(metadata=pod.metadata)
        executor.adopt_launched_task(kube_client, metadata, candidates)

        if annotated:
            kube_client.read_namespaced_pod.assert_not_called()
        else:
            kube_client.read_namespaced_pod.assert_called_once_with(name="old-pod", namespace="ns")
        assert executor.running == {TaskInstanceUuid(uuid_workload.ti.id)}
        assert candidates == {}
        patch = kube_client.patch_namespaced_pod.call_args.kwargs["body"]
        assert patch["metadata"]["annotations"]["task_instance_id"] == str(uuid_workload.ti.id)

    @pytest.mark.parametrize("identity", ["valid", "missing", "malformed"])
    def test_adoption_reads_identity_from_dynamic_list_item(self, uuid_workload, mocker, identity):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        annotations = {"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"}
        if identity != "missing":
            annotations["task_instance_id"] = str(uuid_workload.ti.id) if identity == "valid" else "invalid"
        pod = ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [{"metadata": {"name": "old-pod", "namespace": "ns", "annotations": annotations}}],
            },
        ).items[0]
        kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        kube_client.read_namespaced_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="old-pod", namespace="ns"),
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(name="base", args=pod_generator.workload_to_command_args(uuid_workload))
                ]
            ),
        )
        candidates = {uuid_workload.ti.key: uuid_workload.ti}

        executor.adopt_launched_task(kube_client, pod, candidates)

        if identity == "missing":
            kube_client.read_namespaced_pod.assert_called_once_with(name="old-pod", namespace="ns")
        else:
            kube_client.read_namespaced_pod.assert_not_called()
        if identity == "malformed":
            assert candidates == {uuid_workload.ti.key: uuid_workload.ti}
            assert not executor.running
            kube_client.patch_namespaced_pod.assert_not_called()
        else:
            assert candidates == {}
            assert executor.running == {executor.get_task_key(uuid_workload.ti)}
            kube_client.patch_namespaced_pod.assert_called_once()

    @pytest.mark.parametrize("status", [429, 503])
    def test_adoption_continues_after_candidate_pod_get_failure(self, uuid_workload, mocker, status):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        first = uuid_workload.ti.model_copy(update={"queued_by_job_id": 4})
        second = first.model_copy(update={"id": uuid4(), "task_id": "second"})
        pods = ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [
                    {
                        "metadata": {
                            "name": ti.task_id,
                            "namespace": "ns",
                            "annotations": {
                                "dag_id": ti.dag_id,
                                "task_id": ti.task_id,
                                "run_id": ti.run_id,
                                "try_number": str(ti.try_number),
                            },
                        }
                    }
                    for ti in (first, second)
                ],
            },
        ).items
        executor.kube_client.read_namespaced_pod.side_effect = [
            ApiException(status=status),
            k8s.V1Pod(metadata=k8s.V1ObjectMeta(annotations={"task_instance_id": str(second.id)})),
        ]
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=pods)
        mocker.patch.object(executor, "_adopt_completed_pods", autospec=True)

        not_adopted = executor.try_adopt_task_instances([first, second])

        assert not_adopted == [first]
        assert executor.running == {executor.get_task_key(second)}
        assert executor.kube_client.read_namespaced_pod.call_args_list == [
            mock.call(name="task", namespace="ns"),
            mock.call(name="second", namespace="ns"),
        ]
        executor.kube_client.patch_namespaced_pod.assert_called_once_with(
            name="second",
            namespace="ns",
            body={
                "metadata": {
                    "labels": {"airflow-worker": "5"},
                    "annotations": {"task_instance_id": str(second.id)},
                }
            },
        )

    @pytest.mark.parametrize("status", [429, 503])
    def test_revoke_continues_after_candidate_pod_get_failure(self, uuid_workload, mocker, status):
        executor = KubernetesExecutor()
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        pods = ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [
                    {"metadata": {"name": name, "namespace": "ns", "annotations": {}}}
                    for name in ("unavailable", "matching")
                ],
            },
        ).items
        executor.kube_client.read_namespaced_pod.side_effect = [
            ApiException(status=status),
            k8s.V1Pod(metadata=k8s.V1ObjectMeta(annotations={"task_instance_id": str(uuid_workload.ti.id)})),
        ]
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=pods)

        executor.revoke_task(ti=uuid_workload.ti)

        assert executor.kube_client.read_namespaced_pod.call_args_list == [
            mock.call(name="unavailable", namespace="ns"),
            mock.call(name="matching", namespace="ns"),
        ]
        executor.kube_scheduler.patch_pod_revoked.assert_called_once_with(pod_name="matching", namespace="ns")
        executor.kube_scheduler.delete_pod.assert_called_once_with(pod_name="matching", namespace="ns")

    def test_adoption_does_not_bind_old_pod_to_successor(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        old_id = uuid_workload.ti.id
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="old-pod",
                namespace="ns",
                annotations={
                    "dag_id": "uuid_dag",
                    "task_id": "task",
                    "run_id": "run",
                    "try_number": "1",
                    "task_instance_id": str(old_id),
                },
            ),
        )
        successor = uuid_workload.ti.model_copy(update={"id": uuid4()})
        candidates = {successor.key: successor}
        kube_client = mocker.create_autospec(CoreV1Api)
        kube_client.read_namespaced_pod.return_value = pod

        executor.adopt_launched_task(kube_client, pod, candidates)

        assert candidates == {successor.key: successor}
        assert not executor.running
        kube_client.patch_namespaced_pod.assert_not_called()

    def test_pod_request_carries_uuid_independently_of_coordinates(
        self, uuid_workload, mocker, kubernetes_scheduler_factory
    ):
        scheduler = kubernetes_scheduler_factory()
        assert scheduler.supports_task_instance_uuid is KubernetesExecutor.supports_task_instance_uuid
        base = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="template", annotations={"task_instance_id": str(uuid4())}),
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="base", image="airflow")]),
        )
        mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.get_base_pod_from_template",
            autospec=True,
            return_value=base,
        )

        pod = scheduler._build_pod_request(
            KubernetesJob(TaskInstanceUuid(uuid_workload.ti.id), [uuid_workload], None, None)
        )

        assert pod.metadata.annotations["task_instance_id"] == str(uuid_workload.ti.id)
        assert pod.metadata.labels[TASK_INSTANCE_ID_LABEL] == str(uuid_workload.ti.id)
        assert pod.metadata.annotations["dag_id"] == "uuid_dag"
        assert pod.metadata.annotations["try_number"] == "1"

    def test_stale_pod_result_does_not_remove_successor(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        successor_id = TaskInstanceUuid(uuid4())
        executor.running.add(successor_id)

        executor._change_state(
            KubernetesResults(
                TaskInstanceUuid(uuid_workload.ti.id), State.FAILED, "old-pod", "ns", "1", None
            ),
            session=mocker.create_autospec(Session, instance=True),
        )

        assert executor.running == {successor_id}
        assert executor.event_buffer == {}

    def test_state_lookup_queries_exact_uuid(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        session = mocker.create_autospec(Session, instance=True)
        session.scalar.return_value = State.RESTARTING

        state = executor._get_task_instance_state(TaskInstanceUuid(uuid_workload.ti.id), session=session)

        statement = session.scalar.call_args.args[0]
        assert statement.compile().params == {"id_1": uuid_workload.ti.id}
        assert state == State.RESTARTING

    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
    def test_get_streaming_task_log_selects_pod_by_attempt_uuid_label(self, mock_get_kube_client):
        ti_id = uuid4()
        mock_kube_client = mock_get_kube_client.return_value
        mock_kube_client.list_namespaced_pod.return_value.items = [
            k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="current"))
        ]
        mock_kube_client.read_namespaced_pod_log.return_value = [b"a_"]
        ti = mock.MagicMock(
            id=ti_id,
            try_number=2,
            dag_id="test_k8s_log_dag",
            task_id="test_task",
            map_index=-1,
            run_id="test_run",
            queued_by_job_id=None,
            hostname="",
            executor_config={},
            spec=["queued_by_job_id", "external_executor_id", "key", "dag_id", "task_id", "id"],
        )

        messages, _ = KubernetesExecutor().get_streaming_task_log(ti=ti, try_number=2)

        assert messages[-1] == "Found logs through kube API"
        label_selector = mock_kube_client.list_namespaced_pod.call_args.kwargs["label_selector"]
        assert f"{TASK_INSTANCE_ID_LABEL}={ti_id}" in label_selector.split(",")
        assert mock_kube_client.read_namespaced_pod_log.call_args.kwargs["name"] == "current"

    def test_revoke_selects_uuid_among_pods_with_reused_coordinates(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        successor_id = TaskInstanceUuid(uuid4())
        executor.running.update([TaskInstanceUuid(uuid_workload.ti.id), successor_id])
        pods = [
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name=name,
                    namespace="ns",
                    annotations={"task_instance_id": str(task_id)},
                )
            )
            for name, task_id in [("old", TaskInstanceUuid(uuid_workload.ti.id)), ("new", successor_id)]
        ]
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=pods)

        executor.revoke_task(ti=uuid_workload.ti)

        assert executor.running == {successor_id}
        executor.kube_scheduler.delete_pod.assert_called_once_with(pod_name="old", namespace="ns")

    @pytest.mark.parametrize("identity", [None, "invalid"])
    def test_adoption_rejects_pods_without_immutable_identity(self, uuid_workload, mocker, identity):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        annotations = {"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"}
        if identity is not None:
            annotations["task_instance_id"] = identity
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="old", namespace="ns", annotations=annotations))
        candidates = {uuid_workload.ti.key: uuid_workload.ti}
        kube_client = mocker.create_autospec(CoreV1Api)
        kube_client.read_namespaced_pod.return_value = pod

        executor.adopt_launched_task(kube_client, pod, candidates)

        assert candidates == {uuid_workload.ti.key: uuid_workload.ti}
        assert not executor.running
        kube_client.patch_namespaced_pod.assert_not_called()

    @pytest.mark.parametrize("command_length", [0, 3, 4, 5])
    @pytest.mark.parametrize("pod_state", ["Failed", "Succeeded"])
    def test_watcher_recovers_pre_upgrade_uuid_from_pod_command(
        self, uuid_workload, mocker, kubernetes_scheduler_factory, command_length, pod_state
    ):
        executor = KubernetesExecutor()
        watcher = KubernetesJobWatcher("ns", Queue(), "0", "5", executor.kube_config, True)
        command = pod_generator.workload_to_command_args(uuid_workload)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="old",
                namespace="ns",
                resource_version="1",
                labels={},
                annotations={"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"},
            ),
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base", command=command[:command_length], args=command[command_length:]
                    )
                ]
            ),
            status=k8s.V1PodStatus(phase=pod_state),
        )
        mocker.patch.object(
            watcher, "_pod_events", autospec=True, return_value=[{"type": "MODIFIED", "object": pod}]
        )
        scheduler = kubernetes_scheduler_factory()

        watcher._run(mocker.create_autospec(CoreV1Api), "0", "5", executor.kube_config)
        scheduler.process_watcher_task(watcher.watcher_queue.get_nowait())

        assert scheduler.result_queue.get_nowait().key == TaskInstanceUuid(uuid_workload.ti.id)

    @pytest.mark.parametrize("command_length", [0, 3, 4, 5])
    @pytest.mark.parametrize("matching_identity", [False, True])
    def test_adoption_recovers_and_persists_pre_upgrade_uuid(
        self, uuid_workload, mocker, command_length, matching_identity
    ):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        client = mocker.create_autospec(CoreV1Api, instance=True)
        workload = (
            uuid_workload
            if matching_identity
            else uuid_workload.model_copy(update={"ti": uuid_workload.ti.model_copy(update={"id": uuid4()})})
        )
        command = pod_generator.workload_to_command_args(workload)
        metadata = k8s.V1ObjectMeta(
            name="old",
            namespace="ns",
            annotations={"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"},
        )
        pod = k8s.V1Pod(metadata=metadata)
        client.read_namespaced_pod.return_value = k8s.V1Pod(
            metadata=metadata,
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base", command=command[:command_length], args=command[command_length:]
                    )
                ]
            ),
        )
        candidates = {uuid_workload.ti.key: uuid_workload.ti}

        executor.adopt_launched_task(client, pod, candidates)

        client.read_namespaced_pod.assert_called_once_with(name="old", namespace="ns")
        if matching_identity:
            client.patch_namespaced_pod.assert_called_once_with(
                name="old",
                namespace="ns",
                body={
                    "metadata": {
                        "labels": {"airflow-worker": "5"},
                        "annotations": {"task_instance_id": str(uuid_workload.ti.id)},
                    }
                },
            )
            assert not candidates
            assert executor.running == {TaskInstanceUuid(uuid_workload.ti.id)}
        else:
            client.patch_namespaced_pod.assert_not_called()
            assert candidates == {uuid_workload.ti.key: uuid_workload.ti}
            assert not executor.running

    def test_watcher_ignores_uuid_annotation_in_coordinate_mode(
        self, uuid_workload, kubernetes_scheduler_factory
    ):
        scheduler = kubernetes_scheduler_factory(supports_task_instance_uuid=False)
        annotations = {
            "dag_id": "uuid_dag",
            "task_id": "task",
            "run_id": "run",
            "try_number": "1",
            "task_instance_id": str(uuid_workload.ti.id),
        }

        scheduler.process_watcher_task(KubernetesWatch("pod", "ns", State.FAILED, annotations, "1", None))

        assert scheduler.result_queue.get_nowait().key == uuid_workload.ti.key

    def test_watcher_discards_malformed_uuid_annotation(self, kubernetes_scheduler_factory):
        scheduler = kubernetes_scheduler_factory()
        annotations = {
            "dag_id": "uuid_dag",
            "task_id": "task",
            "run_id": "run",
            "try_number": "1",
            "task_instance_id": "invalid",
        }

        scheduler.process_watcher_task(KubernetesWatch("pod", "ns", State.FAILED, annotations, "1", None))

        assert scheduler.result_queue.empty()

    @pytest.mark.parametrize("pod_state", [None, State.FAILED, ADOPTED, State.RUNNING])
    def test_current_uuid_result_leaves_other_attempt_running(self, uuid_workload, mocker, pod_state):
        executor = KubernetesExecutor()
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        successor_id = TaskInstanceUuid(uuid4())
        executor.running.update([TaskInstanceUuid(uuid_workload.ti.id), successor_id])
        session = mocker.create_autospec(Session, instance=True)
        session.scalar.return_value = State.SUCCESS

        executor._change_state(
            KubernetesResults(TaskInstanceUuid(uuid_workload.ti.id), pod_state, "pod", "ns", "1", None),
            session=session,
        )

        assert successor_id in executor.running
        if pod_state == ADOPTED:
            assert executor.event_buffer == {}
        else:
            expected_state = State.SUCCESS if pod_state is None else pod_state
            assert executor.event_buffer == {TaskInstanceUuid(uuid_workload.ti.id): (expected_state, None)}
        assert (TaskInstanceUuid(uuid_workload.ti.id) in executor.running) == (pod_state == State.RUNNING)
        if pod_state is not None:
            session.scalar.assert_not_called()

    def test_unidentified_coordinate_result_never_queries_current_task(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        executor.running.add(TaskInstanceUuid(uuid_workload.ti.id))
        session = mocker.create_autospec(Session, instance=True)

        executor._change_state(
            KubernetesResults(uuid_workload.ti.key, None, "pod", "ns", "1", None),
            session=session,
        )

        assert executor.running == {TaskInstanceUuid(uuid_workload.ti.id)}
        assert executor.event_buffer == {}
        session.scalar.assert_not_called()

    @pytest.mark.parametrize("status", [404, 403, 500])
    @pytest.mark.parametrize("operation", ["adopt", "revoke"])
    def test_metadata_pod_get_failure_declines_only_that_pod(self, uuid_workload, mocker, status, operation):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        executor.kube_client.read_namespaced_pod.side_effect = ApiException(status=status)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="old",
                namespace="ns",
                annotations={"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"},
            )
        )
        candidates = {uuid_workload.ti.key: uuid_workload.ti}
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[pod])

        def act():
            if operation == "adopt":
                executor.adopt_launched_task(executor.kube_client, pod, candidates)
            else:
                executor.revoke_task(ti=uuid_workload.ti)

        act()
        assert candidates == {uuid_workload.ti.key: uuid_workload.ti}
        executor.kube_client.patch_namespaced_pod.assert_not_called()
        executor.kube_scheduler.delete_pod.assert_not_called()

    @pytest.mark.parametrize("operation", ["adopt", "revoke"])
    def test_metadata_pod_get_propagates_unexpected_failure(self, uuid_workload, mocker, operation):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_client.read_namespaced_pod.side_effect = RuntimeError("unexpected failure")
        pod = ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [
                    {
                        "metadata": {
                            "name": "old",
                            "namespace": "ns",
                            "annotations": {
                                "dag_id": "uuid_dag",
                                "task_id": "task",
                                "run_id": "run",
                                "try_number": "1",
                            },
                        }
                    }
                ],
            },
        ).items[0]
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[pod])

        def act():
            if operation == "adopt":
                executor.adopt_launched_task(
                    executor.kube_client, pod, {uuid_workload.ti.key: uuid_workload.ti}
                )
            else:
                executor.revoke_task(ti=uuid_workload.ti)

        with pytest.raises(RuntimeError, match="unexpected failure"):
            act()

    def test_adoption_filters_coordinates_before_reading_full_pod(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        client = mocker.create_autospec(CoreV1Api, instance=True)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="unrelated",
                namespace="ns",
                annotations={"dag_id": "other", "task_id": "task", "run_id": "run", "try_number": "1"},
            )
        )

        executor.adopt_launched_task(client, pod, {uuid_workload.ti.key: uuid_workload.ti})

        client.read_namespaced_pod.assert_not_called()
        client.patch_namespaced_pod.assert_not_called()

    @pytest.mark.parametrize("identity", ["invalid", "mismatch"])
    def test_revoke_rejects_bad_annotation_without_reading_pod(self, uuid_workload, mocker, identity):
        executor = KubernetesExecutor()
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="old",
                namespace="ns",
                annotations={"task_instance_id": str(uuid4()) if identity == "mismatch" else identity},
            )
        )
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[pod])

        executor.revoke_task(ti=uuid_workload.ti)

        executor.kube_client.read_namespaced_pod.assert_not_called()
        executor.kube_scheduler.delete_pod.assert_not_called()

    def test_revoke_recovers_workload_identity_and_preserves_get_options(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.kube_config.kube_client_request_args = {"_request_timeout": (3, 9)}
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        metadata = k8s.V1ObjectMeta(name="old", namespace="ns", annotations={})
        executor.kube_client.read_namespaced_pod.return_value = k8s.V1Pod(
            metadata=metadata,
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(name="base", args=pod_generator.workload_to_command_args(uuid_workload))
                ]
            ),
        )
        mocker.patch.object(
            executor, "_list_pods", autospec=True, return_value=[k8s.V1Pod(metadata=metadata)]
        )

        executor.revoke_task(ti=uuid_workload.ti)

        executor.kube_client.read_namespaced_pod.assert_called_once_with(
            name="old", namespace="ns", _request_timeout=(3, 9)
        )
        executor.kube_scheduler.patch_pod_revoked.assert_called_once_with(pod_name="old", namespace="ns")
        executor.kube_scheduler.delete_pod.assert_called_once_with(pod_name="old", namespace="ns")

    def test_list_pods_preserves_configured_request_options(self, mocker):
        executor = KubernetesExecutor()
        executor.kube_client = mocker.create_autospec(CoreV1Api, instance=True)
        executor.kube_client.api_client = mocker.create_autospec(ApiClient, instance=True)
        executor.kube_config.kube_client_request_args = {"_request_timeout": (3, 9)}
        dynamic = mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.DynamicClient", autospec=True
        ).return_value
        dynamic.get.return_value.items = []

        assert executor._list_pods({"label_selector": "airflow-worker=5"}) == []

        assert dynamic.get.call_args.kwargs["_request_timeout"] == (3, 9)
        assert dynamic.get.call_args.kwargs["label_selector"] == "airflow-worker=5"
        assert "PartialObjectMetadataList" in dynamic.get.call_args.kwargs["header_params"]["Accept"]

    def test_retrying_adoption_does_not_flush_already_running_uuid(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        ti = uuid_workload.ti.model_copy(update={"queued_by_job_id": 4})
        executor.running.add(executor.get_task_key(ti))
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[])
        mocker.patch.object(executor, "_adopt_completed_pods", autospec=True)

        assert executor.try_adopt_task_instances([ti]) == []

    @pytest.mark.parametrize("annotated", [False, True])
    def test_completed_pod_adoption_cleans_pod_without_task_event(self, uuid_workload, mocker, annotated):
        executor = KubernetesExecutor()
        executor.scheduler_job_id = "5"
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        executor.kube_config.delete_worker_pods = True
        client = mocker.create_autospec(CoreV1Api, instance=True)
        annotations = {"dag_id": "uuid_dag", "task_id": "task", "run_id": "run", "try_number": "1"}
        if annotated:
            annotations["task_instance_id"] = str(uuid_workload.ti.id)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="done", namespace="ns", annotations=annotations, resource_version="1"
            )
        )
        mocker.patch.object(executor, "_alive_other_scheduler_job_ids", autospec=True, return_value=set())
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[pod])
        session = mocker.create_autospec(Session, instance=True)

        executor._adopt_completed_pods(client)
        result = executor.completed[("ns", "done")]
        executor._change_state(result, session=session)

        assert result.key == (executor.get_task_key(uuid_workload.ti) if annotated else uuid_workload.ti.key)
        executor.kube_scheduler.delete_pod.assert_called_once_with(pod_name="done", namespace="ns")
        assert executor.event_buffer == {}
        session.scalar.assert_not_called()
        client.read_namespaced_pod.assert_not_called()

    def test_revoke_task_discards_uuid_and_preserves_other_attempt(self, uuid_workload, mocker):
        executor = KubernetesExecutor()
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        key = executor.get_task_key(uuid_workload.ti)
        successor = TaskInstanceUuid(uuid4())
        executor.running.update([key, successor])
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[])

        executor.revoke_task(ti=uuid_workload.ti)

        assert executor.running == {successor}

    @pytest.mark.parametrize("native", [False, True])
    def test_executor_start_passes_selected_identity_mode_to_scheduler(self, mocker, monkeypatch, native):
        monkeypatch.setattr(KubernetesExecutor, "supports_task_instance_uuid", native)
        executor = KubernetesExecutor()
        executor.job_id = 5
        mocker.patch("multiprocessing.Manager", autospec=True)
        mocker.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)
        scheduler = mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler",
            autospec=True,
        )

        executor.start()

        assert scheduler.call_args.kwargs["supports_task_instance_uuid"] is native

    @pytest.mark.parametrize("native", [False, True])
    def test_scheduler_passes_selected_identity_mode_to_watcher(
        self, mocker, native, kubernetes_scheduler_factory
    ):
        scheduler = kubernetes_scheduler_factory(supports_task_instance_uuid=native)
        watcher = mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
            autospec=True,
        )

        scheduler._make_kube_watcher("ns")

        assert watcher.call_args.kwargs["supports_task_instance_uuid"] is native
        watcher.return_value.start.assert_called_once_with()


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="ExecuteCallback requires Airflow 3.3+")
class TestKubernetesExecutorCallbacks:
    @pytest.fixture(autouse=True)
    def _setup(self, mocker):
        self.key = CallbackKey(id=CALLBACK_ID)
        mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
            autospec=True,
        )
        mocker.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)

    @staticmethod
    def _get_queued_callbacks(executor):
        if AIRFLOW_V_3_4_PLUS:
            return executor.executor_queues[WorkloadType.EXECUTE_CALLBACK]
        return executor.queued_callbacks

    @pytest.fixture
    def executor(self, mocker):
        executor = KubernetesExecutor()
        executor.task_queue = Queue()
        executor.scheduler_job_id = "5"
        mocker.patch.object(executor, "_coordinator_extra", autospec=True, return_value=None)
        return executor

    @pytest.fixture
    def started_executor(self):
        executor = KubernetesExecutor()
        executor.start()
        yield executor
        executor.end()

    @pytest.fixture
    def listed_callback_pod(self):
        """A callback pod in the shape ``_list_pods`` returns: a dynamic-client item, not a ``V1Pod``."""
        return ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [
                    {
                        "metadata": {
                            "name": "callback-pod",
                            "namespace": "default",
                            "annotations": {"callback_id": CALLBACK_ID},
                            "resourceVersion": "42",
                        }
                    }
                ],
            },
        ).items[0]

    def test_supports_callbacks(self, executor):
        assert executor.supports_callbacks is True

    def test_process_workloads_submits_callback(self, executor, callback_workload):
        executor.queue_workload(callback_workload, session=None)

        assert self.key in self._get_queued_callbacks(executor)

        executor._process_workloads([callback_workload])

        job = executor.task_queue.get_nowait()
        assert job.key == self.key
        assert job.command == [callback_workload]
        assert self.key not in self._get_queued_callbacks(executor)
        assert self.key in executor.running
        assert self.key not in executor.pod_launch_attempts
        assert self.key not in executor.event_buffer

    def test_process_workloads_submits_task_and_callback(self, executor, callback_workload, uuid_workload):
        executor.queue_workload(uuid_workload, session=None)
        executor.queue_workload(callback_workload, session=None)

        executor._process_workloads([uuid_workload, callback_workload])

        keys = [executor.task_queue.get_nowait().key for _ in range(2)]
        task_key = executor.get_task_key(uuid_workload.ti) if executor.supports_task_instance_uuid else None

        assert self.key in keys
        assert len(keys) == 2
        assert task_key is None or task_key in keys
        assert task_key is None or task_key in executor.pod_launch_attempts

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("state", "expected", "pod_deleted"),
        [
            pytest.param(None, "success", True, id="pod-succeeded"),
            pytest.param("success", "success", True, id="explicit-success"),
            pytest.param("failed", "failed", False, id="failed"),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_change_state(self, mock_delete_pod, started_executor, state, expected, pod_deleted):
        started_executor.running = {self.key}
        results = KubernetesResults(
            self.key, state and CallbackState(state), "pod_name", "default", "rv", None
        )

        started_executor._change_state(results)

        assert started_executor.event_buffer[self.key][0] == CallbackState(expected)
        assert self.key not in started_executor.running
        assert mock_delete_pod.called is pod_deleted

    @pytest.mark.db_test
    def test_change_state_failed_callback_is_not_requeued(self, started_executor, mocker):
        started_executor.pod_launch_failure_max_retries = -1
        started_executor.running = {self.key}
        details = {"container_reason": "ContainerCannotRun"}
        results = KubernetesResults(self.key, CallbackState.FAILED, "pod_name", "default", "rv", details)

        mock_put = mocker.patch.object(started_executor.task_queue, "put", autospec=True)
        started_executor._change_state(results)

        mock_put.assert_not_called()
        assert started_executor.event_buffer[self.key][0] == CallbackState.FAILED

    @pytest.mark.db_test
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.patch_pod_executor_done",
        autospec=True,
    )
    def test_change_state_keeps_pod_when_not_deleting(self, mock_patch, started_executor):
        started_executor.kube_config.delete_worker_pods = False
        started_executor.running = {self.key}
        results = KubernetesResults(self.key, CallbackState.SUCCESS, "pod_name", "default", "rv", None)

        started_executor._change_state(results)

        mock_patch.assert_called_once_with(mock.ANY, pod_name="pod_name", namespace="default")

    def test_callback_pods_are_not_adopted(self, executor, listed_callback_pod, mocker):
        kube_client = mocker.create_autospec(CoreV1Api, instance=True)

        executor.adopt_launched_task(kube_client, listed_callback_pod, {})

        kube_client.patch_namespaced_pod.assert_not_called()
        assert not executor.running

    @pytest.mark.db_test
    def test_completed_callback_pods_are_reported_and_cleaned_up(self, executor, listed_callback_pod, mocker):
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[listed_callback_pod])
        mocker.patch.object(executor, "_alive_other_scheduler_job_ids", autospec=True, return_value=set())
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)

        executor._adopt_completed_pods(mocker.create_autospec(CoreV1Api, instance=True))
        result = executor.completed[("default", "callback-pod")]
        executor._change_state(result)

        assert result.key == self.key
        assert executor.event_buffer[self.key][0] == CallbackState.SUCCESS
        assert not executor.running
        executor.kube_scheduler.delete_pod.assert_called_once_with(
            pod_name="callback-pod", namespace="default"
        )


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="ExecuteCallback requires Airflow 3.3+")
class TestKubernetesCallbackPods:
    @pytest.fixture
    def key(self):
        return CallbackKey(id=CALLBACK_ID)

    @pytest.fixture
    def kube_config(self):
        # Attributes KubeConfig sets in __init__, with their defaults, are not on the class the spec reads.
        return mock.MagicMock(
            spec=KubeConfig, worker_pod_pending_fatal_container_state_reasons=[], kube_client_request_args={}
        )

    @pytest.mark.parametrize(
        ("job_image", "config_image", "expected_image"),
        [
            pytest.param(None, None, "busybox", id="template-image"),
            pytest.param(None, "configured-image", "configured-image", id="configured-image"),
            pytest.param("coordinator-image", "configured-image", "coordinator-image", id="job-image"),
        ],
    )
    def test_build_pod_request(
        self,
        kubernetes_scheduler_factory,
        callback_workload,
        key,
        data_file,
        job_image,
        config_image,
        expected_image,
    ):
        scheduler = kubernetes_scheduler_factory()
        scheduler.kube_config.kube_image = config_image
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        job = KubernetesJob(key, [callback_workload], None, template_file, job_image)

        pod = scheduler._build_pod_request(job)

        assert pod.metadata.annotations == {"callback_id": CALLBACK_ID}
        assert pod.metadata.labels["airflow-workload-type"] == "callback"
        assert pod.metadata.name.startswith("callback-")
        assert pod.spec.containers[0].image == expected_image
        assert pod.spec.containers[0].args == pod_generator.workload_to_command_args(callback_workload)

    def test_process_watcher_task(self, kubernetes_scheduler_factory, key):
        scheduler = kubernetes_scheduler_factory()
        watch = KubernetesWatch("pod", "default", None, {"callback_id": CALLBACK_ID}, "1", None)

        scheduler.process_watcher_task(watch)

        result = scheduler.result_queue.get_nowait()
        assert result.key == key
        assert result.state is None

    @pytest.mark.parametrize(
        ("phase", "reason", "event_type", "deletion_timestamp"),
        [
            pytest.param("Failed", None, "MODIFIED", None, id="failed"),
            pytest.param("Pending", "ProviderFailed", "MODIFIED", None, id="provider-failed"),
            pytest.param("Running", None, "DELETED", datetime(2026, 1, 1), id="deleted-while-running"),
        ],
    )
    def test_watcher_reports_failed_callback(
        self, mocker, kube_config, phase, reason, event_type, deletion_timestamp
    ):
        watcher_queue = mocker.create_autospec(Queue, instance=True)
        watcher = KubernetesJobWatcher("airflow", watcher_queue, "0", "123", kube_config)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="callback-pod",
                namespace="airflow",
                annotations={"callback_id": CALLBACK_ID},
                resource_version="1",
                labels={},
                deletion_timestamp=deletion_timestamp,
            ),
            status=k8s.V1PodStatus(phase=phase, reason=reason),
        )
        event = {"type": event_type, "object": pod, "raw_object": {}}

        watcher.process_status("callback-pod", "airflow", phase, {"callback_id": CALLBACK_ID}, "1", event)

        watch = watcher.watcher_queue.put.call_args.args[0]
        assert watch.state == CallbackState.FAILED
        assert watch.annotations == {"callback_id": CALLBACK_ID}

    @pytest.mark.parametrize("phase", ["Succeeded", "Failed"])
    def test_watcher_forwards_only_callback_annotations(self, mocker, kube_config, phase):
        watcher = KubernetesJobWatcher("airflow", Queue(), "0", "123", kube_config)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="callback-pod",
                namespace="airflow",
                annotations={"callback_id": CALLBACK_ID},
                resource_version="1",
                labels={},
            ),
            status=k8s.V1PodStatus(phase=phase),
        )
        mocker.patch.object(
            watcher, "_pod_events", autospec=True, return_value=[{"type": "MODIFIED", "object": pod}]
        )

        watcher._run(mocker.create_autospec(CoreV1Api), "0", "123", watcher.kube_config)

        assert watcher.watcher_queue.get_nowait().annotations == {"callback_id": CALLBACK_ID}


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="TestConnection requires Airflow 3.3+")
class TestKubernetesExecutorConnectionTests:
    @pytest.fixture(autouse=True)
    def _setup(self, mocker):
        self.key = ConnectionTestKey(id=CONNECTION_TEST_ID)
        mocker.patch(
            "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.KubernetesJobWatcher",
            autospec=True,
        )
        mocker.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", spec=True)

    @staticmethod
    def _get_queued_connection_tests(executor):
        if AIRFLOW_V_3_4_PLUS:
            return executor.executor_queues[WorkloadType.TEST_CONNECTION]
        return executor.queued_connection_tests

    @pytest.fixture
    def executor(self, mocker):
        executor = KubernetesExecutor()
        executor.task_queue = Queue()
        executor.scheduler_job_id = "5"
        executor.kube_scheduler = mocker.create_autospec(AirflowKubernetesScheduler, instance=True)
        return executor

    @pytest.fixture
    def started_executor(self):
        executor = KubernetesExecutor()
        executor.start()
        yield executor
        executor.end()

    @pytest.fixture
    def listed_connection_test_pod(self):
        return ResourceInstance(
            None,
            {
                "apiVersion": "v1",
                "kind": "PodList",
                "items": [
                    {
                        "metadata": {
                            "name": "connection-test-pod",
                            "namespace": "default",
                            "annotations": {"connection_test_id": CONNECTION_TEST_ID},
                            "resourceVersion": "42",
                        }
                    }
                ],
            },
        ).items[0]

    def test_supports_connection_test(self, executor):
        assert executor.supports_connection_test is True

    def test_process_workloads_submits_connection_test(self, executor, connection_test_workload, mocker):
        coordinator_extra = mocker.patch.object(
            executor, "_coordinator_extra", autospec=True, return_value=None
        )
        executor.queue_workload(connection_test_workload, session=None)

        assert self.key in self._get_queued_connection_tests(executor)

        executor._process_workloads([connection_test_workload])

        job = executor.task_queue.get_nowait()
        assert job.key == self.key
        assert job.command == [connection_test_workload]
        assert self.key not in self._get_queued_connection_tests(executor)
        assert self.key in executor.running
        assert self.key not in executor.pod_launch_attempts
        assert self.key not in executor.event_buffer
        coordinator_extra.assert_called_once_with(None)

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("state", "expected", "pod_deleted"),
        [
            pytest.param(None, "success", True, id="pod-succeeded"),
            pytest.param("failed", "failed", False, id="failed"),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils.AirflowKubernetesScheduler.delete_pod",
        new_callable=lambda: mock.Mock(spec=object.__new__(AirflowKubernetesScheduler).delete_pod),
    )
    def test_change_state(self, mock_delete_pod, started_executor, state, expected, pod_deleted):
        started_executor.pod_launch_failure_max_retries = -1
        started_executor.running = {self.key}
        details = {"container_reason": "ContainerCannotRun"}
        results = KubernetesResults(
            self.key, state and ConnectionTestState(state), "pod_name", "default", "rv", details
        )

        started_executor._change_state(results)

        assert started_executor.event_buffer[self.key][0] == ConnectionTestState(expected)
        assert self.key not in started_executor.running
        assert started_executor.task_queue.empty()
        assert mock_delete_pod.called is pod_deleted

    @pytest.mark.parametrize("reaped", [False, True])
    def test_reaped_connection_test_does_not_create_a_pod(self, executor, connection_test_workload, reaped):
        executor.running = {self.key}
        executor.task_publish_retries[self.key] = 1
        executor._list_pods = mock.create_autospec(executor._list_pods, return_value=[])
        job = KubernetesJob(self.key, [connection_test_workload], None, None)
        if reaped:
            executor.fail_connection_test(self.key)

        assert executor._should_create_pod_for_job(job) is not reaped
        assert (self.key in executor.task_publish_retries) is not reaped

    def test_fail_connection_test_deletes_the_pod(self, executor, listed_connection_test_pod, mocker):
        executor.running = {self.key}
        list_pods = mocker.patch.object(
            executor, "_list_pods", autospec=True, return_value=[listed_connection_test_pod]
        )

        executor.fail_connection_test(self.key)

        assert not executor.running
        list_pods.assert_called_once_with({"label_selector": f"connection_test_id={CONNECTION_TEST_ID}"})
        executor.kube_scheduler.delete_pod.assert_called_once_with(
            pod_name="connection-test-pod", namespace="default"
        )

    def test_fail_connection_test_leaves_pods_it_did_not_dispatch(self, executor, mocker):
        list_pods = mocker.patch.object(executor, "_list_pods", autospec=True)

        executor.fail_connection_test(self.key)

        list_pods.assert_not_called()

    @pytest.mark.parametrize(
        "error", [ApiException(status=500), ProtocolError("reset")], ids=["api-error", "connection-error"]
    )
    def test_fail_connection_test_survives_kube_api_errors(self, executor, mocker, error):
        executor.running = {self.key}
        mocker.patch.object(executor, "_list_pods", autospec=True, side_effect=error)

        executor.fail_connection_test(self.key)

        assert not executor.running

    def test_connection_test_pods_are_not_adopted(self, executor, listed_connection_test_pod, mocker):
        kube_client = mocker.create_autospec(CoreV1Api, instance=True)

        executor.adopt_launched_task(kube_client, listed_connection_test_pod, {})

        kube_client.patch_namespaced_pod.assert_not_called()
        assert not executor.running

    @pytest.mark.db_test
    def test_completed_connection_test_pods_are_cleaned_up(
        self, executor, listed_connection_test_pod, mocker
    ):
        mocker.patch.object(executor, "_list_pods", autospec=True, return_value=[listed_connection_test_pod])
        mocker.patch.object(executor, "_alive_other_scheduler_job_ids", autospec=True, return_value=set())

        executor._adopt_completed_pods(mocker.create_autospec(CoreV1Api, instance=True))
        result = executor.completed[("default", "connection-test-pod")]
        executor._change_state(result)

        assert result.key == self.key
        assert self.key not in executor.event_buffer
        assert not executor.running
        executor.kube_scheduler.delete_pod.assert_called_once_with(
            pod_name="connection-test-pod", namespace="default"
        )


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="TestConnection requires Airflow 3.3+")
class TestKubernetesConnectionTestPods:
    ANNOTATIONS = {"connection_test_id": CONNECTION_TEST_ID}

    @pytest.fixture
    def key(self):
        return ConnectionTestKey(id=CONNECTION_TEST_ID)

    @pytest.fixture
    def kube_config(self):
        return mock.MagicMock(
            spec=KubeConfig, worker_pod_pending_fatal_container_state_reasons=[], kube_client_request_args={}
        )

    def test_build_pod_request(self, kubernetes_scheduler_factory, connection_test_workload, key, data_file):
        scheduler = kubernetes_scheduler_factory()
        scheduler.kube_config.kube_image = "configured-image"
        template_file = data_file("pods/generator_base_with_secrets.yaml").as_posix()
        job = KubernetesJob(key, [connection_test_workload], None, template_file)

        pod = scheduler._build_pod_request(job)

        assert pod.metadata.annotations == self.ANNOTATIONS
        assert pod.metadata.labels["airflow-workload-type"] == "connection-test"
        assert pod.metadata.labels["connection_test_id"] == CONNECTION_TEST_ID
        assert pod.metadata.name.startswith("connection-test-87654321-")
        assert pod.spec.containers[0].image == "configured-image"
        assert pod.spec.containers[0].args == pod_generator.workload_to_command_args(connection_test_workload)

    def test_process_watcher_task(self, kubernetes_scheduler_factory, key):
        scheduler = kubernetes_scheduler_factory()
        watch = KubernetesWatch("pod", "default", None, self.ANNOTATIONS, "1", None)

        scheduler.process_watcher_task(watch)

        assert scheduler.result_queue.get_nowait().key == key

    def test_watcher_reports_failed_connection_test(self, mocker, kube_config):
        watcher_queue = mocker.create_autospec(Queue, instance=True)
        watcher = KubernetesJobWatcher("airflow", watcher_queue, "0", "123", kube_config)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="connection-test-pod",
                namespace="airflow",
                annotations=self.ANNOTATIONS,
                resource_version="1",
                labels={},
            ),
            status=k8s.V1PodStatus(phase="Failed"),
        )
        event = {"type": "MODIFIED", "object": pod, "raw_object": {}}

        watcher.process_status("connection-test-pod", "airflow", "Failed", self.ANNOTATIONS, "1", event)

        watch = watcher.watcher_queue.put.call_args.args[0]
        assert watch.state == ConnectionTestState.FAILED
        assert watch.annotations == self.ANNOTATIONS

    def test_format_pod_log_key(self):
        assert _format_pod_log_key(self.ANNOTATIONS) == f"connection-test:{CONNECTION_TEST_ID}"

    def test_watcher_forwards_only_connection_test_annotations(self, mocker, kube_config):
        watcher = KubernetesJobWatcher("airflow", Queue(), "0", "123", kube_config)
        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="connection-test-pod",
                namespace="airflow",
                annotations={**self.ANNOTATIONS, "other": "annotation"},
                resource_version="1",
                labels={},
            ),
            status=k8s.V1PodStatus(phase="Succeeded"),
        )
        mocker.patch.object(
            watcher, "_pod_events", autospec=True, return_value=[{"type": "MODIFIED", "object": pod}]
        )

        watcher._run(mocker.create_autospec(CoreV1Api), "0", "123", watcher.kube_config)

        assert watcher.watcher_queue.get_nowait().annotations == self.ANNOTATIONS
