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
import datetime
import json
import logging
import re
from contextlib import contextmanager, nullcontext
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import MagicMock, mock_open, patch

import pendulum
import pytest
import tenacity
import time_machine
from kubernetes.client import ApiClient, V1Pod, V1PodSecurityContext, V1PodStatus, models as k8s
from kubernetes.client.exceptions import ApiException

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import DAG, DagModel, DagRun, TaskInstance
from airflow.providers.cncf.kubernetes import pod_generator
from airflow.providers.cncf.kubernetes.operators.pod import (
    POD_IDENTIFIER_STATE_KEY,
    KubernetesPodOperator,
    PodEventType,
    _optionally_suppress,
)
from airflow.providers.cncf.kubernetes.secret import KubernetesConnectionSecret, Secret
from airflow.providers.cncf.kubernetes.triggers.pod import ContainerState, KubernetesPodTrigger
from airflow.providers.cncf.kubernetes.utils.pod_manager import (
    OnFinishAction,
    PodLaunchTimeoutException,
    PodLoggingStatus,
    PodManager,
    PodNotFoundException,
    PodPhase,
)
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults
from airflow.providers.common.compat.sdk import (
    XCOM_RETURN_KEY,
    AirflowException,
    AirflowNotFoundException,
    AirflowSkipException,
    AirflowTaskTimeout,
    TaskDeferred,
    timezone,
)
from airflow.utils.session import create_session
from airflow.utils.types import DagRunType

from tests_common.test_utils import db
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.taskinstance import create_task_instance, get_template_context
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS

if AIRFLOW_V_3_0_PLUS or AIRFLOW_V_3_1_PLUS:
    from airflow.models.xcom import XComModel as XCom
else:
    from airflow.models.xcom import XCom  # type: ignore[no-redef]

if not AIRFLOW_V_3_0_PLUS:
    from airflow.utils.task_instance_session import set_current_task_instance_session

if TYPE_CHECKING:
    from airflow.sdk import Context

pytestmark = pytest.mark.db_test

DEFAULT_DATE = timezone.datetime(2016, 1, 1, 1, 0, 0)
KPO_MODULE = "airflow.providers.cncf.kubernetes.operators.pod"
POD_MANAGER_CLASS = "airflow.providers.cncf.kubernetes.utils.pod_manager.PodManager"
CORE_V1_API_SPEC = [
    "delete_namespaced_pod",
    "read_namespaced_pod",
    "read_namespaced_pod_log",
]


def pod_manager_mock_factory():
    manager = MagicMock(
        spec=["__call__", "await_pod_completion", "read_pod", "fetch_container_logs", "read_pod_events"]
    )
    manager.return_value = MagicMock(
        spec=["_client", "await_pod_completion", "read_pod", "fetch_container_logs", "read_pod_events"]
    )
    manager.return_value._client = MagicMock(spec=["read_namespaced_pod", "read_namespaced_pod_log"])
    return manager


POD_MANAGER_MODULE = "airflow.providers.cncf.kubernetes.utils.pod_manager"
HOOK_CLASS = "airflow.providers.cncf.kubernetes.operators.pod.KubernetesHook"
KUB_OP_PATH = "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.{}"
TRIGGER_CLASS = "airflow.providers.cncf.kubernetes.triggers.pod.KubernetesPodTrigger"

TEST_TASK_ID = "kubernetes_task_async"
TEST_NAMESPACE = "default"
TEST_IMAGE = "ubuntu:16.04"
TEST_CMDS = ["bash", "-cx"]
TEST_ARGS = ["echo", "10", "echo pwd"]
TEST_LABELS = {"foo": "bar"}
TEST_NAME = "test-pod"
TEST_SUCCESS_MESSAGE = "All containers inside pod have started successfully."


@contextmanager
def temp_override_attr(obj, attr, val):
    orig = getattr(obj, attr)
    setattr(obj, attr, val)
    yield
    setattr(obj, attr, orig)


@pytest.fixture(autouse=True)
def clear_db():
    # Clear all database objects before and after each test
    _clear_all_db_objects()
    yield
    _clear_all_db_objects()


def _clear_all_db_objects():
    """Comprehensive cleanup of all database objects that might interfere with tests."""
    db.clear_db_dags()
    db.clear_db_runs()
    if AIRFLOW_V_3_0_PLUS:
        db.clear_db_dag_bundles()


@contextmanager
def task_instance_session():
    """
    Provide the session Airflow 2 renders a mapped task's template fields with.

    There, ``MappedOperator.render_template_fields`` takes its session from a module global
    that ``get_current_task_instance_session`` fills in and never clears, so rendering outside
    this context manager leaves a session behind and the next ``TaskInstance.run`` anywhere in
    the process fails with "Session already set for this task". Airflow 3 renders without a
    session, so there is nothing to set.
    """
    if AIRFLOW_V_3_0_PLUS:
        yield
        return
    with create_session() as session, set_current_task_instance_session(session=session):
        yield


def create_context(task, persist_to_db=False, map_index=None):
    if task.has_dag():
        dag = task.dag
    else:
        dag = DAG(dag_id="dag", schedule=None, start_date=pendulum.now())
        dag.add_task(task)
    now = timezone.utcnow()
    if AIRFLOW_V_3_0_PLUS:
        sync_dag_to_db(dag)
        dag_run = DagRun(
            run_id=DagRun.generate_run_id(
                run_type=DagRunType.MANUAL, logical_date=DEFAULT_DATE, run_after=DEFAULT_DATE
            ),
            run_type=DagRunType.MANUAL,
            dag_id=dag.dag_id,
            logical_date=now,
            data_interval=(now, now),
            run_after=now,
        )
    else:
        dag_run = DagRun(
            run_id=DagRun.generate_run_id(DagRunType.MANUAL, DEFAULT_DATE),
            run_type=DagRunType.MANUAL,
            dag_id=dag.dag_id,
            execution_date=now,
        )
    if AIRFLOW_V_3_0_PLUS:
        from airflow.models.dag_version import DagVersion

        dag_version = DagVersion.get_latest_version(dag.dag_id)
        if dag_version is None:
            with create_session() as session:
                dag_version = DagVersion(dag_id=dag.dag_id, version_number=1)
                session.add(dag_version)
                session.commit()
                session.refresh(dag_version)
        task_instance = create_task_instance(task=task, run_id=dag_run.run_id, dag_version_id=dag_version.id)
    else:
        task_instance = TaskInstance(task=task, run_id=dag_run.run_id)
    task_instance.dag_run = dag_run
    if map_index is not None:
        task_instance.map_index = map_index
    if persist_to_db:
        with create_session() as session:
            if not AIRFLOW_V_3_0_PLUS:
                session.add(DagModel(dag_id=dag.dag_id))
            session.add(dag_run)
            session.add(task_instance)
            session.commit()
    return {
        "dag": dag,
        "ts": DEFAULT_DATE.isoformat(),
        "task": task,
        "ti": task_instance,
        "task_instance": task_instance,
        "run_id": "test",
    }


@pytest.mark.execution_timeout(300)
class TestKubernetesPodOperator:
    @pytest.fixture(autouse=True)
    def setup_tests(self, dag_maker):
        self.create_pod_patch = patch(f"{POD_MANAGER_CLASS}.create_pod", autospec=True)
        self.watch_pod_events = patch(f"{POD_MANAGER_CLASS}.watch_pod_events", autospec=True)
        self.await_pod_patch = patch(f"{POD_MANAGER_CLASS}.await_pod_start", autospec=True)
        self.await_pod_completion_patch = patch(f"{POD_MANAGER_CLASS}.await_pod_completion", autospec=True)
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self.watch_pod_events_mock = self.watch_pod_events.start()
        self.create_mock = self.create_pod_patch.start()
        self.await_start_mock = self.await_pod_patch.start()
        self.await_pod_mock = self.await_pod_completion_patch.start()
        self.await_pod_mock.return_value.metadata.name = "pod"
        self.await_pod_mock.return_value.metadata.namespace = "default"
        self._default_client_mock = self._default_client_patch.start()
        self._default_client_mock.return_value.delete_namespaced_pod = MagicMock(
            spec=["delete_namespaced_pod"]
        )
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod_log", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.list_namespaced_pod", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.delete_namespaced_pod", autospec=True).start()

        try:
            from airflow.sdk.execution_time.context import TaskStateStoreAccessor
        except ImportError:
            # Airflow versions < 3.3, do not have task_state_store
            pass
        else:
            patch.object(TaskStateStoreAccessor, "get", return_value=None, autospec=True).start()
            patch.object(TaskStateStoreAccessor, "set", autospec=True).start()

        self.dag_maker = dag_maker

        yield

        patch.stopall()

    @mock.patch.object(PodManager, "read_pod_events", autospec=True, side_effect=ApiException(status=504))
    def test_await_pod_start_ignores_failed_event_watcher(self, mock_read_pod_events):
        self.watch_pod_events.stop()

        async def _await_pod_start(*_, **__):
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        self.await_start_mock.side_effect = _await_pod_start
        k = KubernetesPodOperator(task_id="task", name="test", namespace="default")
        k.await_pod_start(k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default")))

        mock_read_pod_events.assert_called_once()

    @pytest.mark.parametrize(
        ("log_events_on_startup", "expected_calls"),
        [(True, 1), (False, 0)],
    )
    def test_await_pod_start_watches_events_only_when_enabled(self, log_events_on_startup, expected_calls):
        async def _await_pod_start(*_, **__):
            await asyncio.sleep(0)

        self.await_start_mock.side_effect = _await_pod_start
        k = KubernetesPodOperator(
            task_id="task",
            name="test",
            namespace="default",
            log_events_on_startup=log_events_on_startup,
        )
        k.await_pod_start(k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default")))

        assert self.watch_pod_events_mock.call_count == expected_calls

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    @patch(f"{TRIGGER_CLASS}.define_pod_container_state", autospec=True, return_value=ContainerState.RUNNING)
    def test_invoke_defer_method_passes_log_events_on_startup_to_trigger(
        self, mock_container_state, mocked_get_connection, mocked_convert_config
    ):
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            name=TEST_NAME,
            in_cluster=True,
            deferrable=True,
            log_events_on_startup=False,
        )
        k.pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE))

        with pytest.raises(TaskDeferred) as exc:
            k.invoke_defer_method()

        assert exc.value.trigger.serialize()[1]["log_events_on_startup"] is False

    def test_templates(self, create_task_instance_of_operator, session):
        dag_id = "TestKubernetesPodOperator"
        ti = create_task_instance_of_operator(
            KubernetesPodOperator,
            session=session,
            dag_id=dag_id,
            task_id="task-id",
            name="{{ dag.dag_id }}",
            hostname="{{ dag.dag_id }}",
            base_container_name="{{ dag.dag_id }}",
            namespace="{{ dag.dag_id }}",
            container_resources=k8s.V1ResourceRequirements(
                requests={"memory": "{{ dag.dag_id }}", "cpu": "{{ dag.dag_id }}"},
                limits={"memory": "{{ dag.dag_id }}", "cpu": "{{ dag.dag_id }}"},
            ),
            volume_mounts=[
                k8s.V1VolumeMount(
                    name="{{ dag.dag_id }}",
                    mount_path="mount_path",
                    sub_path="{{ dag.dag_id }}",
                )
            ],
            pod_template_file="{{ dag.dag_id }}",
            config_file="{{ dag.dag_id }}",
            labels="{{ dag.dag_id }}",
            env_vars=["{{ dag.dag_id }}"],
            arguments="{{ dag.dag_id }}",
            cmds="{{ dag.dag_id }}",
            image="{{ dag.dag_id }}",
            annotations={"dag-id": "{{ dag.dag_id }}"},
            configmaps=["{{ dag.dag_id }}"],
            volumes=[
                k8s.V1Volume(
                    name="{{ dag.dag_id }}",
                    config_map=k8s.V1ConfigMapVolumeSource(
                        name="{{ dag.dag_id }}", items=[k8s.V1KeyToPath(key="key", path="path")]
                    ),
                )
            ],
        )

        session.add(ti)
        session.commit()
        rendered = ti.render_templates()

        assert dag_id == rendered.container_resources.limits["memory"]
        assert dag_id == rendered.container_resources.limits["cpu"]
        assert dag_id == rendered.container_resources.requests["memory"]
        assert dag_id == rendered.container_resources.requests["cpu"]
        assert dag_id == rendered.volume_mounts[0].name
        assert dag_id == rendered.volume_mounts[0].sub_path
        assert dag_id == rendered.image
        assert dag_id == rendered.cmds
        assert dag_id == rendered.name
        assert dag_id == rendered.hostname
        assert dag_id == rendered.base_container_name
        assert dag_id == rendered.namespace
        assert dag_id == rendered.config_file
        assert dag_id == rendered.labels
        assert dag_id == rendered.pod_template_file
        assert dag_id == rendered.arguments
        assert dag_id == rendered.env_vars[0]
        assert dag_id == rendered.annotations["dag-id"]
        assert [dag_id] == rendered.configmaps
        assert dag_id == rendered.volumes[0].name
        assert dag_id == rendered.volumes[0].config_map.name

    def run_pod(self, operator: KubernetesPodOperator, map_index: int = -1) -> tuple[k8s.V1Pod, Context]:
        with self.dag_maker(dag_id="dag") as dag:
            operator.dag = dag

        dr = self.dag_maker.create_dagrun(run_id="test")
        (ti,) = dr.task_instances
        ti.map_index = map_index
        self.dag_run = dr
        context = get_template_context(ti, operator, session=self.dag_maker.session)
        self.dag_maker.session.commit()  # So 'execute' can read dr and ti.

        if self.await_pod_mock.return_value.status.phase not in {"Failed", "Succeeded"}:
            remote_pod_mock = MagicMock(spec=k8s.V1Pod())
            remote_pod_mock.metadata.name = "pod"
            remote_pod_mock.metadata.namespace = "default"
            remote_pod_mock.status.phase = "Succeeded"
            base_container_status = MagicMock(
                spec=["name", "state", "image", "image_id", "ready", "restart_count"]
            )
            base_container_status.name = operator.base_container_name
            base_container_status.state.terminated.exit_code = 0
            remote_pod_mock.status.container_statuses = [base_container_status]
            remote_pod_mock.status.init_container_statuses = None
            self.await_pod_mock.return_value = remote_pod_mock
        operator.execute(context=context)
        return self.await_start_mock.call_args.kwargs["pod"], context

    def sanitize_for_serialization(self, obj):
        return ApiClient().sanitize_for_serialization(obj)

    @patch(HOOK_CLASS, autospec=True)
    def test_config_path(self, hook_mock):
        hook_mock.return_value.core_v1_client = MagicMock(
            spec=["list_namespaced_pod", "read_namespaced_pod", "delete_namespaced_pod"]
        )
        file_path = "/tmp/fake_file"
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
            config_file=file_path,
        )
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock
        self.run_pod(k)
        hook_mock.assert_called_once_with(
            cluster_context=None,
            conn_id="kubernetes_default",
            config_file=file_path,
            in_cluster=None,
        )

    @pytest.mark.parametrize(
        ("input", "render_template_as_native_obj", "raises_error"),
        [
            pytest.param([k8s.V1EnvVar(name="{{ bar }}", value="{{ foo }}")], False, False, id="current"),
            pytest.param({"{{ bar }}": "{{ foo }}"}, False, False, id="backcompat"),
            pytest.param("{{ env }}", True, False, id="xcom_args"),
            pytest.param("bad env", False, True, id="error"),
        ],
    )
    def test_env_vars(self, input, render_template_as_native_obj, raises_error):
        dag = DAG(
            dag_id="dag",
            schedule=None,
            start_date=pendulum.now(),
            render_template_as_native_obj=render_template_as_native_obj,
        )
        k = KubernetesPodOperator(
            env_vars=input,
            task_id="task",
            name="test",
            dag=dag,
        )
        k.render_template_fields(
            context={"foo": "footemplated", "bar": "bartemplated", "env": {"bartemplated": "footemplated"}}
        )
        if raises_error:
            with pytest.raises(AirflowException):
                k.build_pod_request_obj()
        else:
            k.build_pod_request_obj()
            assert k.env_vars[0].name == "bartemplated"
            assert k.env_vars[0].value == "footemplated"

    def test_pod_runtime_info_envs(self):
        k = KubernetesPodOperator(
            task_id="task",
            name="test",
            pod_runtime_info_envs=[k8s.V1EnvVar(name="bar", value="foo")],
        )
        k.build_pod_request_obj()

        assert k.env_vars[0].name == "bar"
        assert k.env_vars[0].value == "foo"

    def test_security_context(self):
        security_context = V1PodSecurityContext(run_as_user=1245)
        k = KubernetesPodOperator(
            security_context=security_context,
            task_id="task",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.security_context == security_context

    @pytest.mark.parametrize(
        ("security_context", "expected_user"),
        [(None, 1000), ({}, 1000), ({"runAsUser": 2000}, 2000)],
    )
    def test_inherits_pod_template_security_context(self, security_context, expected_user):
        template = {
            "spec": {
                "containers": [{"name": "base", "image": "alpine"}],
                "securityContext": {"runAsUser": 1000, "runAsNonRoot": True},
            }
        }
        operator = KubernetesPodOperator(
            task_id="task",
            pod_template_dict=template,
            security_context=security_context,
        )

        pod = operator.build_pod_request_obj(dry_run=True)

        assert pod.spec.security_context.run_as_user == expected_user
        if not security_context:
            assert pod.spec.security_context.run_as_non_root is True

    def test_host_aliases(self):
        host_aliases = [k8s.V1HostAlias(ip="192.0.2.1", hostnames=["my.service.com"])]
        k = KubernetesPodOperator(
            host_aliases=host_aliases,
            task_id="task",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.host_aliases == host_aliases

    def test_container_security_context(self):
        container_security_context = {"allowPrivilegeEscalation": False}
        k = KubernetesPodOperator(
            container_security_context=container_security_context,
            task_id="task",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert (
            self.sanitize_for_serialization(pod.spec.containers[0].security_context)
            == container_security_context
        )

    def test_empty_container_security_context_preserves_pod_template(self):
        operator = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            pod_template_dict={
                "spec": {
                    "containers": [
                        {
                            "name": "base",
                            "image": "alpine",
                            "securityContext": {"runAsUser": 1000, "allowPrivilegeEscalation": False},
                        }
                    ]
                }
            },
            container_security_context={},
        )

        pod = operator.build_pod_request_obj(dry_run=True)

        assert self.sanitize_for_serialization(pod.spec.containers[0].security_context) == {
            "runAsUser": 1000,
            "allowPrivilegeEscalation": False,
        }

    def test_envs_from_configmaps(self):
        env_from = [k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="test-config-map"))]
        k = KubernetesPodOperator(
            task_id="task",
            env_from=env_from,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].env_from == env_from

    def test_envs_from_configmaps_backcompat(self):
        # todo: formally deprecate / remove this?
        k = KubernetesPodOperator(
            task_id="task",
            configmaps=["test-config-map"],
        )
        expected = [k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="test-config-map"))]
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].env_from == expected

    def test_envs_from_templated_configmaps(self):
        env_from = [k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="from-env-from"))]
        k = KubernetesPodOperator(
            task_id="task",
            env_from=env_from,
            configmaps="{{ maps }}",
            dag=DAG(
                dag_id="dag",
                schedule=None,
                start_date=pendulum.now(),
                render_template_as_native_obj=True,
            ),
        )
        k.render_template_fields(context={"maps": ["from-configmaps"]})
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].env_from == [
            *env_from,
            k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="from-configmaps")),
        ]

    def test_templated_volumes_are_converted_after_rendering(self):
        volume = k8s.V1Volume(name="vol", empty_dir=k8s.V1EmptyDirVolumeSource())
        volume_mount = k8s.V1VolumeMount(name="vol", mount_path="/mnt")
        k = KubernetesPodOperator(
            task_id="task",
            volumes="{{ vols }}",
            volume_mounts="{{ mounts }}",
            dag=DAG(
                dag_id="dag",
                schedule=None,
                start_date=pendulum.now(),
                render_template_as_native_obj=True,
            ),
        )
        k.render_template_fields(context={"vols": [volume], "mounts": [volume_mount]})
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.volumes == [volume]
        assert pod.spec.containers[0].volume_mounts == [volume_mount]

    def test_env_vars_rendered_for_mapped_task(self):
        with DAG(dag_id="dag", schedule=None, start_date=pendulum.now()):
            mapped = KubernetesPodOperator.partial(task_id="task", name="test").expand(
                env_vars=[{"{{ bar }}": "{{ foo }}"}]
            )
        context = create_context(mapped, map_index=0)
        context.update({"dag_run": context["ti"].dag_run, "foo": "footemplated", "bar": "bartemplated"})

        with task_instance_session():
            mapped.render_template_fields(context)

        rendered = context["task"]
        assert rendered.env_vars[0].name == "bartemplated"
        assert rendered.env_vars[0].value == "footemplated"

    @pytest.mark.parametrize("mapped", [False, True], ids=["plain", "mapped"])
    def test_env_vars_dict_with_an_upstream_output(self, mapped):
        with DAG(dag_id="dag", schedule=None, start_date=pendulum.now()):
            upstream = KubernetesPodOperator(task_id="upstream").output
            env_vars = {"TOKEN": upstream, "STATIC": "{{ foo }}"}
            if mapped:
                task = KubernetesPodOperator.partial(task_id="task", env_vars=env_vars).expand(name=["test"])
            else:
                task = KubernetesPodOperator(task_id="task", name="test", env_vars=env_vars)
        context = create_context(task, map_index=0 if mapped else None)
        context.update({"dag_run": context["ti"].dag_run, "foo": "footemplated"})

        with mock.patch.object(type(upstream), "resolve", autospec=True, return_value="from-upstream"):
            with task_instance_session():
                task.render_template_fields(context)

        rendered = context["task"] if mapped else task
        assert ApiClient().sanitize_for_serialization(rendered.env_vars) == [
            {"name": "TOKEN", "value": "from-upstream"},
            {"name": "STATIC", "value": "footemplated"},
        ]

    def test_container_logs_falls_back_to_rendered_base_container_name(self):
        k = KubernetesPodOperator(
            task_id="task",
            base_container_name="{{ container }}",
            dag=DAG(dag_id="dag", schedule=None, start_date=pendulum.now()),
        )
        k.render_template_fields(context={"container": "rendered-base"})
        assert k.container_logs == "rendered-base"

    def test_envs_from_secrets(self):
        secret_ref = "secret_name"
        secrets = [Secret("env", None, secret_ref)]
        k = KubernetesPodOperator(
            secrets=secrets,
            task_id="test",
        )
        pod = k.build_pod_request_obj()
        assert pod.spec.containers[0].env_from == [
            k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=secret_ref))
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_cluster", (True, False))
    @patch(HOOK_CLASS, autospec=True)
    def test_labels(self, hook_mock, in_cluster):
        hook_mock.return_value.is_in_cluster = in_cluster
        hook_mock.return_value.core_v1_client = MagicMock(
            spec=["list_namespaced_pod", "read_namespaced_pod", "delete_namespaced_pod"]
        )
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            labels={"foo": "bar", "none_value": None},
            name="test",
            task_id="task",
            in_cluster=in_cluster,
            do_xcom_push=False,
        )
        pod, _ = self.run_pod(k)
        assert pod.metadata.labels == {
            "foo": "bar",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            # Try number behaves differently on different versions of Airflow
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "run_id": "test",
            "airflow_kpo_in_cluster": str(in_cluster),
            "none_value": "",  # None converted to empty string
        }

    def test_labels_mapped(self):
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
        )
        pod = k.build_pod_request_obj(create_context(k, map_index=10))
        assert pod.metadata.labels == {
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "run_id": "test",
            "map_index": "10",
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
        }

    @patch(HOOK_CLASS, autospec=True)
    def test_build_pod_request_obj_dry_run_skips_live_kube_client(self, hook_mock):
        """dry_run must not require a live Kubernetes API client (e.g. no kube config available)."""
        type(hook_mock.return_value).is_in_cluster = mock.PropertyMock(
            side_effect=RuntimeError("kube config not available")
        )
        hook_mock.return_value.get_namespace.return_value = "default"
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
        )
        pod = k.build_pod_request_obj(dry_run=True)
        assert "airflow_kpo_in_cluster" not in pod.metadata.labels

        with pytest.raises(RuntimeError, match="kube config not available"):
            k.build_pod_request_obj()

    @patch(HOOK_CLASS, autospec=True)
    def test_dry_run_method_prints_pod_without_live_kube_client(self, hook_mock, capsys):
        type(hook_mock.return_value).is_in_cluster = mock.PropertyMock(
            side_effect=RuntimeError("kube config not available")
        )
        hook_mock.return_value.get_namespace.return_value = "default"
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
        )
        k.dry_run()

        assert "kind: Pod" in capsys.readouterr().out

    def test_find_custom_pod_labels(self):
        k = KubernetesPodOperator(
            labels={"foo": "bar", "hello": "airflow"},
            name="test",
            task_id="task",
        )
        context = create_context(k)
        label_selector = k._build_find_pod_label_selector(context)
        assert "foo=bar" in label_selector
        assert "hello=airflow" in label_selector

    def test_build_find_pod_label_selector(self):
        """Comprehensive single test combining all label normalization scenarios.

        Includes: normal labels, None values, empty string, zero, False.
        Asserts: None -> empty assignment, other falsy preserved, core airflow labels present, no literal 'None'.
        """
        k = KubernetesPodOperator(
            labels={
                "foo": "bar",
                "hello": "airflow",
                "a": None,
                "c": None,
                "empty_str": "",
                "zero": 0,
                "false": False,
                "none": None,
            },
            name="test",
            task_id="task",
        )
        context = create_context(k)
        label_selector = k._build_find_pod_label_selector(context)

        # Standard labels
        assert "foo=bar" in label_selector
        assert "hello=airflow" in label_selector

        # None normalization (shows as key= with no value)
        for key in ["a", "c", "none"]:
            assert f"{key}=" in label_selector

        # Falsy but non-None values preserved verbatim
        assert "empty_str=" in label_selector
        assert "zero=0" in label_selector
        assert "false=False" in label_selector

        # Core Airflow identifying labels always present
        for core in ["dag_id=dag", "task_id=task", "kubernetes_pod_operator=True", "run_id=test"]:
            assert core in label_selector

        # Never include literal string 'None'
        assert "None" not in label_selector

    @pytest.mark.asyncio
    @patch(HOOK_CLASS, new=MagicMock)
    def test_find_pod_labels(self):
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            in_cluster=False,
            do_xcom_push=False,
        )
        self.run_pod(k)
        _, kwargs = k.client.list_namespaced_pod.call_args
        assert kwargs["label_selector"] == (
            "dag_id=dag,foo=bar,kubernetes_pod_operator=True,run_id=test,task_id=task,"
            "already_checked!=True,!airflow-worker"
        )

    @patch(HOOK_CLASS, new=MagicMock)
    def test_pod_dns_options(self):
        dns_config = k8s.V1PodDNSConfig(
            nameservers=["192.0.2.1", "192.0.2.3"],
            searches=["ns1.svc.cluster-domain.example", "my.dns.search.suffix"],
            options=[
                k8s.V1PodDNSConfigOption(
                    name="ndots",
                    value="2",
                )
            ],
        )
        hostname = "busybox-2"
        subdomain = "busybox-subdomain"

        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            in_cluster=False,
            do_xcom_push=False,
            dns_config=dns_config,
            hostname=hostname,
            subdomain=subdomain,
        )

        self.run_pod(k)
        pod_spec = k.pod.spec
        assert pod_spec.dns_config == dns_config
        assert pod_spec.subdomain == subdomain
        assert pod_spec.hostname == hostname

    @pytest.mark.parametrize(
        "val",
        [
            pytest.param([k8s.V1LocalObjectReference(name="fakeSecret")], id="current"),
            pytest.param("fakeSecret", id="backcompat"),
        ],
    )
    def test_image_pull_secrets_correctly_set(self, val):
        k = KubernetesPodOperator(
            task_id="task",
            image_pull_secrets=val,
        )

        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.image_pull_secrets == [k8s.V1LocalObjectReference(name="fakeSecret")]

    def test_omitted_name(self):
        k = KubernetesPodOperator(task_id="this-task-name")
        pod = k.build_pod_request_obj(create_context(k))
        assert re.match("this-task-name-[a-z0-9]+", pod.metadata.name) is not None

    @pytest.mark.parametrize("use_template", [True, False])
    @pytest.mark.parametrize("use_pod_spec", [True, False])
    @patch("pathlib.Path", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    @patch.dict(
        "os.environ", AIRFLOW_CONN_MY_CONN='{"extra": {"extra__kubernetes__namespace": "extra-namespace"}}'
    )
    def test_omitted_namespace_with_conn(
        self, mock_find, mock_path, pod_template_file, use_template, pod_spec, use_pod_spec
    ):
        """
        Namespace precedence is as follows:
            - KPO
            - airflow connection
            - infer from k8s when in a cluster
            - 'default' namespace as a fallback

        Here we check when KPO omitted but we do have a conn where namespace defined.
        In this case, the namespace should be as defined in connection.
        """
        k = KubernetesPodOperator(
            task_id="task",
            kubernetes_conn_id="my_conn",
            **(dict(pod_template_file=pod_template_file) if use_template else {}),
            **(dict(full_pod_spec=pod_spec) if use_pod_spec else {}),
        )
        context = create_context(k)
        pod = k.build_pod_request_obj(context)
        mock_path.assert_not_called()
        if use_pod_spec:
            expected_namespace = "podspecnamespace"
        elif use_template:
            expected_namespace = "templatenamespace"
        else:
            expected_namespace = "extra-namespace"
        assert pod.metadata.namespace == expected_namespace
        mock_find.return_value = pod
        k.get_or_create_pod(
            pod_request_obj=pod,
            context=context,
        )
        mock_find.assert_called_once_with(k, expected_namespace, context=context)

    @patch("pathlib.Path", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    @patch.dict("os.environ", AIRFLOW_CONN_MY_CONN='{"extra": {}}')
    def test_omitted_namespace_with_conn_no_value(self, mock_find, mock_path):
        """
        Namespace precedence is as follows:
            - KPO
            - airflow connection
            - infer from k8s when in a cluster
            - 'default' namespace as a fallback

        Here we check when KPO omitted but we do have a conn where namespace defined.
        In this case, we should continue down the change.
        Here we mock not in k8s and therefore get 'default'.
        """
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            kubernetes_conn_id="my_conn",
        )

        mock_path.return_value.exists.return_value = False
        context = create_context(k)
        pod = k.build_pod_request_obj(context)
        mock_path.assert_called()
        assert pod.metadata.namespace == "default"
        mock_find.return_value = pod
        k.get_or_create_pod(
            pod_request_obj=pod,
            context=context,
        )
        mock_find.assert_called_once_with(k, "default", context=context)

    @patch("pathlib.Path", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_omitted_namespace_no_conn(self, mock_find, mock_path):
        """
        Namespace precedence is as follows:
            - KPO
            - airflow connection
            - infer from k8s when in a cluster
            - 'default' namespace as a fallback

        Here we check when KPO omitted and no airflow connection, but we are in k8s.
        In this case, we should use the value from k8s.
        """
        mock_path.return_value.exists.return_value = True
        mock_path.return_value.read_text.return_value = "abc"
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
        )

        context = create_context(k)
        pod = k.build_pod_request_obj(context)
        mock_path.assert_called_once_with("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        assert pod.metadata.namespace == "abc"
        mock_find.return_value = pod
        k.get_or_create_pod(
            pod_request_obj=pod,
            context=context,
        )
        mock_find.assert_called_once_with(k, "abc", context=context)

    @patch("pathlib.Path", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_omitted_namespace_no_conn_not_in_k8s(self, mock_find, mock_path):
        """
        Namespace precedence is as follows:
            - KPO
            - airflow connection
            - infer from k8s when in a cluster
            - 'default' namespace as a fallback

        Here we check when KPO omitted and no airflow connection and not in a k8s pod.
        In this case we should end up with the 'default' namespace.
        """
        mock_path.return_value.exists.return_value = False
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
        )

        context = create_context(k)
        pod = k.build_pod_request_obj(context)
        mock_path.assert_called_once_with("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        assert pod.metadata.namespace == "default"
        mock_find.return_value = pod
        k.get_or_create_pod(
            pod_request_obj=pod,
            context=context,
        )
        mock_find.assert_called_once_with(k, "default", context=context)

    @pytest.mark.parametrize(
        ("on_finish_action", "pod_phase", "should_delete"),
        [
            (OnFinishAction.DELETE_POD, PodPhase.PENDING, True),
            (OnFinishAction.DELETE_POD, PodPhase.RUNNING, True),
            (OnFinishAction.DELETE_POD, PodPhase.SUCCEEDED, True),
            (OnFinishAction.DELETE_POD, PodPhase.FAILED, True),
            (OnFinishAction.DELETE_SUCCEEDED_POD, PodPhase.PENDING, False),
            (OnFinishAction.DELETE_SUCCEEDED_POD, PodPhase.RUNNING, False),
            (OnFinishAction.DELETE_SUCCEEDED_POD, PodPhase.SUCCEEDED, True),
            (OnFinishAction.DELETE_SUCCEEDED_POD, PodPhase.FAILED, False),
            (OnFinishAction.DELETE_ACTIVE_POD, PodPhase.PENDING, True),
            (OnFinishAction.DELETE_ACTIVE_POD, PodPhase.RUNNING, True),
            (OnFinishAction.DELETE_ACTIVE_POD, PodPhase.SUCCEEDED, False),
            (OnFinishAction.DELETE_ACTIVE_POD, PodPhase.FAILED, False),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    def test_process_pod_deletion(self, delete_pod_mock, on_finish_action, pod_phase, should_delete):
        """Test KubernetesPodOperator pod cleanup behavior across all modes and pod phases."""

        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
        )

        k.on_finish_action = on_finish_action

        pod = MagicMock(spec=k8s.V1Pod())
        pod.metadata.name = "pod-name"
        pod.status.phase = pod_phase

        result = k.process_pod_deletion(pod)

        # Assert deletion side-effect behavior
        if should_delete:
            delete_pod_mock.assert_called_once_with(k.pod_manager, pod)
        else:
            delete_pod_mock.assert_not_called()

        assert result == should_delete

    @pytest.mark.parametrize(
        "pod_phase",
        [
            PodPhase.SUCCEEDED,
            PodPhase.FAILED,
            PodPhase.RUNNING,
        ],
    )
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_get_or_create_pod_reattach_terminated(self, mock_find, mock_process_pod_deletion, pod_phase):
        """Check that get_or_create_pod reattaches to existing pod."""
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            # With XCom on, a succeeded pod's result can't be read back, so it is still recreated.
            do_xcom_push=True,
        )
        k.reattach_on_restart = True
        context = create_context(k)
        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "test-pod"}}

        mock_found_pod = MagicMock(spec=k8s.V1Pod())
        mock_found_pod.status.phase = pod_phase
        mock_find.return_value = mock_found_pod
        result = k.get_or_create_pod(
            pod_request_obj=mock_pod_request_obj,
            context=context,
        )
        if pod_phase == PodPhase.RUNNING:
            self.create_mock.assert_not_called()
            mock_process_pod_deletion.assert_not_called()
            assert result == mock_found_pod
        else:
            mock_process_pod_deletion.assert_called_once_with(k, mock_found_pod)
            self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
            assert result == mock_pod_request_obj

    @pytest.mark.parametrize(
        ("pod_phase", "pod_reason", "should_reuse"),
        [
            ("Running", "", True),
            ("Running", "Evicted", False),
            ("Succeeded", None, False),
            ("Failed", None, False),
        ],
        ids=["running", "evicted", "succeeded", "failed"],
    )
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_get_or_create_pod_reattach_with_evicted(
        self,
        mock_find,
        mock_process_pod_deletion,
        pod_phase,
        pod_reason,
        should_reuse,
    ):
        """Test that get_or_create_pod reattaches or recreates pod based on phase and reason."""
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            do_xcom_push=True,
        )
        k.reattach_on_restart = True
        context = create_context(k)
        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "test-pod"}}

        mock_found_pod = MagicMock(spec=k8s.V1Pod())
        mock_found_pod.status.phase = pod_phase
        mock_found_pod.status.reason = pod_reason
        mock_find.return_value = mock_found_pod

        result = k.get_or_create_pod(
            pod_request_obj=mock_pod_request_obj,
            context=context,
        )

        if should_reuse:
            self.create_mock.assert_not_called()
            mock_process_pod_deletion.assert_not_called()
            assert result == mock_found_pod
        else:
            mock_process_pod_deletion.assert_called_once_with(k, mock_found_pod)
            self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
            assert result == mock_pod_request_obj

    def test_xcom_sidecar_container_image_custom(self):
        image = "private.repo/alpine:3.25.1"
        with temp_override_attr(PodDefaults.SIDECAR_CONTAINER, "image", image):
            k = KubernetesPodOperator(
                name="test",
                task_id="task",
                do_xcom_push=True,
            )
            pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].image == image

    def test_xcom_sidecar_container_image_default(self):
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].image == "alpine:3.25.1"

    def test_xcom_sidecar_container_resources_default(self):
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].resources == k8s.V1ResourceRequirements(
            requests={
                "cpu": "1m",
                "memory": "10Mi",
            },
        )

    def test_xcom_sidecar_container_resources_custom(self):
        resources = {
            "requests": {"cpu": "1m", "memory": "10Mi"},
            "limits": {"cpu": "10m", "memory": "50Mi"},
        }
        with temp_override_attr(PodDefaults.SIDECAR_CONTAINER, "resources", resources):
            k = KubernetesPodOperator(
                name="test",
                task_id="task",
                do_xcom_push=True,
            )
            pod = k.build_pod_request_obj(create_context(k))
            assert self.sanitize_for_serialization(pod.spec.containers[1].resources) == resources

    def test_xcom_sidecar_container_security_context_default(self):
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].security_context is None

    @patch(f"{HOOK_CLASS}.get_xcom_sidecar_container_security_context", autospec=True)
    def test_xcom_sidecar_container_security_context_from_connection(self, mock_get_security_context):
        security_context = {
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
            "seccompProfile": {"type": "RuntimeDefault"},
        }
        mock_get_security_context.return_value = security_context
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert self.sanitize_for_serialization(pod.spec.containers[1].security_context) == security_context

    @patch(f"{HOOK_CLASS}.get_xcom_sidecar_container_security_context", autospec=True)
    def test_xcom_sidecar_container_security_context_operator_overrides_connection(
        self, mock_get_security_context
    ):
        mock_get_security_context.return_value = {"readOnlyRootFilesystem": False}
        operator_security_context = {"readOnlyRootFilesystem": True}
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
            xcom_sidecar_container_security_context=operator_security_context,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert (
            self.sanitize_for_serialization(pod.spec.containers[1].security_context)
            == operator_security_context
        )

    @patch(f"{HOOK_CLASS}.get_xcom_sidecar_container_security_context", autospec=True)
    def test_xcom_sidecar_container_security_context_empty_operator_overrides_connection(
        self, mock_get_security_context
    ):
        mock_get_security_context.return_value = {"readOnlyRootFilesystem": True}
        k = KubernetesPodOperator(
            name="test",
            task_id="task",
            do_xcom_push=True,
            xcom_sidecar_container_security_context={},
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert self.sanitize_for_serialization(pod.spec.containers[1].security_context) == {}

    def test_image_pull_policy_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
            image_pull_policy="Always",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].image_pull_policy == "Always"

    def test_termination_message_policy_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
            termination_message_policy="FallbackToLogsOnError",
        )

        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].termination_message_policy == "FallbackToLogsOnError"

    def test_termination_message_policy_default_value_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
        )

        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[0].termination_message_policy == "File"

    def test_runtime_class_name_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
            runtime_class_name="gvisor",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.runtime_class_name == "gvisor"

    def test_runtime_class_name_default_value_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.runtime_class_name is None

    def test_termination_grace_period_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
            termination_grace_period=300,
        )

        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.termination_grace_period_seconds == 300

    def test_termination_grace_period_default_value_correctly_set(self):
        k = KubernetesPodOperator(
            task_id="task",
        )

        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.termination_grace_period_seconds is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("task_kwargs", "base_container_fail", "expect_to_delete_pod"),
        [
            ({"on_finish_action": "delete_pod"}, True, True),
            ({"on_finish_action": "delete_pod"}, False, True),
            ({"on_finish_action": "keep_pod"}, False, False),
            ({"on_finish_action": "keep_pod"}, True, False),
            ({"on_finish_action": "delete_succeeded_pod"}, False, True),
            ({"on_finish_action": "delete_succeeded_pod"}, True, False),
            ({"on_finish_action": "delete_active_pod"}, True, True),
            ({"on_finish_action": "delete_active_pod"}, False, True),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.is_istio_enabled", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_pod_with_istio_delete_after_await_container_error(
        self,
        find_pod_mock,
        is_istio_enabled_mock,
        delete_pod_mock,
        task_kwargs,
        base_container_fail,
        expect_to_delete_pod,
    ):
        """
        When KPO fails unexpectedly during await_container, we should still try to delete the pod,
        and the pod we try to delete should be the one returned from find_pod earlier.
        """
        sidecar = MagicMock(spec=["name", "namespace", "image", "args", "state"])
        sidecar.name = "istio-proxy"
        sidecar.namespace = "default"
        sidecar.image = "istio/proxyv2:1.18.2"
        sidecar.args = []
        sidecar.state.running = True

        cont_status_1 = MagicMock(spec=["name", "state"])
        cont_status_1.name = "base"
        cont_status_1.state.running = False
        cont_status_1.state.terminated.exit_code = 0
        if base_container_fail:
            cont_status_1.state.terminated.exit_code = 1
            cont_status_1.state.terminated.message = "my-failure"

        cont_status_2 = MagicMock(spec=["name", "state"])
        cont_status_2.name = "istio-proxy"
        cont_status_2.state.running = True
        cont_status_2.state.terminated = False

        self.await_pod_mock.return_value.spec.containers = [sidecar, cont_status_1, cont_status_2]
        self.await_pod_mock.return_value.status.phase = "Running"
        self.await_pod_mock.return_value.status.container_statuses = [cont_status_1, cont_status_2]
        self.await_pod_mock.return_value.metadata.name = "pod-with-istio-sidecar"
        self.await_pod_mock.return_value.metadata.namespace = "default"

        find_pod_mock.return_value.spec.containers = [sidecar, cont_status_1, cont_status_2]
        find_pod_mock.return_value.status.phase = "Running"
        find_pod_mock.return_value.status.container_statuses = [cont_status_1, cont_status_2]
        find_pod_mock.return_value.metadata.name = "pod-with-istio-sidecar"
        find_pod_mock.return_value.metadata.namespace = "default"

        k = KubernetesPodOperator(task_id="task", **task_kwargs)

        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

        if base_container_fail:
            self.await_pod_mock.side_effect = AirflowException("fake failure")
            with pytest.raises(AirflowException, match="my-failure"):
                k.execute(context=context)
        else:
            k.execute(context=context)

        if expect_to_delete_pod:
            assert k.is_istio_enabled(find_pod_mock.return_value)
            expected_pod = (
                find_pod_mock.return_value if base_container_fail else self.await_pod_mock.return_value
            )
            delete_pod_mock.assert_called_with(k.pod_manager, expected_pod)
        else:
            delete_pod_mock.assert_not_called()

    @pytest.mark.parametrize(
        ("base_container_exit_code", "expect_failure"),
        [
            pytest.param(0, False, id="base-succeeded"),
            pytest.param(1, True, id="base-failed"),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_cleanup_with_xcom_sidecar_uses_base_container_status(
        self,
        find_pod_mock,
        delete_pod_mock,
        mock_await_xcom_sidecar,
        mock_extract_xcom,
        base_container_exit_code,
        expect_failure,
    ):
        """
        When do_xcom_push=True, cleanup should determine success/failure based on
        the base container's exit status, not the pod phase. The xcom sidecar may
        keep the pod in Running phase after the base container completes.
        """
        mock_extract_xcom.return_value = "{}"
        mock_await_xcom_sidecar.return_value = None

        base_status = MagicMock(spec=["name", "state"])
        base_status.name = "base"
        base_status.state.terminated.exit_code = base_container_exit_code
        base_status.state.terminated.message = "task failed" if base_container_exit_code else None

        xcom_sidecar_status = MagicMock(spec=["name", "state"])
        xcom_sidecar_status.name = "airflow-xcom-sidecar"
        xcom_sidecar_status.state.running = True
        xcom_sidecar_status.state.terminated = None

        # Pod is still Running because xcom sidecar is alive
        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_status, xcom_sidecar_status]
        remote_pod.metadata.name = "pod-with-xcom-sidecar"
        remote_pod.metadata.namespace = "default"
        remote_pod.spec.containers = [MagicMock(spec=["name"]), MagicMock(spec=["name"])]

        self.await_pod_mock.return_value = remote_pod
        find_pod_mock.return_value = remote_pod

        k = KubernetesPodOperator(
            task_id="task",
            do_xcom_push=True,
        )

        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

        if expect_failure:
            with pytest.raises(AirflowException, match="task failed"):
                k.execute(context=context)
        else:
            k.execute(context=context)

    @pytest.mark.parametrize(
        ("task_kwargs", "should_be_deleted"),
        [
            pytest.param({}, True, id="default"),  # default values
            pytest.param({"on_finish_action": "delete_pod"}, True, id="delete-pod"),
            pytest.param({"on_finish_action": "delete_succeeded_pod"}, False, id="delete-succeeded-pod"),
            pytest.param({"on_finish_action": "keep_pod"}, False, id="keep-pod"),
            pytest.param({"on_finish_action": "delete_active_pod"}, False, id="delete-active-pod"),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    def test_pod_delete_after_await_container_error(
        self, find_pod_mock, delete_pod_mock, task_kwargs, should_be_deleted
    ):
        """
        When KPO fails unexpectedly during await_container, we should still try to delete the pod,
        and the pod we try to delete should be the one returned from find_pod earlier.
        """
        cont_status = MagicMock(spec=["name", "state"])
        cont_status.name = "base"
        cont_status.state.terminated.message = "my-failure"
        find_pod_mock.return_value.status.container_statuses = [cont_status]
        k = KubernetesPodOperator(task_id="task", **task_kwargs)
        self.await_pod_mock.side_effect = AirflowException("fake failure")
        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)
        with pytest.raises(AirflowException, match="my-failure"):
            k.execute(context=context)
        if should_be_deleted:
            delete_pod_mock.assert_called_with(k.pod_manager, find_pod_mock.return_value)
        else:
            delete_pod_mock.assert_not_called()

    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.await_init_containers_completion", autospec=True)
    def test_execute_sync_checks_pod_start_before_following_init_container_logs(
        self, await_init_mock, find_pod_mock, delete_pod_mock
    ):
        """Pod start is awaited before following init-container logs, so a Pending pod hits the
        startup timeout instead of blocking forever in the init-log wait loop."""
        find_pod_mock.return_value.status.phase = PodPhase.SUCCEEDED
        self.await_start_mock.side_effect = PodLaunchTimeoutException("Pod took too long to start")
        k = KubernetesPodOperator(task_id="task", init_container_logs=["init-container"])
        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

        with pytest.raises(PodLaunchTimeoutException, match="too long to start"):
            k.execute(context=context)

        await_init_mock.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("should_fail", [True, False])
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    def test_pod_delete_not_called_when_creation_fails(self, delete_pod_mock, should_fail):
        """
        When pod creation fails, we never get a read of the remote pod.  In this case we don't attempt
        to delete the pod.
        """
        k = KubernetesPodOperator(
            task_id="task",
            on_finish_action="delete_pod",
        )

        if should_fail:
            self.create_mock.side_effect = AirflowException("fake failure")
        else:
            self.await_pod_mock.return_value.status.phase = "Succeeded"

        cm = pytest.raises(AirflowException) if should_fail else nullcontext()
        with cm:
            self.run_pod(k)

        if should_fail:
            delete_pod_mock.assert_not_called()
        else:
            delete_pod_mock.assert_called()

    @pytest.mark.parametrize("randomize", [True, False])
    def test_provided_pod_name(self, randomize):
        name_base = "test"
        k = KubernetesPodOperator(
            name=name_base,
            random_name_suffix=randomize,
            task_id="task",
        )
        context = create_context(k)
        pod = k.build_pod_request_obj(context)

        if randomize:
            assert pod.metadata.name.startswith(name_base)
            assert pod.metadata.name != name_base
        else:
            assert pod.metadata.name == name_base

    @pytest.fixture
    def pod_spec(self):
        return k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="hello", labels={"foo": "bar"}, namespace="podspecnamespace"),
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        image="ubuntu:16.04",
                        command=["something"],
                    )
                ]
            ),
        )

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_full_pod_spec(self, randomize_name, pod_spec):
        pod_spec_name_base = pod_spec.metadata.name

        k = KubernetesPodOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            full_pod_spec=pod_spec,
        )
        context = create_context(k)
        pod = k.build_pod_request_obj(context)

        if randomize_name:
            assert pod.metadata.name.startswith(pod_spec_name_base)
            assert pod.metadata.name != pod_spec_name_base
        else:
            assert pod.metadata.name == pod_spec_name_base
        assert pod.metadata.namespace == pod_spec.metadata.namespace
        assert pod.spec.containers[0].image == pod_spec.spec.containers[0].image
        assert pod.spec.containers[0].command == pod_spec.spec.containers[0].command
        # Check labels are added from pod_template_file and
        # the pod identifying labels including Airflow version
        assert pod.metadata.labels == {
            "foo": "bar",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
            "run_id": "test",
        }

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_full_pod_spec_kwargs(self, randomize_name, pod_spec):
        # kwargs take precedence, however
        image = "some.custom.image:andtag"
        name_base = "world"
        k = KubernetesPodOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            full_pod_spec=pod_spec,
            name=name_base,
            image=image,
            labels={"hello": "world"},
        )
        pod = k.build_pod_request_obj(create_context(k))

        # make sure the kwargs takes precedence (and that name is randomized when expected)
        if randomize_name:
            assert pod.metadata.name.startswith(name_base)
            assert pod.metadata.name != name_base
        else:
            assert pod.metadata.name == name_base
        assert pod.spec.containers[0].image == image
        # Check labels are added from pod_template_file, the operator itself and
        # the pod identifying labels including Airflow version
        assert pod.metadata.labels == {
            "foo": "bar",
            "hello": "world",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
            "run_id": "test",
        }

    @pytest.fixture
    def pod_template_file(self, tmp_path):
        pod_template_yaml = """
            apiVersion: v1
            kind: Pod
            metadata:
              name: hello
              namespace: templatenamespace
              labels:
                foo: bar
            spec:
              serviceAccountName: foo
              automountServiceAccountToken: false
              affinity:
                nodeAffinity:
                  requiredDuringSchedulingIgnoredDuringExecution:
                    nodeSelectorTerms:
                    - matchExpressions:
                      - key: kubernetes.io/role
                        operator: In
                        values:
                        - foo
                        - bar
                  preferredDuringSchedulingIgnoredDuringExecution:
                  - weight: 1
                    preference:
                      matchExpressions:
                      - key: kubernetes.io/role
                        operator: In
                        values:
                        - foo
                        - bar
              containers:
                - name: base
                  image: ubuntu:16.04
                  imagePullPolicy: Always
                  command:
                    - something
        """

        tpl_file = tmp_path / "template.yaml"
        tpl_file.write_text(pod_template_yaml)

        return tpl_file

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_pod_template_file(self, randomize_name, pod_template_file):
        k = KubernetesPodOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            pod_template_file=pod_template_file,
        )
        pod = k.build_pod_request_obj(create_context(k))

        if randomize_name:
            assert pod.metadata.name.startswith("hello")
            assert pod.metadata.name != "hello"
        else:
            assert pod.metadata.name == "hello"
        # Check labels are added from pod_template_file and
        # the pod identifying labels including Airflow version
        assert pod.metadata.labels == {
            "foo": "bar",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
            "run_id": "test",
        }
        assert pod.metadata.namespace == "templatenamespace"
        assert pod.spec.containers[0].image == "ubuntu:16.04"
        assert pod.spec.containers[0].image_pull_policy == "Always"
        assert pod.spec.containers[0].command == ["something"]
        assert pod.spec.service_account_name == "foo"
        assert not pod.spec.automount_service_account_token

        affinity = {
            "node_affinity": {
                "preferred_during_scheduling_ignored_during_execution": [
                    {
                        "preference": {
                            "match_expressions": [
                                {"key": "kubernetes.io/role", "operator": "In", "values": ["foo", "bar"]}
                            ],
                            "match_fields": None,
                        },
                        "weight": 1,
                    }
                ],
                "required_during_scheduling_ignored_during_execution": {
                    "node_selector_terms": [
                        {
                            "match_expressions": [
                                {"key": "kubernetes.io/role", "operator": "In", "values": ["foo", "bar"]}
                            ],
                            "match_fields": None,
                        }
                    ]
                },
            },
            "pod_affinity": None,
            "pod_anti_affinity": None,
        }

        assert pod.spec.affinity.to_dict() == affinity

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_pod_template_file_kwargs_override(self, randomize_name, pod_template_file):
        # kwargs take precedence, however
        image = "some.custom.image:andtag"
        name_base = "world"
        k = KubernetesPodOperator(
            task_id="task",
            pod_template_file=pod_template_file,
            name=name_base,
            random_name_suffix=randomize_name,
            image=image,
            labels={"hello": "world"},
        )
        pod = k.build_pod_request_obj(create_context(k))

        # make sure the kwargs takes precedence (and that name is randomized when expected)
        if randomize_name:
            assert pod.metadata.name.startswith(name_base)
            assert pod.metadata.name != name_base
        else:
            assert pod.metadata.name == name_base
        assert pod.spec.containers[0].image == image
        # Check labels are added from pod_template_file, the operator itself and
        # the pod identifying labels including Airflow version
        assert pod.metadata.labels == {
            "foo": "bar",
            "hello": "world",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
            "run_id": "test",
        }

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_pod_template_dict(self, randomize_name):
        templated_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                namespace="templatenamespace",
                name="hello",
                labels={"release": "stable"},
            ),
            spec=k8s.V1PodSpec(
                containers=[],
                init_containers=[
                    k8s.V1Container(
                        name="git-clone",
                        image="registry.k8s.io/git-sync:v3.1.1",
                        args=[
                            "--repo=git@github.com:airflow/some_repo.git",
                            "--branch={{ params.get('repo_branch', 'master') }}",
                        ],
                    ),
                ],
            ),
        )
        k = KubernetesPodOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            pod_template_dict=pod_generator.PodGenerator.serialize_pod(templated_pod),
            labels={"hello": "world"},
        )

        # render templated fields before checking generated pod spec
        k.render_template_fields(context={"params": {"repo_branch": "test_branch"}})
        pod = k.build_pod_request_obj(create_context(k))

        if randomize_name:
            assert pod.metadata.name.startswith("hello")
            assert pod.metadata.name != "hello"
        else:
            assert pod.metadata.name == "hello"

        assert pod.metadata.labels == {
            "hello": "world",
            "release": "stable",
            "dag_id": "dag",
            "kubernetes_pod_operator": "True",
            "task_id": "task",
            "try_number": mock.ANY,
            "airflow_version": mock.ANY,
            "airflow_kpo_in_cluster": str(k.hook.is_in_cluster),
            "run_id": "test",
        }

        assert pod.spec.init_containers[0].name == "git-clone"
        assert pod.spec.init_containers[0].image == "registry.k8s.io/git-sync:v3.1.1"
        assert pod.spec.init_containers[0].args == [
            "--repo=git@github.com:airflow/some_repo.git",
            "--branch=test_branch",
        ]

    @patch(f"{POD_MANAGER_CLASS}.fetch_container_logs", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", new=MagicMock)
    def test_no_handle_failure_on_success(self, fetch_container_mock):
        name_base = "test"

        k = KubernetesPodOperator(name=name_base, task_id="task")

        fetch_container_mock.return_value = None
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock

        # assert does not raise
        self.run_pod(k)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("randomize", [True, False])
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", new=MagicMock)
    @patch(f"{POD_MANAGER_CLASS}.fetch_requested_container_logs", autospec=True)
    def test_name_normalized_on_execution(self, fetch_container_mock, randomize):
        name_base = "test_extra-123"
        normalized_name = "test-extra-123"

        k = KubernetesPodOperator(
            name=name_base,
            random_name_suffix=randomize,
            task_id="task",
            get_logs=False,
        )

        pod, _ = self.run_pod(k)
        if randomize:
            # To avoid
            assert isinstance(pod.metadata.name, str)
            assert pod.metadata.name.startswith(normalized_name)
            assert k.name.startswith(normalized_name)
        else:
            assert pod.metadata.name == normalized_name
            assert k.name == normalized_name

    @pytest.mark.parametrize("name", ["name@extra", "a" * 300], ids=["bad", "long"])
    def test_name_validation_on_execution(self, name):
        k = KubernetesPodOperator(
            name=name,
            task_id="task",
        )

        with pytest.raises((ValueError, AirflowException), match="has to be"):
            self.run_pod(k)

    def test_create_with_affinity(self):
        affinity = {
            "nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [
                    {
                        "weight": 1,
                        "preference": {
                            "matchExpressions": [{"key": "disktype", "operator": "In", "values": ["ssd"]}]
                        },
                    }
                ]
            }
        }

        k = KubernetesPodOperator(
            task_id="task",
            affinity=affinity,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.affinity, k8s.V1Affinity)
        assert sanitized_pod["spec"]["affinity"] == affinity

        k8s_api_affinity = k8s.V1Affinity(
            node_affinity=k8s.V1NodeAffinity(
                preferred_during_scheduling_ignored_during_execution=[
                    k8s.V1PreferredSchedulingTerm(
                        weight=1,
                        preference=k8s.V1NodeSelectorTerm(
                            match_expressions=[
                                k8s.V1NodeSelectorRequirement(key="disktype", operator="In", values=["ssd"])
                            ]
                        ),
                    )
                ]
            ),
        )

        _clear_all_db_objects()

        k = KubernetesPodOperator(
            task_id="task",
            affinity=k8s_api_affinity,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.affinity, k8s.V1Affinity)
        assert sanitized_pod["spec"]["affinity"] == affinity

    def test_tolerations(self):
        k8s_api_tolerations = [k8s.V1Toleration(key="key", operator="Equal", value="value")]

        tolerations = [{"key": "key", "operator": "Equal", "value": "value"}]

        k = KubernetesPodOperator(
            task_id="task",
            tolerations=tolerations,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.tolerations[0], k8s.V1Toleration)
        assert sanitized_pod["spec"]["tolerations"] == tolerations

        _clear_all_db_objects()

        k = KubernetesPodOperator(
            task_id="task",
            tolerations=k8s_api_tolerations,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.tolerations[0], k8s.V1Toleration)
        assert sanitized_pod["spec"]["tolerations"] == tolerations

    def test_node_selector(self):
        node_selector = {"beta.kubernetes.io/os": "linux"}

        k = KubernetesPodOperator(
            task_id="task",
            node_selector=node_selector,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.node_selector, dict)
        assert sanitized_pod["spec"]["nodeSelector"] == node_selector

    def test_automount_service_account_token(self):
        automount_service_account_token = False

        k = KubernetesPodOperator(
            task_id="task",
            automount_service_account_token=automount_service_account_token,
        )

        pod = k.build_pod_request_obj(create_context(k))
        sanitized_pod = self.sanitize_for_serialization(pod)
        assert isinstance(pod.spec.automount_service_account_token, bool)
        assert sanitized_pod["spec"]["automountServiceAccountToken"] == automount_service_account_token

    @pytest.mark.asyncio
    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    def test_push_xcom_pod_info(
        self, mock_await_xcom_sidecar_container_start, mock_extract_xcom, do_xcom_push
    ):
        """pod name and namespace are *always* pushed; do_xcom_push only controls xcom sidecar"""
        mock_extract_xcom.return_value = "{}"
        mock_await_xcom_sidecar_container_start.return_value = None
        k = KubernetesPodOperator(
            task_id="task",
            do_xcom_push=do_xcom_push,
        )

        pod, _ = self.run_pod(k)
        if AIRFLOW_V_3_0_PLUS:
            if AIRFLOW_V_3_1_PLUS:
                with create_session() as session:
                    pod_name_query = XCom.get_many(
                        run_id=self.dag_run.run_id, task_ids="task", key="pod_name"
                    )
                    pod_name = session.execute(
                        pod_name_query.with_only_columns(
                            pod_name_query.column_descriptions[0]["entity"].value
                        )
                    ).first()
                    pod_namespace_query = XCom.get_many(
                        run_id=self.dag_run.run_id, task_ids="task", key="pod_namespace"
                    )
                    pod_namespace = session.execute(
                        pod_namespace_query.with_only_columns(
                            pod_namespace_query.column_descriptions[0]["entity"].value
                        )
                    ).first()
            else:
                pod_name = XCom.get_many(run_id=self.dag_run.run_id, task_ids="task", key="pod_name").first()
                pod_namespace = XCom.get_many(
                    run_id=self.dag_run.run_id, task_ids="task", key="pod_namespace"
                ).first()
            pod_name = XCom.deserialize_value(pod_name)
            pod_namespace = XCom.deserialize_value(pod_namespace)
        else:
            pod_name = XCom.get_one(run_id=self.dag_run.run_id, task_id="task", key="pod_name")
            pod_namespace = XCom.get_one(run_id=self.dag_run.run_id, task_id="task", key="pod_namespace")

        assert pod_name == pod.metadata.name
        assert pod_namespace == pod.metadata.namespace

    @pytest.mark.asyncio
    @patch(HOOK_CLASS, new=MagicMock)
    def test_previous_pods_ignored_for_reattached(self):
        """
        When looking for pods to possibly reattach to,
        ignore pods from previous tries that were properly finished
        """
        k = KubernetesPodOperator(
            namespace="default",
            task_id="task",
        )
        self.run_pod(k)
        _, kwargs = k.client.list_namespaced_pod.call_args
        assert "already_checked!=True" in kwargs["label_selector"]

    @patch(KUB_OP_PATH.format("find_pod"), autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.patch_already_checked", autospec=True)
    def test_mark_checked_unexpected_exception(
        self, mock_patch_already_checked, mock_delete_pod, find_pod_mock
    ):
        """If we aren't deleting pods and have an exception, mark it so we don't reattach to it"""
        k = KubernetesPodOperator(
            task_id="task",
            on_finish_action="keep_pod",
        )
        found_pods = [MagicMock(spec=k8s.V1Pod()), MagicMock(spec=k8s.V1Pod()), MagicMock(spec=k8s.V1Pod())]
        find_pod_mock.side_effect = [None] + found_pods
        self.await_pod_mock.side_effect = AirflowException("oops")
        context = create_context(k, persist_to_db=True)
        with pytest.raises(AirflowException):
            k.execute(context=context)
        mock_patch_already_checked.assert_called_once()
        mock_delete_pod.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    def test_wait_for_xcom_sidecar_iff_push_xcom(self, mock_await, mock_extract_xcom, do_xcom_push):
        """Assert we wait for xcom sidecar container if and only if we push xcom."""
        mock_extract_xcom.return_value = "{}"
        mock_await.return_value = None
        k = KubernetesPodOperator(
            task_id="task",
            do_xcom_push=do_xcom_push,
        )
        self.run_pod(k)
        if do_xcom_push:
            mock_await.assert_called_once()
        else:
            mock_await.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("task_kwargs", "should_fail", "should_be_deleted"),
        [
            ({}, False, True),
            ({}, True, True),
            ({"on_finish_action": "keep_pod"}, False, False),
            ({"on_finish_action": "keep_pod"}, True, False),
            ({"on_finish_action": "delete_pod"}, False, True),
            ({"on_finish_action": "delete_pod"}, True, True),
            ({"on_finish_action": "delete_succeeded_pod"}, False, True),
            ({"on_finish_action": "delete_succeeded_pod"}, True, False),
            ({"on_finish_action": "delete_active_pod"}, False, False),
            ({"on_finish_action": "delete_active_pod"}, True, False),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.delete_pod", autospec=True)
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.patch_already_checked", autospec=True)
    def test_mark_checked_if_not_deleted(
        self, mock_patch_already_checked, mock_delete_pod, task_kwargs, should_fail, should_be_deleted
    ):
        """If we aren't deleting pods mark "checked" if the task completes (successful or otherwise)"""
        dag = DAG("hello2", schedule=None, start_date=pendulum.now())
        k = KubernetesPodOperator(
            task_id="task",
            dag=dag,
            **task_kwargs,
        )
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Failed" if should_fail else "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock
        context = create_context(k, persist_to_db=True)
        if should_fail:
            with pytest.raises(AirflowException):
                k.execute(context=context)
        else:
            k.execute(context=context)
        if should_fail or not should_be_deleted:
            mock_patch_already_checked.assert_called_once()
        else:
            mock_patch_already_checked.assert_not_called()
        if should_be_deleted:
            mock_delete_pod.assert_called_once()
        else:
            mock_delete_pod.assert_not_called()

    @patch(HOOK_CLASS, new=MagicMock)
    def test_patch_already_checked(self):
        """Make sure we patch the pods with the right label"""
        k = KubernetesPodOperator(task_id="task", namespace="default")
        pod = k.build_pod_request_obj()
        k.patch_already_checked(pod)
        k.client.patch_namespaced_pod.assert_called_once_with(
            name=pod.metadata.name,
            namespace=pod.metadata.namespace,
            body={"metadata": {"labels": {"already_checked": "True"}}},
        )

    def test_task_id_as_name(self):
        k = KubernetesPodOperator(
            task_id=".hi.-_09HI",
            random_name_suffix=False,
        )
        pod = k.build_pod_request_obj({})
        assert pod.metadata.name == "hi-09hi"

    def test_task_id_as_name_with_suffix(self):
        k = KubernetesPodOperator(
            task_id=".hi.-_09HI",
            random_name_suffix=True,
        )
        pod = k.build_pod_request_obj({})
        expected = "hi-09hi"
        assert pod.metadata.name[: len(expected)] == expected
        assert re.match(rf"{expected}-[a-z0-9]{{8}}", pod.metadata.name) is not None

    def test_task_id_as_name_with_suffix_very_long(self):
        k = KubernetesPodOperator(
            task_id="a" * 250,
            random_name_suffix=True,
        )
        pod = k.build_pod_request_obj({})
        assert (
            re.match(
                r"a{54}-[a-z0-9]{8}",
                pod.metadata.name,
            )
            is not None
        )

    def test_task_id_as_name_dag_id_is_ignored(self):
        dag = DAG(dag_id="this_is_a_dag_name", schedule=None, start_date=pendulum.now())
        k = KubernetesPodOperator(
            task_id="a_very_reasonable_task_name",
            dag=dag,
        )
        pod = k.build_pod_request_obj({})
        assert re.match(r"a-very-reasonable-task-name-[a-z0-9-]+", pod.metadata.name) is not None

    @pytest.mark.parametrize(
        ("labels", "expected"),
        [
            pytest.param({}, {}, id="empty"),
            pytest.param(
                {"a": None, "b": "value", "c": None}, {"a": "", "b": "value", "c": ""}, id="with-none"
            ),
            pytest.param(
                {"empty_str": "", "zero": 0, "false": False, "none": None},
                {"empty_str": "", "zero": 0, "false": False, "none": ""},
                id="preserve-other-values",
            ),
        ],
    )
    def test_normalize_labels_dict(self, labels, expected):
        """normalize_labels_dict should transform only None values to empty strings and preserve others"""
        from airflow.providers.cncf.kubernetes.operators.pod import _normalize_labels_dict

        normalized = _normalize_labels_dict(labels)
        assert normalized == expected

    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    def test_xcom_push_failed_pod(self, mock_await, mock_extract_xcom):
        """Tests that an xcom is pushed after a pod failed but xcom output exists."""
        k = KubernetesPodOperator(task_id="task", on_finish_action="delete_pod", do_xcom_push=True)

        self.await_pod_mock.return_value.status.phase = "Failed"
        self.await_pod_mock.return_value.metadata.name = "pod"
        self.await_pod_mock.return_value.metadata.namespace = "default"
        mock_extract_xcom.return_value = '{"Test key": "Test value"}'
        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

        with pytest.raises(AirflowException):
            k.execute(context=context)

        context["ti"].xcom_push.assert_called_with(XCOM_RETURN_KEY, {"Test key": "Test value"})

    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    def test_xcom_push_failed_pod_fans_out_for_multiple_outputs(self, mock_await, mock_extract_xcom):
        """On the sync failure path, ``multiple_outputs=True`` must fan the sidecar dict out
        into per-key XComs in addition to the ``return_value`` push — matching the task runner
        behaviour applied on the success path.
        """
        k = KubernetesPodOperator(
            task_id="task", on_finish_action="delete_pod", do_xcom_push=True, multiple_outputs=True
        )

        self.await_pod_mock.return_value.status.phase = "Failed"
        self.await_pod_mock.return_value.metadata.name = "pod"
        self.await_pod_mock.return_value.metadata.namespace = "default"
        sidecar_output = {"export_arn": "arn:aws:dynamodb:::export/x", "s3_uri": "s3://b/p"}
        mock_extract_xcom.return_value = json.dumps(sidecar_output)
        context = create_context(k)
        context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

        with pytest.raises(AirflowException):
            k.execute(context=context)

        pushed_values = [call.args for call in context["ti"].xcom_push.call_args_list]
        assert ("export_arn", "arn:aws:dynamodb:::export/x") in pushed_values
        assert ("s3_uri", "s3://b/p") in pushed_values
        assert (XCOM_RETURN_KEY, sidecar_output) in pushed_values

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kwargs", "actual_exit_code", "expected_exc"),
        [
            ({}, 0, None),
            ({}, 100, AirflowException),
            ({}, 101, AirflowException),
            ({"skip_on_exit_code": None}, 0, None),
            ({"skip_on_exit_code": None}, 100, AirflowException),
            ({"skip_on_exit_code": None}, 101, AirflowException),
            ({"skip_on_exit_code": 100}, 0, None),
            ({"skip_on_exit_code": 100}, 100, AirflowSkipException),
            ({"skip_on_exit_code": 100}, 101, AirflowException),
            ({"skip_on_exit_code": 0}, 0, AirflowSkipException),
            ({"skip_on_exit_code": [100]}, 0, None),
            ({"skip_on_exit_code": [100]}, 100, AirflowSkipException),
            ({"skip_on_exit_code": [100]}, 101, AirflowException),
            ({"skip_on_exit_code": [100, 102]}, 101, AirflowException),
            ({"skip_on_exit_code": (100,)}, 0, None),
            ({"skip_on_exit_code": (100,)}, 100, AirflowSkipException),
            ({"skip_on_exit_code": (100,)}, 101, AirflowException),
        ],
    )
    def test_task_skip_when_pod_exit_with_certain_code(self, kwargs, actual_exit_code, expected_exc):
        """Tests that an AirflowSkipException is raised when the container exits with the skip_on_exit_code"""
        k = KubernetesPodOperator(task_id="task", on_finish_action="delete_pod", **kwargs)

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = k.base_container_name
        base_container.state.terminated.exit_code = actual_exit_code
        sidecar_container = MagicMock(spec=["name", "state"])
        sidecar_container.name = "airflow-xcom-sidecar"
        sidecar_container.state.terminated.exit_code = 0
        self.await_pod_mock.return_value.status.container_statuses = [base_container, sidecar_container]
        self.await_pod_mock.return_value.status.phase = "Succeeded" if actual_exit_code == 0 else "Failed"

        if expected_exc is None:
            self.run_pod(k)
        else:
            with pytest.raises(expected_exc):
                self.run_pod(k)

    @pytest.mark.asyncio
    @patch(f"{POD_MANAGER_CLASS}.extract_xcom", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.fetch_requested_container_logs", autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_get_logs_but_not_for_base_container(
        self,
        hook_mock,
        mock_fetch_log,
        mock_await_container_completion,
        mock_await_xcom_sidecar,
        mock_extract_xcom,
    ):
        hook_mock.return_value.get_xcom_sidecar_container_image.return_value = None
        hook_mock.return_value.get_xcom_sidecar_container_resources.return_value = None
        hook_mock.return_value.get_xcom_sidecar_container_security_context.return_value = None
        hook_mock.return_value.core_v1_client = MagicMock(
            spec=["list_namespaced_pod", "read_namespaced_pod", "delete_namespaced_pod"]
        )
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=True,
            container_logs=["some_init_container"],
            get_logs=True,
        )
        mock_extract_xcom.return_value = "{}"
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        base_container_status = MagicMock(
            spec=["name", "state", "image", "image_id", "ready", "restart_count"]
        )
        base_container_status.name = "base"
        base_container_status.state.terminated.exit_code = 0
        remote_pod_mock.status.container_statuses = [base_container_status]
        remote_pod_mock.status.init_container_statuses = None
        self.await_pod_mock.return_value = remote_pod_mock
        pod, _ = self.run_pod(k)

        # check that the base container is not included in the logs
        mock_fetch_log.assert_called_once_with(
            k.pod_manager,
            pod=pod,
            containers=["some_init_container"],
            follow_logs=True,
            container_name_log_prefix_enabled=True,
            log_formatter=None,
        )
        # check that KPO waits for the base container to complete before proceeding to extract XCom
        mock_await_container_completion.assert_called_once_with(
            k.pod_manager, pod=pod, container_name="base", polling_time=1
        )
        # check that we wait for the xcom sidecar to start before extracting XCom
        mock_await_xcom_sidecar.assert_called_once_with(k.pod_manager, pod=pod)

    @pytest.mark.parametrize(
        ("container_logs", "should_await_base"),
        [
            pytest.param("base", False, id="base-as-string"),
            pytest.param("base2", True, id="base-is-substring-of-other-container"),
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.fetch_requested_container_logs", autospec=True)
    def test_string_container_logs_matches_base_container_by_name_not_substring(
        self, mock_fetch_log, mock_await_container_completion, container_logs, should_await_base
    ):
        k = KubernetesPodOperator(task_id="task", get_logs=True, container_logs=container_logs)
        pod, _ = self.run_pod(k)

        if should_await_base:
            mock_await_container_completion.assert_called_once_with(
                k.pod_manager, pod=pod, container_name="base", polling_time=1
            )
        else:
            mock_await_container_completion.assert_not_called()

    @patch(HOOK_CLASS, new=MagicMock)
    @patch(KUB_OP_PATH.format("find_pod"), autospec=True)
    def test_execute_sync_callbacks(self, find_pod_mock):
        from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode

        from unit.cncf.kubernetes.test_callbacks import (
            MockKubernetesPodOperatorCallback,
            MockWrapper,
        )

        MockWrapper.reset()
        mock_callbacks = MockWrapper.mock_callbacks
        found_pods = [V1Pod(), V1Pod(), V1Pod()]
        find_pod_mock.side_effect = [None] + found_pods

        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
            callbacks=MockKubernetesPodOperatorCallback,
        )
        _, context = self.run_pod(k)

        # check on_sync_client_creation callback
        mock_callbacks.on_sync_client_creation.assert_called_once()
        assert mock_callbacks.on_sync_client_creation.call_args.kwargs == {"client": k.client, "operator": k}

        # check on_pod_manifest_created callback
        mock_callbacks.on_pod_manifest_created.assert_called_once()

        # check on_pod_creation callback
        mock_callbacks.on_pod_creation.assert_called_once()
        assert mock_callbacks.on_pod_creation.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[0],
            "operator": k,
            "context": context,
        }

        # check on_pod_starting callback
        mock_callbacks.on_pod_starting.assert_called_once()
        assert mock_callbacks.on_pod_starting.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[1],
            "operator": k,
            "context": context,
        }

        # check on_pod_completion callback
        mock_callbacks.on_pod_completion.assert_called_once()
        assert mock_callbacks.on_pod_completion.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[2],
            "operator": k,
            "context": context,
        }

        mock_callbacks.on_pod_teardown.assert_called_once()
        assert mock_callbacks.on_pod_teardown.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[2],
            "operator": k,
            "context": context,
        }

        # check on_pod_cleanup callback
        mock_callbacks.on_pod_cleanup.assert_called_once()
        assert mock_callbacks.on_pod_cleanup.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": k.pod,
            "operator": k,
            "context": context,
        }

    @pytest.mark.asyncio
    @patch(HOOK_CLASS, new=MagicMock)
    @patch(KUB_OP_PATH.format("find_pod"), autospec=True)
    def test_execute_sync_multiple_callbacks(self, find_pod_mock):
        from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode

        from unit.cncf.kubernetes.test_callbacks import (
            MockKubernetesPodOperatorCallback,
            MockWrapper,
        )

        MockWrapper.reset()
        mock_callbacks = MockWrapper.mock_callbacks
        found_pods = [V1Pod(), V1Pod(), V1Pod()]
        find_pod_mock.side_effect = [None] + found_pods

        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
            callbacks=[MockKubernetesPodOperatorCallback, MockKubernetesPodOperatorCallback],
        )
        _, context = self.run_pod(k)

        # check on_sync_client_creation callback
        assert mock_callbacks.on_sync_client_creation.call_count == 2
        assert mock_callbacks.on_sync_client_creation.call_args.kwargs == {"client": k.client, "operator": k}

        # check on_pod_manifest_created callback
        assert mock_callbacks.on_pod_manifest_created.call_count == 2

        # check on_pod_creation callback
        assert mock_callbacks.on_pod_creation.call_count == 2
        assert mock_callbacks.on_pod_creation.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[0],
            "operator": k,
            "context": context,
        }

        # check on_pod_starting callback
        assert mock_callbacks.on_pod_starting.call_count == 2
        assert mock_callbacks.on_pod_starting.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[1],
            "operator": k,
            "context": context,
        }

        # check on_pod_completion callback
        assert mock_callbacks.on_pod_completion.call_count == 2
        assert mock_callbacks.on_pod_completion.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[2],
            "operator": k,
            "context": context,
        }

        assert mock_callbacks.on_pod_teardown.call_count == 2
        assert mock_callbacks.on_pod_teardown.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": found_pods[2],
            "operator": k,
            "context": context,
        }

        # check on_pod_cleanup callback
        assert mock_callbacks.on_pod_cleanup.call_count == 2
        assert mock_callbacks.on_pod_cleanup.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": k.pod,
            "operator": k,
            "context": context,
        }

    @patch(HOOK_CLASS, new=MagicMock)
    def test_execute_async_callbacks(self):
        from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode

        from unit.cncf.kubernetes.test_callbacks import (
            MockKubernetesPodOperatorCallback,
            MockWrapper,
        )

        MockWrapper.reset()
        mock_callbacks = MockWrapper.mock_callbacks
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock

        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
            callbacks=MockKubernetesPodOperatorCallback,
        )
        context = create_context(k)

        # ``on_operator_resuming`` sees the pod re-fetched on re-entry, which is a
        # different object from the one ``await_pod_completion`` later returns.
        resumed_pod_mock = MagicMock(spec=k8s.V1Pod())
        k.hook.get_pod.return_value = resumed_pod_mock

        callback_event = {
            "status": "success",
            "message": TEST_SUCCESS_MESSAGE,
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }
        k.trigger_reentry(context=context, event=callback_event)

        # check on_operator_resuming callback
        mock_callbacks.on_operator_resuming.assert_called_once()
        assert mock_callbacks.on_operator_resuming.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": resumed_pod_mock,
            "operator": k,
            "context": context,
            "event": callback_event,
        }

        # check on_pod_cleanup callback
        mock_callbacks.on_pod_cleanup.assert_called_once()
        assert mock_callbacks.on_pod_cleanup.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": remote_pod_mock,
            "operator": k,
            "context": context,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("get_logs", [True, False])
    @patch(f"{POD_MANAGER_CLASS}.fetch_requested_container_logs", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.read_pod", autospec=True)
    def test_await_container_completion_refreshes_properties_on_exception(
        self, mock_read_pod, mock_await_container_completion, fetch_requested_container_logs, get_logs
    ):
        k = KubernetesPodOperator(task_id="task", get_logs=get_logs)
        pod, _ = self.run_pod(k)
        client, hook, pod_manager = k.client, k.hook, k.pod_manager

        # no exception doesn't update properties
        k.await_pod_completion(pod)
        assert client == k.client
        assert hook == k.hook
        assert pod_manager == k.pod_manager

        # exception refreshes properties
        mock_await_container_completion.side_effect = [ApiException(status=401), mock.DEFAULT]
        fetch_requested_container_logs.side_effect = [ApiException(status=401), mock.DEFAULT]
        k.await_pod_completion(pod)

        if get_logs:
            assert len(fetch_requested_container_logs.call_args_list) >= 3
            assert all(
                isinstance(call.args[0], PodManager) for call in fetch_requested_container_logs.call_args_list
            )
            assert all(
                call.kwargs
                == {
                    "pod": pod,
                    "containers": k.container_logs,
                    "follow_logs": True,
                    "container_name_log_prefix_enabled": True,
                    "log_formatter": None,
                }
                for call in fetch_requested_container_logs.call_args_list
            )
        else:
            assert len(mock_await_container_completion.call_args_list) >= 3
            assert all(
                isinstance(call.args[0], PodManager)
                for call in mock_await_container_completion.call_args_list
            )
            assert all(
                call.kwargs == {"pod": pod, "container_name": k.base_container_name, "polling_time": 1}
                for call in mock_await_container_completion.call_args_list
            )
        mock_read_pod.assert_called()
        assert client != k.client
        assert hook != k.hook
        assert pod_manager != k.pod_manager

    @pytest.mark.asyncio
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.read_pod", autospec=True)
    def test_await_container_completion_raises_unauthorized_if_credentials_still_invalid_after_refresh(
        self, mock_read_pod, mock_await_container_completion
    ):
        k = KubernetesPodOperator(task_id="task", get_logs=False)
        pod, _ = self.run_pod(k)
        client, hook, pod_manager = k.client, k.hook, k.pod_manager

        mock_await_container_completion.side_effect = [ApiException(status=401)]
        mock_read_pod.side_effect = [ApiException(status=401)]

        with pytest.raises(ApiException):
            k.await_pod_completion(pod)

        mock_read_pod.assert_called()
        # assert cache was refreshed
        assert client != k.client
        assert hook != k.hook
        assert pod_manager != k.pod_manager

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("side_effect", "exception_type", "expect_exc"),
        [
            ([ApiException(401), mock.DEFAULT], ApiException, True),  # works after one 401
            ([ApiException(401)] * 3 + [mock.DEFAULT], ApiException, True),  # works after 3 retries
            ([ApiException(402)], ApiException, False),  # exc on non-401
            ([ApiException(500)], ApiException, False),  # exc on non-401
            ([Exception], Exception, False),  # exc on different exception
        ],
    )
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    def test_await_container_completion_retries_on_specific_exception(
        self, mock_await_container_completion, side_effect, exception_type, expect_exc
    ):
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=False,
        )
        pod, _ = self.run_pod(k)
        mock_await_container_completion.side_effect = side_effect
        if expect_exc:
            k.await_pod_completion(pod)
        else:
            with pytest.raises(exception_type):
                k.await_pod_completion(pod)
        expected_call_count = len(side_effect)
        assert len(mock_await_container_completion.call_args_list) >= expected_call_count
        assert all(
            isinstance(call.args[0], PodManager) for call in mock_await_container_completion.call_args_list
        )
        assert all(
            call.kwargs == {"pod": pod, "container_name": k.base_container_name, "polling_time": 1}
            for call in mock_await_container_completion.call_args_list
        )

    @pytest.mark.parametrize(
        "on_finish_action",
        [OnFinishAction.KEEP_POD, OnFinishAction.DELETE_ACTIVE_POD, OnFinishAction.DELETE_SUCCEEDED_POD],
    )
    @patch(KUB_OP_PATH.format("patch_already_checked"), autospec=True)
    @patch(KUB_OP_PATH.format("process_pod_deletion"), autospec=True)
    def test_process_duplicate_label_pods__label_patched_if_action_is_not_delete_pod(
        self,
        process_pod_deletion_mock,
        patch_already_checked_mock,
        on_finish_action,
    ):
        now = datetime.datetime.now()
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:22.04",
            cmds=["bash", "-cx"],
            arguments=["echo 12"],
            name="test",
            task_id="task",
            do_xcom_push=False,
            durable=False,
            on_finish_action=on_finish_action,
        )
        context = create_context(k)
        pod_1 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)
        pod_2 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)

        pod_1.status = {"start_time": now}
        pod_2.status = {"start_time": now + datetime.timedelta(seconds=60)}
        pod_2.metadata.labels.update({"try_number": "2"})

        result = k.process_duplicate_label_pods([pod_1, pod_2])

        patch_already_checked_mock.assert_called_once_with(k, pod_1, reraise=False)
        process_pod_deletion_mock.assert_not_called()
        assert result.metadata.name == pod_2.metadata.name

    @pytest.mark.parametrize(
        "on_finish_action", [OnFinishAction.KEEP_POD, OnFinishAction.DELETE_SUCCEEDED_POD]
    )
    @patch(KUB_OP_PATH.format("patch_already_checked"), autospec=True)
    @patch(KUB_OP_PATH.format("process_pod_deletion"), autospec=True)
    def test_process_duplicate_label_pods_with_start_time_none(
        self,
        process_pod_deletion_mock,
        patch_already_checked_mock,
        on_finish_action,
    ):
        now = datetime.datetime.now()
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:22.04",
            cmds=["bash", "-cx"],
            arguments=["echo 12"],
            name="test",
            task_id="task",
            do_xcom_push=False,
            durable=False,
            on_finish_action=on_finish_action,
        )
        context = create_context(k)
        pod_1 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)
        pod_2 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)

        pod_1.status = {"start_time": None}
        pod_2.status = {"start_time": None}
        pod_1.metadata.creation_timestamp = now
        pod_2.metadata.creation_timestamp = now + datetime.timedelta(seconds=60)
        pod_2.metadata.labels.update({"try_number": "2"})

        result = k.process_duplicate_label_pods([pod_1, pod_2])

        patch_already_checked_mock.assert_called_once_with(k, pod_1, reraise=False)
        process_pod_deletion_mock.assert_not_called()
        assert result.metadata.name == pod_2.metadata.name

    @patch(KUB_OP_PATH.format("patch_already_checked"), autospec=True)
    @patch(KUB_OP_PATH.format("process_pod_deletion"), autospec=True)
    def test_process_duplicate_label_pods__pod_removed_if_delete_pod(
        self, process_pod_deletion_mock, patch_already_checked_mock
    ):
        now = datetime.datetime.now()
        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:22.04",
            cmds=["bash", "-cx"],
            arguments=["echo 12"],
            name="test",
            task_id="task",
            do_xcom_push=False,
            durable=False,
            on_finish_action=OnFinishAction.DELETE_POD,
        )
        context = create_context(k)
        pod_1 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)
        pod_2 = k.get_or_create_pod(pod_request_obj=k.build_pod_request_obj(context), context=context)

        pod_1.status = {"start_time": now}
        pod_2.status = {"start_time": now + datetime.timedelta(seconds=60)}
        pod_2.metadata.labels.update({"try_number": "2"})

        result = k.process_duplicate_label_pods([pod_1, pod_2])

        patch_already_checked_mock.assert_called_once_with(k, pod_1, reraise=False)
        process_pod_deletion_mock.assert_called_once_with(k, pod_1)
        assert result.metadata.name == pod_2.metadata.name


_REATTACH_DEPRECATION_MESSAGE_PREFIX = (
    "`reattach_on_restart` is deprecated and will be removed once this provider's "
    "minimum supported Airflow version reaches 3.3. "
)
REATTACH_DEPRECATION_MESSAGE_PRE_3_3 = (
    _REATTACH_DEPRECATION_MESSAGE_PREFIX + "On Airflow 3.3+, use `durable` instead."
)
REATTACH_DEPRECATION_MESSAGE_3_3_PLUS = _REATTACH_DEPRECATION_MESSAGE_PREFIX + "Use `durable` instead."


@pytest.mark.skipif(
    not AIRFLOW_V_3_3_PLUS, reason="durable execution (task_state_store) requires Airflow 3.3+"
)
class TestKubernetesPodOperatorDurableExecution:
    @pytest.fixture(autouse=True)
    def setup_tests(self):
        self.create_pod_patch = patch(f"{POD_MANAGER_CLASS}.create_pod", autospec=True)
        self.create_mock = self.create_pod_patch.start()
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self._default_client_mock = self._default_client_patch.start()
        self._default_client_mock.return_value = MagicMock(spec=CORE_V1_API_SPEC)
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod_log", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.list_namespaced_pod", autospec=True).start()
        patch("kubernetes.client.CoreV1Api.delete_namespaced_pod", autospec=True).start()

        yield

        patch.stopall()

    def test_warning_message_recommends_durable_directly_on_3_3_plus(self):
        with pytest.warns(
            AirflowProviderDeprecationWarning, match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_3_3_PLUS)}$"
        ):
            KubernetesPodOperator(task_id="task", reattach_on_restart=True)

    def test_durable_fresh_submit_persists_pod_identity(self):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = None
        context["task_state_store"] = task_state_store

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "test-pod"}}
        created_pod = MagicMock(spec=k8s.V1Pod())
        created_pod.metadata.name = "test-pod"
        created_pod.metadata.namespace = "default"
        self.create_mock.return_value = created_pod

        with patch(
            f"{KPO_MODULE}.KubernetesPodOperator.find_pod", return_value=None, autospec=True
        ) as mock_find:
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_called_once()
        self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
        task_state_store.set.assert_called_once_with(
            POD_IDENTIFIER_STATE_KEY,
            {"name": "test-pod", "namespace": "default"},
        )
        assert result == mock_pod_request_obj

    def test_durable_reconnects_directly_via_task_state_store(self):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = {"name": "prior-pod", "namespace": "default"}
        context["task_state_store"] = task_state_store

        running_pod = MagicMock(spec=k8s.V1Pod())
        running_pod.status.phase = "Running"
        running_pod.status.reason = None
        running_pod.metadata.name = "prior-pod"
        running_pod.metadata.labels = {"try_number": "1"}
        k.hook.get_pod = MagicMock(return_value=running_pod, spec=["get_pod"])

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())

        with patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True) as mock_find:
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_not_called()
        k.hook.get_pod.assert_called_once_with("prior-pod", "default")
        self.create_mock.assert_not_called()
        assert result == running_pod

    @pytest.mark.parametrize(
        ("pod_phase", "do_xcom_push"),
        [
            pytest.param(PodPhase.SUCCEEDED, True, id="succeeded-with-xcom"),
            pytest.param(PodPhase.FAILED, False, id="failed"),
        ],
    )
    @patch(f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True)
    def test_durable_reconnect_terminal_state_runs_existing_handling(
        self, mock_process_pod_deletion, pod_phase, do_xcom_push
    ):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            do_xcom_push=do_xcom_push,
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = {"name": "prior-pod", "namespace": "default"}
        context["task_state_store"] = task_state_store

        terminal_pod = MagicMock(spec=k8s.V1Pod())
        terminal_pod.status.phase = pod_phase
        terminal_pod.status.reason = None
        terminal_pod.metadata.name = "prior-pod"
        terminal_pod.metadata.labels = {"try_number": "1"}
        k.hook.get_pod = MagicMock(return_value=terminal_pod, spec=["get_pod"])
        mock_process_pod_deletion.return_value = True

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "new-pod"}}

        with patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True) as mock_find:
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_not_called()
        mock_process_pod_deletion.assert_called_once_with(k, terminal_pod)
        self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
        assert result == mock_pod_request_obj

    @patch(f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True)
    def test_durable_reconnect_reuses_succeeded_pod_without_xcom(self, mock_process_pod_deletion):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = {"name": "prior-pod", "namespace": "default"}
        context["task_state_store"] = task_state_store

        succeeded_pod = MagicMock(spec=k8s.V1Pod())
        succeeded_pod.status.phase = PodPhase.SUCCEEDED
        succeeded_pod.status.reason = None
        succeeded_pod.metadata.name = "prior-pod"
        k.hook.get_pod = MagicMock(return_value=succeeded_pod, spec=["get_pod"])
        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "new-pod"}}

        result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_process_pod_deletion.assert_not_called()
        self.create_mock.assert_not_called()
        assert result == succeeded_pod

    def test_durable_reconnect_skips_already_checked_pod_and_creates_fresh(self):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            on_finish_action="keep_pod",
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = {"name": "prior-pod", "namespace": "default"}
        context["task_state_store"] = task_state_store

        stale_pod = MagicMock(spec=k8s.V1Pod())
        stale_pod.status.phase = PodPhase.FAILED
        stale_pod.status.reason = None
        stale_pod.metadata.name = "prior-pod"
        stale_pod.metadata.labels = {"try_number": "1", "already_checked": "True"}
        k.hook.get_pod = MagicMock(return_value=stale_pod, spec=["get_pod"])

        created_pod = MagicMock(spec=k8s.V1Pod())
        created_pod.metadata.name = "new-pod"
        created_pod.metadata.namespace = "default"
        self.create_mock.return_value = created_pod

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "new-pod"}}

        with (
            patch(
                f"{KPO_MODULE}.KubernetesPodOperator.find_pod", return_value=None, autospec=True
            ) as mock_find,
            patch(
                f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True
            ) as mock_process_pod_deletion,
        ):
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_called_once()
        mock_process_pod_deletion.assert_not_called()
        self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
        task_state_store.set.assert_called_once_with(
            POD_IDENTIFIER_STATE_KEY,
            {"name": "new-pod", "namespace": "default"},
        )
        assert result == mock_pod_request_obj

    @pytest.mark.parametrize(
        (
            "durable",
            "on_kill_action",
            "try_number",
            "has_retry_policy",
            "expect_pod_kept",
            "declined_because",
        ),
        [
            pytest.param(True, "keep_pod", 1, False, True, None, id="durable_keep_pod"),
            pytest.param(
                True, "keep_pod", 2, False, False, "this is the last try", id="durable_keep_pod_last_try"
            ),
            pytest.param(True, "delete_pod", 1, False, False, None, id="durable_default_on_kill"),
            pytest.param(
                False, "keep_pod", 1, False, False, "durable execution is off", id="not_durable_keep_pod"
            ),
            pytest.param(
                True,
                "keep_pod",
                1,
                True,
                False,
                "a retry_policy is set and may not retry",
                id="durable_keep_pod_with_retry_policy",
            ),
        ],
    )
    def test_execution_timeout_keeps_pod_only_when_durable_and_keep_pod(
        self, durable, on_kill_action, try_number, has_retry_policy, expect_pod_kept, declined_because, caplog
    ):
        from unit.cncf.kubernetes.test_callbacks import MockKubernetesPodOperatorCallback, MockWrapper

        MockWrapper.reset()
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            durable=durable,
            on_kill_action=on_kill_action,
            callbacks=MockKubernetesPodOperatorCallback,
        )
        if has_retry_policy:
            # Set directly: the retry_policy argument only exists on Airflow 3.3+.
            k.retry_policy = mock.sentinel.retry_policy
        context = create_context(k)
        context["ti"] = MagicMock(spec=TaskInstance, try_number=try_number, max_tries=1)
        running_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="running-pod", namespace="default"),
            status=k8s.V1PodStatus(phase="Running"),
        )

        with (
            patch.object(
                k, "build_pod_request_obj", return_value=k8s.V1Pod(metadata=k8s.V1ObjectMeta()), autospec=True
            ),
            patch.object(k, "get_or_create_pod", return_value=running_pod, autospec=True),
            patch.object(k, "find_pod", return_value=running_pod, autospec=True),
            patch.object(k, "await_pod_start", autospec=True),
            patch.object(k, "await_init_containers_completion", autospec=True),
            patch.object(
                k, "await_pod_completion", side_effect=AirflowTaskTimeout("timed out"), autospec=True
            ),
            patch.object(k, "patch_already_checked", autospec=True) as mock_patch_already_checked,
            patch.object(k, "process_pod_deletion", autospec=True) as mock_process_pod_deletion,
        ):
            # Without keep, cleanup raises its own failure for the non-succeeded pod, replacing the timeout.
            with pytest.raises(AirflowTaskTimeout if expect_pod_kept else AirflowException):
                k.execute_sync(context)

        if expect_pod_kept:
            mock_patch_already_checked.assert_not_called()
            mock_process_pod_deletion.assert_not_called()
            MockWrapper.mock_callbacks.on_pod_cleanup.assert_not_called()
        else:
            mock_patch_already_checked.assert_called_once()
            mock_process_pod_deletion.assert_called_once()
        if declined_because:
            assert {
                "event": "on_kill_action is keep_pod, but the pod is cleaned up after execution_timeout "
                f"because {declined_because}.",
                "log_level": "info",
            } in caplog
        else:
            assert {"event": re.compile(r"on_kill_action is keep_pod, but .*")} not in caplog

    def test_durable_true_without_state_store_fallsback(self):
        """No task_state_store key in context (e.g. Airflow <3.3): unchanged label-search behavior."""
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
        )
        context = create_context(k)

        found_pod = MagicMock(spec=k8s.V1Pod())
        found_pod.status.phase = "Running"
        found_pod.status.reason = None

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())

        with patch(
            f"{KPO_MODULE}.KubernetesPodOperator.find_pod", return_value=found_pod, autospec=True
        ) as mock_find:
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_called_once()
        assert result == found_pod

    def test_durable_false_never_touches_task_state_store(self):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
            durable=False,
        )
        context = create_context(k)
        task_state_store = MagicMock(spec=["get", "set"])
        task_state_store.get.return_value = {"name": "prior-pod", "namespace": "default"}
        context["task_state_store"] = task_state_store

        mock_pod_request_obj = MagicMock(spec=k8s.V1Pod())
        mock_pod_request_obj.to_dict.return_value = {"metadata": {"name": "test-pod"}}

        with patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", autospec=True) as mock_find:
            result = k.get_or_create_pod(pod_request_obj=mock_pod_request_obj, context=context)

        mock_find.assert_not_called()
        task_state_store.get.assert_not_called()
        task_state_store.set.assert_not_called()
        self.create_mock.assert_called_once_with(k.pod_manager, pod=mock_pod_request_obj)
        assert result == mock_pod_request_obj

    @pytest.mark.parametrize("reattach_value", [True, False])
    def test_reattach_on_restart_deprecation_maps_to_durable(self, reattach_value):
        with pytest.warns(
            AirflowProviderDeprecationWarning, match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_3_3_PLUS)}$"
        ):
            k = KubernetesPodOperator(
                task_id="task",
                reattach_on_restart=reattach_value,
            )
        assert k.durable is reattach_value
        assert k.reattach_on_restart is reattach_value

    def test_durable_wins_over_conflicting_reattach_on_restart(self):
        with pytest.warns(
            AirflowProviderDeprecationWarning, match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_3_3_PLUS)}$"
        ):
            k = KubernetesPodOperator(
                task_id="task",
                durable=False,
                reattach_on_restart=True,
            )
        assert k.durable is False
        assert k.reattach_on_restart is False

    def test_reattach_on_restart_via_default_args_reaches_durable(self, dag_maker):
        with pytest.warns(
            AirflowProviderDeprecationWarning, match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_3_3_PLUS)}$"
        ):
            with dag_maker(dag_id="test_reattach_default_args", default_args={"reattach_on_restart": False}):
                k = KubernetesPodOperator(task_id="task")
        assert k.durable is False
        assert k.reattach_on_restart is False

    def test_supports_durable_execution_marker(self):
        assert KubernetesPodOperator._KubernetesPodOperator__supports_durable_execution is True


class TestKubernetesPodOperatorResumableMetrics:
    PATCH = f"{KPO_MODULE}.Stats.incr"

    @pytest.fixture(autouse=True)
    def setup_tests(self):
        self.create_pod_patch = patch(f"{POD_MANAGER_CLASS}.create_pod", autospec=True)
        self.create_mock = self.create_pod_patch.start()
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self._default_client_patch.start()

        yield

        patch.stopall()

    def make_operator(self):
        k = KubernetesPodOperator(
            image="ubuntu:16.04",
            task_id="task",
            name="hello",
            log_pod_spec_on_failure=False,
        )
        k.reattach_on_restart = True
        return k

    def make_pod(self, phase, reason=None):
        pod = MagicMock(spec=k8s.V1Pod())
        pod.status.phase = phase
        pod.status.reason = reason
        return pod

    def make_pod_request(self):
        request = MagicMock(spec=["to_dict"])
        request.metadata = MagicMock(spec=["namespace"])
        request.metadata.namespace = "default"
        request.to_dict.return_value = {"metadata": {"name": "test-pod"}}
        return request

    @pytest.mark.parametrize(
        ("phase", "reason", "from_store", "expected"),
        [
            pytest.param(None, None, False, ["resumable_job.fresh_submit"], id="fresh_submit"),
            pytest.param(
                PodPhase.RUNNING,
                None,
                True,
                ["resumable_job.reconnect_attempt", "resumable_job.reconnect_success"],
                id="reconnect",
            ),
            pytest.param(
                PodPhase.SUCCEEDED,
                None,
                True,
                ["resumable_job.reconnect_attempt", "resumable_job.already_succeeded"],
                id="already_succeeded",
            ),
            pytest.param(
                PodPhase.FAILED,
                None,
                True,
                ["resumable_job.reconnect_attempt", "resumable_job.terminal_resubmit"],
                id="terminal_resubmit",
            ),
            pytest.param(
                PodPhase.RUNNING,
                "Evicted",
                True,
                ["resumable_job.reconnect_attempt", "resumable_job.terminal_resubmit"],
                id="evicted",
            ),
            pytest.param(
                PodPhase.RUNNING,
                None,
                False,
                ["resumable_job.reconnect_attempt", "resumable_job.reconnect_success"],
                id="found_by_label_search",
            ),
        ],
    )
    def test_counters_per_branch(self, phase, reason, from_store, expected):
        k = self.make_operator()
        context = create_context(k)
        context["task_state_store"] = MagicMock(spec=["get", "set"])
        pod = self.make_pod(phase, reason) if phase is not None else None

        with (
            patch(
                f"{KPO_MODULE}.KubernetesPodOperator._get_pod_from_task_state_store",
                return_value=pod if from_store else None,
                autospec=True,
            ),
            patch(
                f"{KPO_MODULE}.KubernetesPodOperator.find_pod",
                return_value=None if from_store else pod,
                autospec=True,
            ),
            patch(f"{KPO_MODULE}.KubernetesPodOperator.process_pod_deletion", autospec=True),
            patch(self.PATCH, autospec=True) as incr,
        ):
            k.get_or_create_pod(pod_request_obj=self.make_pod_request(), context=context)

        assert [call.args[0] for call in incr.call_args_list] == expected

    def test_counters_carry_task_instance_stats_tags(self):
        k = self.make_operator()
        context = create_context(k)
        context["task_state_store"] = MagicMock(spec=["get", "set"])
        ti = MagicMock(spec=["stats_tags"])
        ti.stats_tags = {"dag_id": "dag", "task_id": "task", "run_type": "manual"}
        context["ti"] = ti

        with (
            patch(
                f"{KPO_MODULE}.KubernetesPodOperator._get_pod_from_task_state_store",
                return_value=None,
                autospec=True,
            ),
            patch(f"{KPO_MODULE}.KubernetesPodOperator.find_pod", return_value=None, autospec=True),
            patch(self.PATCH, autospec=True) as incr,
        ):
            k.get_or_create_pod(pod_request_obj=self.make_pod_request(), context=context)

        incr.assert_called_once_with(
            "resumable_job.fresh_submit",
            tags={
                "dag_id": "dag",
                "task_id": "task",
                "run_type": "manual",
                "operator": "KubernetesPodOperator",
            },
        )

    def test_no_counters_when_not_durable(self):
        k = self.make_operator()
        k.reattach_on_restart = False
        context = create_context(k)

        with patch(self.PATCH, autospec=True) as incr:
            k.get_or_create_pod(pod_request_obj=self.make_pod_request(), context=context)

        incr.assert_not_called()


class TestKubernetesPodOperatorDurableBelow3_3:
    @pytest.mark.parametrize("durable_value", [True, False])
    def test_durable_has_no_effect(self, durable_value):
        with mock.patch("airflow.providers.cncf.kubernetes.operators.pod.AIRFLOW_V_3_3_PLUS", False):
            with pytest.warns(
                UserWarning, match=r"^`durable` has no effect on Airflow versions below 3\.3\.$"
            ):
                k = KubernetesPodOperator(task_id="task", durable=durable_value)
        # old default (reattach_on_restart's default was True), untouched by the ignored durable value.
        assert k.durable is True
        assert k.reattach_on_restart is True

    @pytest.mark.parametrize("reattach_value", [True, False])
    def test_reattach_on_restart_still_works(self, reattach_value):
        with mock.patch("airflow.providers.cncf.kubernetes.operators.pod.AIRFLOW_V_3_3_PLUS", False):
            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_PRE_3_3)}$",
            ):
                k = KubernetesPodOperator(task_id="task", reattach_on_restart=reattach_value)
        assert k.reattach_on_restart is reattach_value

    def test_reattach_on_restart_wins_over_durable(self):
        with mock.patch("airflow.providers.cncf.kubernetes.operators.pod.AIRFLOW_V_3_3_PLUS", False):
            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_PRE_3_3)}$",
            ):
                k = KubernetesPodOperator(task_id="task", durable=False, reattach_on_restart=True)
        assert k.reattach_on_restart is True

    def test_default_rettach_on_restart_is_true(self):
        with mock.patch("airflow.providers.cncf.kubernetes.operators.pod.AIRFLOW_V_3_3_PLUS", False):
            k = KubernetesPodOperator(task_id="task")
        assert k.durable is True
        assert k.reattach_on_restart is True

    def test_warns_on_every_supported_airflow_version(self):
        with mock.patch("airflow.providers.cncf.kubernetes.operators.pod.AIRFLOW_V_3_3_PLUS", False):
            with pytest.warns(
                AirflowProviderDeprecationWarning,
                match=f"^{re.escape(REATTACH_DEPRECATION_MESSAGE_PRE_3_3)}$",
            ):
                KubernetesPodOperator(task_id="task", reattach_on_restart=True)


class TestSuppress:
    def test__suppress(self, caplog):
        with _optionally_suppress(ValueError):
            raise ValueError("failure")
        assert "ValueError: failure" in caplog.text

    def test__suppress_no_args(self, caplog):
        """By default, suppresses Exception, so should suppress and log RuntimeError"""
        with _optionally_suppress():
            raise RuntimeError("failure")
        assert "RuntimeError: failure" in caplog.text

    def test__suppress_no_args_reraise(self, caplog):
        """
        By default, suppresses Exception, but with reraise=True,
        should raise RuntimeError and not log.
        """
        with pytest.raises(RuntimeError):
            with _optionally_suppress(reraise=True):
                raise RuntimeError("failure")
        assert caplog.text == ""

    def test__suppress_wrong_error(self, caplog):
        """
        Here, we specify only catch ValueError. But we raise RuntimeError.
        So it should raise and not log.
        """
        with pytest.raises(RuntimeError):
            with _optionally_suppress(ValueError):
                raise RuntimeError("failure")
        assert caplog.text == ""

    def test__suppress_wrong_error_multiple(self, caplog):
        """
        Here, we specify only catch RuntimeError/IndexError.
        But we raise RuntimeError. So it should raise and not log.
        """
        with pytest.raises(RuntimeError):
            with _optionally_suppress(ValueError, IndexError):
                raise RuntimeError("failure")
        assert caplog.text == ""

    def test__suppress_right_error_multiple(self, caplog):
        """
        Here, we specify catch RuntimeError/IndexError.
        And we raise RuntimeError. So it should suppress and log.
        """
        with _optionally_suppress(ValueError, IndexError):
            raise IndexError("failure")
        assert "IndexError: failure" in caplog.text

    def test__suppress_no_error(self, caplog):
        """When no error in context, should do nothing."""
        with _optionally_suppress():
            print("hi")
        assert caplog.text == ""


@pytest.mark.execution_timeout(300)
class TestKubernetesPodOperatorAsync:
    @pytest.fixture(autouse=True)
    def setup(self, dag_maker):
        self.create_pod_patch = patch(f"{POD_MANAGER_CLASS}.create_pod", autospec=True)
        self.await_pod_patch = patch(f"{POD_MANAGER_CLASS}.await_pod_start", autospec=True)
        self.await_pod_completion_patch = patch(f"{POD_MANAGER_CLASS}.await_pod_completion", autospec=True)
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self.await_pod_get_patch = patch(f"{HOOK_CLASS}.get_pod", autospec=True)
        self.create_mock = self.create_pod_patch.start()
        self.await_start_mock = self.await_pod_patch.start()
        self.await_pod_mock = self.await_pod_completion_patch.start()
        self._default_client_mock = self._default_client_patch.start()
        self._default_client_mock.return_value = MagicMock(
            spec=[
                "delete_namespaced_pod",
                "list_namespaced_pod",
                "read_namespaced_pod",
                "read_namespaced_pod_log",
            ]
        )
        self._default_client_mock.return_value = MagicMock(spec=CORE_V1_API_SPEC)
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()
        self.await_pod_get = self.await_pod_get_patch.start()
        self.dag_maker = dag_maker

        yield

        patch.stopall()

    def run_pod_async(self, operator: KubernetesPodOperator, map_index: int = -1):
        with self.dag_maker(dag_id="dag") as dag:
            operator.dag = dag

        dr = self.dag_maker.create_dagrun(run_id="test")
        (ti,) = dr.task_instances
        ti.map_index = map_index
        self.dag_run = dr
        context = get_template_context(ti, operator, session=self.dag_maker.session)
        self.dag_maker.session.commit()  # So 'execute' can read dr and ti.

        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        remote_pod_mock.metadata.name = TEST_NAME
        remote_pod_mock.metadata.namespace = TEST_NAMESPACE
        self.await_pod_mock.return_value = remote_pod_mock

        operator.trigger_reentry(
            context=context,
            event={
                "status": "success",
                "message": TEST_SUCCESS_MESSAGE,
                "name": TEST_NAME,
                "namespace": TEST_NAMESPACE,
            },
        )
        return remote_pod_mock

    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(KUB_OP_PATH.format("find_pod"), autospec=True)
    @patch(KUB_OP_PATH.format("build_pod_request_obj"), autospec=True)
    @patch(KUB_OP_PATH.format("get_or_create_pod"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    @patch(f"{TRIGGER_CLASS}.define_pod_container_state", autospec=True)
    def test_async_create_pod_should_execute_successfully(
        self,
        mocked_pod_container_state,
        mocked_get_connection,
        mocked_pod,
        mocked_pod_obj,
        mocked_found_pod,
        mocked_client,
        do_xcom_push,
        mocker,
    ):
        """
        Asserts that a task is deferred and the KubernetesCreatePodTrigger will be fired
        when the KubernetesPodOperator is executed in deferrable mode when deferrable=True.

        pod name and namespace are *always* pushed; do_xcom_push only controls xcom sidecar
        """

        mocked_get_connection.return_value.extra_dejson = {"foo": "bar"}

        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            cmds=TEST_CMDS,
            arguments=TEST_ARGS,
            labels=TEST_LABELS,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            get_logs=True,
            deferrable=True,
            do_xcom_push=do_xcom_push,
        )

        mock_file = mock_open(read_data='{"a": "b"}')
        mocker.patch("builtins.open", mock_file)

        mocked_pod.return_value.metadata.name = TEST_NAME
        mocked_pod.return_value.metadata.namespace = TEST_NAMESPACE

        context = create_context(k)
        ti_mock = MagicMock(**{"map_index": -1}, spec=["map_index", "xcom_push"])
        context["ti"] = ti_mock

        with pytest.raises(TaskDeferred) as exc:
            k.execute(context)

        assert ti_mock.xcom_push.call_count == 2
        ti_mock.xcom_push.assert_any_call(key="pod_name", value=TEST_NAME)
        ti_mock.xcom_push.assert_any_call(key="pod_namespace", value=TEST_NAMESPACE)
        assert isinstance(exc.value.trigger, KubernetesPodTrigger)
        assert exc.value.trigger.connection_extras == {"foo": "bar"}
        mocked_get_connection.assert_called_once_with(k.kubernetes_conn_id)

    @pytest.mark.parametrize("status", ["error", "failed", "timeout"])
    @patch(KUB_OP_PATH.format("log"), autospec=True)
    @patch(KUB_OP_PATH.format("cleanup"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_async_create_pod_should_throw_exception(self, mocked_hook, mocked_cleanup, mocked_log, status):
        """Tests that an AirflowException is raised in case of error event and event is logged"""

        mocked_hook.return_value.get_pod.return_value = MagicMock(spec=k8s.V1Pod())
        mocked_hook.return_value.core_v1_client = MagicMock(
            spec=["read_namespaced_pod_log", "read_namespaced_pod"]
        )
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            cmds=TEST_CMDS,
            arguments=TEST_ARGS,
            labels=TEST_LABELS,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            get_logs=True,
            deferrable=True,
        )

        message = "Some message"
        with pytest.raises(AirflowException):
            k.trigger_reentry(
                context=None,
                event={
                    "status": status,
                    "message": message,
                    "name": TEST_NAME,
                    "namespace": TEST_NAMESPACE,
                },
            )

        log_message = "Trigger emitted an %s event, failing the task: %s"
        mocked_log.error.assert_called_once_with(log_message, status, message)

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    def test_invoke_defer_method_passes_execution_deadline_when_execution_timeout_set(
        self, mocked_get_connection, mocked_convert_config
    ):
        """
        ``execution_timeout`` is converted into an absolute ``_execution_deadline``
        anchored on ``ti.start_date`` and propagated to the trigger via
        ``trigger_kwargs``. ``defer.timeout`` covers the remaining budget plus
        a poll-interval buffer so the framework backstop doesn't race the
        trigger.
        """
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")

        execution_timeout = datetime.timedelta(seconds=300)
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            deferrable=True,
            execution_timeout=execution_timeout,
        )
        # Skip the pod-creation path and pretend it's already running.
        k.pod = MagicMock(spec=k8s.V1Pod())
        k.pod.metadata.name = TEST_NAME
        k.pod.metadata.namespace = TEST_NAMESPACE

        ti_mock = MagicMock(spec=["start_date"])
        ti_start = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
        ti_mock.start_date = ti_start
        context = {"ti": ti_mock}

        # Freeze at ``ti_start + 30s`` → remaining=270s. ``defer.timeout`` =
        # remaining + max(60, poll_interval * 2) = 270 + 60 = 330s for default
        # poll_interval=2.
        elapsed = datetime.timedelta(seconds=30)
        with (
            time_machine.travel(ti_start + elapsed, tick=False),
            patch(
                f"{TRIGGER_CLASS}.define_pod_container_state",
                return_value=ContainerState.RUNNING,
                autospec=True,
            ),
            pytest.raises(TaskDeferred) as exc,
        ):
            k.invoke_defer_method(context=context)

        trigger = exc.value.trigger
        assert isinstance(trigger, KubernetesPodTrigger)
        expected_deadline = int((ti_start + execution_timeout).timestamp())
        assert trigger.trigger_kwargs["_execution_deadline"] == expected_deadline
        assert exc.value.timeout == datetime.timedelta(seconds=270 + 60)

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    def test_invoke_defer_method_pads_defer_timeout_for_slow_poll_interval(
        self, mocked_get_connection, mocked_convert_config
    ):
        """
        With a slow ``poll_interval`` (e.g. 60s), ``defer.timeout`` is padded
        by ``poll_interval * 2`` so the framework backstop doesn't preempt the
        trigger before it can emit its own ``status="timeout"`` event from the
        next poll cycle.
        """
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")

        execution_timeout = datetime.timedelta(seconds=30)
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            deferrable=True,
            execution_timeout=execution_timeout,
            poll_interval=60,
        )
        k.pod = MagicMock(spec=k8s.V1Pod())
        k.pod.metadata.name = TEST_NAME
        k.pod.metadata.namespace = TEST_NAMESPACE

        ti_mock = MagicMock(spec=["start_date"])
        ti_start = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
        ti_mock.start_date = ti_start
        context = {"ti": ti_mock}

        # Freeze at ``ti_start`` → remaining=30s. ``defer.timeout`` =
        # remaining + max(60, poll_interval * 2) = 30 + 120 = 150s.
        with (
            time_machine.travel(ti_start, tick=False),
            patch(
                f"{TRIGGER_CLASS}.define_pod_container_state",
                return_value=ContainerState.RUNNING,
                autospec=True,
            ),
            pytest.raises(TaskDeferred) as exc,
        ):
            k.invoke_defer_method(context=context)

        assert exc.value.timeout == datetime.timedelta(seconds=30 + 120)

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    def test_invoke_defer_method_floors_defer_timeout_when_deadline_already_past(
        self, mocked_get_connection, mocked_convert_config
    ):
        """
        When the deadline is already past (re-defer after deadline elapsed),
        the negative remaining is floored to zero and ``defer.timeout`` falls
        back to the pure poll-interval buffer.
        """
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")

        execution_timeout = datetime.timedelta(seconds=300)
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            deferrable=True,
            execution_timeout=execution_timeout,
        )
        k.pod = MagicMock(spec=k8s.V1Pod())
        k.pod.metadata.name = TEST_NAME
        k.pod.metadata.namespace = TEST_NAMESPACE

        ti_mock = MagicMock(spec=["start_date"])
        ti_start = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
        ti_mock.start_date = ti_start
        context = {"ti": ti_mock}

        # Freeze well past the deadline (ti_start + 600s, deadline at +300s)
        # so remaining is negative; floor + 60s default buffer = 60s.
        with (
            time_machine.travel(ti_start + datetime.timedelta(seconds=600), tick=False),
            patch(
                f"{TRIGGER_CLASS}.define_pod_container_state",
                return_value=ContainerState.RUNNING,
                autospec=True,
            ),
            pytest.raises(TaskDeferred) as exc,
        ):
            k.invoke_defer_method(context=context)

        assert exc.value.timeout == datetime.timedelta(seconds=60)

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.BaseHook.get_connection", autospec=True)
    def test_invoke_defer_method_passes_no_deadline_when_execution_timeout_not_set(
        self, mocked_get_connection, mocked_convert_config
    ):
        """
        Without ``execution_timeout``, ``_execution_deadline`` is absent from
        ``trigger_kwargs`` and ``defer.timeout`` is ``None`` — preserving
        pre-fix behaviour for tasks that don't opt in.
        """
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")

        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            deferrable=True,
        )
        k.pod = MagicMock(spec=k8s.V1Pod())
        k.pod.metadata.name = TEST_NAME
        k.pod.metadata.namespace = TEST_NAMESPACE

        ti_mock = MagicMock(spec=["start_date"])
        ti_mock.start_date = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
        context = {"ti": ti_mock}

        with (
            patch(
                f"{TRIGGER_CLASS}.define_pod_container_state",
                return_value=ContainerState.RUNNING,
                autospec=True,
            ),
            pytest.raises(TaskDeferred) as exc,
        ):
            k.invoke_defer_method(context=context)

        trigger = exc.value.trigger
        assert "_execution_deadline" not in trigger.trigger_kwargs
        assert exc.value.timeout is None

    @pytest.mark.parametrize(
        ("kwargs", "actual_exit_code", "expected_exc", "pod_status", "event_status"),
        [
            ({}, 0, None, "Succeeded", "success"),
            ({}, 100, AirflowException, "Failed", "error"),
            ({}, 101, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": None}, 0, None, "Succeeded", "success"),
            ({"skip_on_exit_code": None}, 100, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": None}, 101, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": 100}, 100, AirflowSkipException, "Failed", "error"),
            ({"skip_on_exit_code": 100}, 101, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": 0}, 0, AirflowSkipException, "Failed", "error"),
            ({"skip_on_exit_code": [100]}, 100, AirflowSkipException, "Failed", "error"),
            ({"skip_on_exit_code": [100]}, 101, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": [100, 102]}, 101, AirflowException, "Failed", "error"),
            ({"skip_on_exit_code": (100,)}, 100, AirflowSkipException, "Failed", "error"),
            ({"skip_on_exit_code": (100,)}, 101, AirflowException, "Failed", "error"),
        ],
    )
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_create_pod_with_skip_on_exit_code_should_skip(
        self,
        mocked_hook,
        mocked_client,
        mock_manager,
        kwargs,
        actual_exit_code,
        expected_exc,
        pod_status,
        event_status,
    ):
        """Tests that an AirflowSkipException is raised when the container exits with the skip_on_exit_code"""

        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            cmds=TEST_CMDS,
            arguments=TEST_ARGS,
            labels=TEST_LABELS,
            name=TEST_NAME,
            on_finish_action="keep_pod",
            in_cluster=True,
            get_logs=True,
            deferrable=True,
            **kwargs,
        )

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = k.base_container_name
        base_container.state.terminated.exit_code = actual_exit_code
        sidecar_container = MagicMock(spec=["name", "state"])
        sidecar_container.name = "airflow-xcom-sidecar"
        sidecar_container.state.terminated.exit_code = 0
        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = pod_status
        remote_pod.status.container_statuses = [base_container, sidecar_container]
        mocked_hook.return_value.get_pod.return_value = remote_pod
        mock_manager.await_pod_completion.return_value = remote_pod

        context = {
            "ti": MagicMock(spec=["xcom_push"]),
        }
        event = {
            "status": event_status,
            "message": "Some msg",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        if expected_exc:
            with pytest.raises(expected_exc):
                k.trigger_reentry(context=context, event=event)
        else:
            k.trigger_reentry(context=context, event=event)

    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_create_pod_xcom_push_should_execute_successfully(
        self, mocked_hook, mock_manager, mocked_extract, post_complete_action, do_xcom_push
    ):
        mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
        mocked_hook.return_value.get_pod.return_value = MagicMock(spec=k8s.V1Pod())
        mock_manager.return_value.await_pod_completion.return_value = MagicMock(spec=k8s.V1Pod())
        k = KubernetesPodOperator(
            task_id="task",
            do_xcom_push=do_xcom_push,
            get_logs=False,
            deferrable=True,
        )

        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])
        k.trigger_reentry(
            context=context,
            event={
                "status": "success",
                "message": TEST_SUCCESS_MESSAGE,
                "name": TEST_NAME,
                "namespace": TEST_NAMESPACE,
            },
        )

        if do_xcom_push:
            mocked_extract.assert_called_once()
            post_complete_action.assert_called_once()
        else:
            mocked_extract.assert_not_called()

    def test_async_xcom_sidecar_container_image_default_should_execute_successfully(self):
        k = KubernetesPodOperator(
            name=TEST_NAME,
            task_id="task",
            do_xcom_push=True,
            deferrable=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].image == "alpine:3.25.1"

    def test_async_xcom_sidecar_container_resources_default_should_execute_successfully(self):
        k = KubernetesPodOperator(
            name=TEST_NAME,
            task_id="task",
            do_xcom_push=True,
            deferrable=True,
        )
        pod = k.build_pod_request_obj(create_context(k))
        assert pod.spec.containers[1].resources == k8s.V1ResourceRequirements(
            requests={
                "cpu": "1m",
                "memory": "10Mi",
            },
        )

    @pytest.mark.parametrize("get_logs", [True, False])
    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(KUB_OP_PATH.format("_write_logs"), autospec=True)
    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_get_logs_should_execute_successfully(
        self, mocked_hook, mock_manager, mocked_write_logs, post_complete_action, get_logs
    ):
        mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
        mocked_hook.return_value.get_pod.return_value = MagicMock(spec=k8s.V1Pod())
        mock_manager.return_value.await_pod_completion.return_value = MagicMock(spec=k8s.V1Pod())
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=get_logs,
            deferrable=True,
        )

        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])
        k.trigger_reentry(
            context=context,
            event={
                "status": "success",
                "message": TEST_SUCCESS_MESSAGE,
                "name": TEST_NAME,
                "namespace": TEST_NAMESPACE,
            },
        )

        if get_logs:
            mocked_write_logs.assert_called_once()
            post_complete_action.assert_called_once()
        else:
            mocked_write_logs.assert_not_called()

    @pytest.mark.parametrize("get_logs", [True, False])
    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    def test_async_write_logs_should_execute_successfully(
        self,
        mock_manager,
        mocked_hook,
        mock_extract_xcom,
        mocked_client,
        post_complete_action,
        get_logs,
        caplog,
    ):
        test_logs = "ok"
        # Mock client.read_namespaced_pod_log to return an iterable of bytes
        mocked_client.read_namespaced_pod_log.return_value = [test_logs.encode("utf-8")]
        mock_manager.await_pod_completion.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        mocked_hook.return_value.get_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        mock_extract_xcom.return_value = "{}"
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=get_logs,
            deferrable=True,
        )
        self.run_pod_async(k)

        if get_logs:
            # Verify that client.read_namespaced_pod_log was called
            mocked_client.read_namespaced_pod_log.assert_called_once()
            # Verify the log output using caplog
            assert f"[base] logs: {test_logs}" in caplog.text
            post_complete_action.assert_called_once()
        else:
            # When get_logs=False, _write_logs should not be called, so client.read_namespaced_pod_log should not be called
            mocked_client.read_namespaced_pod_log.assert_not_called()

    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    def test_async_write_logs_handler_api_exception(
        self, mock_manager, mocked_hook, mock_extract_xcom, mocked_client, post_complete_action
    ):
        mocked_client.read_namespaced_pod_log.side_effect = ApiException(status=404)
        mock_manager.await_pod_completion.side_effect = ApiException(status=404)
        mocked_hook.return_value.get_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        mock_extract_xcom.return_value = "{}"
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=True,
            deferrable=True,
        )
        # Patch tenacity wait to avoid real delays from _write_logs retries
        k._write_logs.retry.wait = tenacity.wait_none()
        self.run_pod_async(k)
        post_complete_action.assert_not_called()

    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(HOOK_CLASS, autospec=True)
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    def test_write_logs_retries_on_api_exception(
        self, mock_manager, mocked_hook, mocked_client, post_complete_action
    ):
        """Test that _write_logs retries on ApiException and succeeds on subsequent attempt."""
        test_logs = b"log line\n"
        mocked_client.read_namespaced_pod_log.side_effect = [
            ApiException(status=500),
            [test_logs],
        ]
        mock_manager.await_pod_completion.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        mocked_hook.return_value.get_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=True,
            deferrable=True,
        )
        # Patch tenacity wait to avoid real delays in tests
        k._write_logs.retry.wait = tenacity.wait_none()
        self.run_pod_async(k)
        assert mocked_client.read_namespaced_pod_log.call_count == 2
        post_complete_action.assert_called_once()

    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(HOOK_CLASS, autospec=True)
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    def test_write_logs_gives_up_after_max_retries(
        self, mock_manager, mocked_hook, mocked_client, post_complete_action, caplog
    ):
        """Test that _write_logs gives up after 3 failed attempts and trigger_reentry catches the error."""
        mocked_client.read_namespaced_pod_log.side_effect = ApiException(status=500)
        mock_manager.await_pod_completion.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        mocked_hook.return_value.get_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE)
        )
        k = KubernetesPodOperator(
            task_id="task",
            get_logs=True,
            deferrable=True,
        )
        # Patch tenacity wait to avoid real delays in tests
        k._write_logs.retry.wait = tenacity.wait_none()
        self.run_pod_async(k)
        # 3 attempts (stop_after_attempt(3))
        assert mocked_client.read_namespaced_pod_log.call_count > 1
        # trigger_reentry catches the error and continues; post_complete_action still called via _clean
        post_complete_action.assert_called_once()
        assert "Reading of logs interrupted with error" in caplog.text

    @time_machine.travel("2026-01-01T00:00:00+00:00", tick=False)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    def test_write_logs_with_valid_since_time(self, mocked_client):
        """Test that since_seconds is calculated correctly when since_time is a valid datetime."""
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE))
        since_time = datetime.datetime(2026, 1, 1, 0, 0, 0, tzinfo=datetime.UTC) - datetime.timedelta(
            seconds=30
        )
        k = KubernetesPodOperator(task_id="task", get_logs=True)
        k._write_logs(pod, since_time=since_time)
        _, call_kwargs = mocked_client.read_namespaced_pod_log.call_args
        assert call_kwargs["since_seconds"] == 30

    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    def test_write_logs_with_invalid_since_time_falls_back_to_none(self, mocked_client):
        """Test that an invalid since_time is caught, warns, and since_seconds is passed as None."""
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE))
        k = KubernetesPodOperator(task_id="task", get_logs=True)

        with patch.object(k.log, "warning", autospec=True) as mock_warning:
            k._write_logs(pod, since_time="not-a-datetime")

        _, call_kwargs = mocked_client.read_namespaced_pod_log.call_args
        assert call_kwargs["since_seconds"] is None
        mock_warning.assert_called_once_with(
            "Error calculating since_seconds with since_time %s. Using None instead.",
            "not-a-datetime",
        )

    @time_machine.travel("2026-01-01T00:00:00+00:00", tick=False)
    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    def test_write_logs_with_string_since_time_converts_to_datetime(self, mocked_client):
        """Test that a valid ISO string since_time is converted to datetime and since_seconds is calculated."""
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE))
        since_time = "2025-12-31T23:59:30Z"
        k = KubernetesPodOperator(task_id="task", get_logs=True)
        with patch.object(k.log, "warning", autospec=True) as mock_warning:
            k._write_logs(pod, since_time=since_time)
        _, call_kwargs = mocked_client.read_namespaced_pod_log.call_args
        assert call_kwargs["since_seconds"] == 30
        mock_warning.assert_not_called()

    @pytest.mark.parametrize(
        ("log_pod_spec_on_failure", "expect_match"),
        [
            (True, r"Pod task-.* returned a failure.\nremote_pod:.*"),
            (False, r"Pod task-.* returned a failure.(?!\nremote_pod:)"),
        ],
    )
    def test_cleanup_log_pod_spec_on_failure(self, log_pod_spec_on_failure, expect_match):
        k = KubernetesPodOperator(task_id="task", log_pod_spec_on_failure=log_pod_spec_on_failure)
        pod = k.build_pod_request_obj(create_context(k))
        pod.status = V1PodStatus(phase=PodPhase.FAILED)
        with pytest.raises(AirflowException, match=expect_match):
            k.cleanup(pod, pod)

    @patch(KUB_OP_PATH.format("_write_logs"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.cleanup", autospec=True)
    @patch(
        "airflow.providers.cncf.kubernetes.utils.pod_manager.PodManager.fetch_container_logs", autospec=True
    )
    def test_get_logs_not_running(self, fetch_container_logs, cleanup, mock_write_log):
        pod = MagicMock(spec=k8s.V1Pod())
        self.await_pod_get.return_value = pod
        op = KubernetesPodOperator(task_id="test_task", name="test-pod", get_logs=True)
        fetch_container_logs.return_value = PodLoggingStatus(False, None)
        op.trigger_reentry(
            create_context(op), event={"name": TEST_NAME, "namespace": TEST_NAMESPACE, "status": "success"}
        )
        mock_write_log.assert_called_once_with(op, pod, follow=True, since_time=None)

    @patch(KUB_OP_PATH.format("_write_logs"), autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.cleanup", autospec=True)
    @patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.find_pod", autospec=True)
    def test_trigger_error(self, find_pod, cleanup, mock_write_log):
        """Assert that trigger_reentry raise exception in case of error"""
        find_pod.return_value = MagicMock(spec=k8s.V1Pod())
        op = KubernetesPodOperator(task_id="test_task", name="test-pod", get_logs=True)
        context = create_context(op)
        with pytest.raises(AirflowException):
            op.trigger_reentry(
                context,
                {
                    "status": "timeout",
                    "message": "any message",
                    "name": TEST_NAME,
                    "namespace": TEST_NAMESPACE,
                },
            )

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_redefer_when_pod_still_running(self, mocked_hook, mock_invoke_defer):
        """When trigger returns error but pod container is still running, re-defer the task."""
        mock_invoke_defer.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = MagicMock(spec=[])
        base_container.state.terminated = None
        base_container.state.waiting = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_container]
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        with pytest.raises(TaskDeferred):
            op.trigger_reentry(context, event)

        mock_invoke_defer.assert_called_once()
        assert op.trigger_kwargs["_redefer_count"] == 1

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_on_operator_resuming_fires_before_redefer(self, mocked_hook, mock_invoke_defer):
        """The resuming callback fires on re-entries that defer again, not only terminal ones."""
        from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode

        from unit.cncf.kubernetes.test_callbacks import (
            MockKubernetesPodOperatorCallback,
            MockWrapper,
        )

        MockWrapper.reset()
        mock_callbacks = MockWrapper.mock_callbacks
        mock_invoke_defer.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = MagicMock(spec=[])
        base_container.state.terminated = None
        base_container.state.waiting = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_container]
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(
            task_id="test_task",
            name="test-pod",
            deferrable=True,
            callbacks=MockKubernetesPodOperatorCallback,
        )
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        with pytest.raises(TaskDeferred):
            op.trigger_reentry(context, event)

        mock_callbacks.on_operator_resuming.assert_called_once()
        assert mock_callbacks.on_operator_resuming.call_args.kwargs == {
            "client": op.client,
            "mode": ExecutionMode.SYNC,
            "pod": remote_pod,
            "operator": op,
            "context": context,
            "event": event,
        }
        # The task has not finished yet, so the terminal callbacks must stay untouched.
        mock_callbacks.on_pod_completion.assert_not_called()
        mock_callbacks.on_pod_cleanup.assert_not_called()

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_redefer_when_pod_pending(self, mocked_hook, mock_invoke_defer):
        """When trigger returns error but pod is still Pending (no container status yet), re-defer."""
        mock_invoke_defer.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Pending"
        remote_pod.status.container_statuses = None
        remote_pod.status.init_container_statuses = None
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        with pytest.raises(TaskDeferred):
            op.trigger_reentry(context, event)

        mock_invoke_defer.assert_called_once()

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_redefer_when_pod_waiting(self, mocked_hook, mock_invoke_defer):
        """When trigger returns error but container is in waiting state, re-defer."""
        mock_invoke_defer.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = None
        base_container.state.terminated = None
        base_container.state.waiting = MagicMock(spec=["reason", "message"])
        base_container.state.waiting.reason = "ContainerCreating"
        base_container.state.waiting.message = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Pending"
        remote_pod.status.container_statuses = [base_container]
        remote_pod.status.init_container_statuses = None
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        with pytest.raises(TaskDeferred):
            op.trigger_reentry(context, event)

        mock_invoke_defer.assert_called_once()

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_no_redefer_when_detect_pod_terminate_early_issues(self, mocked_hook, mock_invoke_defer):
        """When pod has fatal image pull error, do not re-defer even if container is waiting."""
        mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = None
        base_container.state.terminated = None
        base_container.state.waiting = MagicMock(spec=["reason", "message"])
        base_container.state.waiting.reason = "InvalidImageName"
        base_container.state.waiting.message = "invalid image"

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Pending"
        remote_pod.status.container_statuses = [base_container]
        remote_pod.status.init_container_statuses = None
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        with pytest.raises(AirflowException):
            op.trigger_reentry(context, event)

        mock_invoke_defer.assert_not_called()

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_no_redefer_when_max_attempts_exceeded(self, mocked_hook, mock_invoke_defer):
        """When re-defer attempts are exhausted, fail the task instead of re-deferring."""
        mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = MagicMock(spec=[])
        base_container.state.terminated = None
        base_container.state.waiting = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_container]
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
            "_redefer_count": op.MAX_REDEFER_ATTEMPTS,
        }

        with pytest.raises(AirflowException):
            op.trigger_reentry(context, event)

        mock_invoke_defer.assert_not_called()

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_redefer_increments_count(self, mocked_hook, mock_invoke_defer):
        """Re-defer count is incremented in trigger_kwargs for each re-defer."""
        mock_invoke_defer.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )

        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.running = MagicMock(spec=[])
        base_container.state.terminated = None
        base_container.state.waiting = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_container]
        mocked_hook.return_value.get_pod.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        context = create_context(op)
        event = {
            "status": "error",
            "message": "transient error",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
            "_redefer_count": 2,
        }

        with pytest.raises(TaskDeferred):
            op.trigger_reentry(context, event)

        assert op.trigger_kwargs["_redefer_count"] == 3
        mock_invoke_defer.assert_called_once()

    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    @patch(
        KUB_OP_PATH.format("pod_manager"),
        new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_error_event_treated_as_success_when_container_succeeded(
        self, mocked_hook, mock_manager, mock_post_complete
    ):
        """When trigger emits error but container actually exited 0, treat as success."""
        base_container = MagicMock(spec=["name", "state"])
        base_container.name = "base"
        base_container.state.terminated = MagicMock(spec=["exit_code"])
        base_container.state.terminated.exit_code = 0
        base_container.state.running = None
        base_container.state.waiting = None

        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Succeeded"
        remote_pod.status.container_statuses = [base_container]
        remote_pod.status.init_container_statuses = None
        mocked_hook.return_value.get_pod.return_value = remote_pod
        mock_manager.await_pod_completion.return_value = remote_pod

        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True, get_logs=False)
        context = create_context(op)
        context["ti"] = MagicMock(spec=["xcom_push"])
        event = {
            "status": "error",
            "message": "API timeout",
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }

        # Should NOT raise — treated as success
        op.trigger_reentry(context, event)

        mock_post_complete.assert_called_once()

    @patch(HOOK_CLASS, autospec=True)
    def test_execute_async_callbacks(self, mocked_hook):
        from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode

        from unit.cncf.kubernetes.test_callbacks import (
            MockKubernetesPodOperatorCallback,
            MockWrapper,
        )

        MockWrapper.reset()
        mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
        mock_callbacks = MockWrapper.mock_callbacks
        remote_pod_mock = MagicMock(spec=k8s.V1Pod())
        remote_pod_mock.status.phase = "Succeeded"
        self.await_pod_mock.return_value = remote_pod_mock
        mocked_hook.return_value.get_pod.return_value = remote_pod_mock

        k = KubernetesPodOperator(
            namespace="default",
            image="ubuntu:16.04",
            cmds=["bash", "-cx"],
            arguments=["echo 10"],
            labels={"foo": "bar"},
            name="test",
            task_id="task",
            do_xcom_push=False,
            callbacks=MockKubernetesPodOperatorCallback,
        )
        context = create_context(k)

        callback_event = {
            "status": "success",
            "message": TEST_SUCCESS_MESSAGE,
            "name": TEST_NAME,
            "namespace": TEST_NAMESPACE,
        }
        k.trigger_reentry(context=context, event=callback_event)

        # check on_pod_cleanup callback
        mock_callbacks.on_pod_cleanup.assert_called_once()
        assert mock_callbacks.on_pod_cleanup.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": remote_pod_mock,
            "operator": k,
            "context": context,
        }

        # check on_pod_completion callback
        mock_callbacks.on_pod_completion.assert_called_once()
        assert mock_callbacks.on_pod_completion.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": remote_pod_mock,
            "operator": k,
            "context": context,
        }

        # check on_pod_teardown callback
        mock_callbacks.on_pod_teardown.assert_called_once()
        assert mock_callbacks.on_pod_teardown.call_args.kwargs == {
            "client": k.client,
            "mode": ExecutionMode.SYNC,
            "pod": remote_pod_mock,
            "operator": k,
            "context": context,
        }

    @patch(
        KUB_OP_PATH.format("client"),
        new_callable=lambda: MagicMock(
            spec=["delete_namespaced_pod", "read_namespaced_pod", "read_namespaced_pod_log"]
        ),
    )
    @patch(KUB_OP_PATH.format("find_pod"), autospec=True)
    @patch(KUB_OP_PATH.format("build_pod_request_obj"), autospec=True)
    @patch(KUB_OP_PATH.format("get_or_create_pod"), autospec=True)
    @patch(KUB_OP_PATH.format("trigger_reentry"), autospec=True)
    def test_skip_deferral_on_terminated_pod(
        self,
        mocked_trigger_reentry,
        mocked_get_or_create_pod,
        mocked_build_pod_request_obj,
        mocked_find_pod,
        mocked_client,
        mocker,
    ):
        k = KubernetesPodOperator(
            task_id=TEST_TASK_ID,
            namespace=TEST_NAMESPACE,
            image=TEST_IMAGE,
            cmds=TEST_CMDS,
            arguments=TEST_ARGS,
            labels=TEST_LABELS,
            name=TEST_NAME,
            in_cluster=True,
            get_logs=True,
            deferrable=True,
        )
        mock_file = mock_open(read_data='{"a": "b"}')
        mocker.patch("builtins.open", mock_file)

        mocked_find_pod.return_value.metadata.name = TEST_NAME
        mocked_find_pod.return_value.metadata.namespace = TEST_NAMESPACE
        mocked_get_or_create_pod.return_value.status.container_statuses = [
            k8s.V1ContainerStatus(
                name=k.base_container_name,
                state=k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0)),
                image="alpine",
                image_id="",
                ready=False,
                restart_count=0,
            )
        ]

        context = create_context(k)
        ti_mock = MagicMock(**{"map_index": -1}, spec=["map_index", "xcom_push"])
        context["ti"] = ti_mock

        k.execute(context)
        mocked_trigger_reentry.assert_called_once()

    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_trigger_reentry_returns_when_pod_gcd_on_success(self, mocked_hook, mock_manager):
        """Pod GC'd between trigger firing and reentry should not fail a successful task (no XCom)."""
        mocked_hook.return_value.get_pod.side_effect = ApiException(status=404, reason="Not Found")
        k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=False)
        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])

        # Should return cleanly without raising
        result = k.trigger_reentry(
            context=context,
            event={
                "status": "success",
                "message": TEST_SUCCESS_MESSAGE,
                "name": TEST_NAME,
                "namespace": TEST_NAMESPACE,
            },
        )

        assert result is None
        # await_pod_completion in _clean must not be called with self.pod=None
        mock_manager.return_value.await_pod_completion.assert_not_called()

    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_trigger_reentry_raises_pod_not_found_on_success_when_xcom_push(
        self, mocked_hook, mock_manager
    ):
        """Pod GC'd before reentry with do_xcom_push=True must not silently succeed (issue #73117).

        The XCom sidecar died with the pod, so returning success would leave the task
        SUCCESS with no return_value XCom, unrecoverably breaking downstream tasks.
        Raising lets the task fail/retry so a fresh pod reproduces the result.
        """
        mocked_hook.return_value.get_pod.side_effect = ApiException(status=404, reason="Not Found")
        k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=True)
        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])

        with pytest.raises(PodNotFoundException, match="not found after resuming from deferral"):
            k.trigger_reentry(
                context=context,
                event={
                    "status": "success",
                    "message": TEST_SUCCESS_MESSAGE,
                    "name": TEST_NAME,
                    "namespace": TEST_NAMESPACE,
                },
            )

    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_trigger_reentry_raises_pod_not_found_on_failure(self, mocked_hook, mock_manager):
        """Pod GC'd before reentry on a failed event surfaces as PodNotFoundException."""
        mocked_hook.return_value.get_pod.side_effect = ApiException(status=404, reason="Not Found")
        k = KubernetesPodOperator(task_id="task", deferrable=True)
        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])

        with pytest.raises(PodNotFoundException):
            k.trigger_reentry(
                context=context,
                event={
                    "status": "failed",
                    "message": "Some failure",
                    "name": TEST_NAME,
                    "namespace": TEST_NAMESPACE,
                },
            )

    @patch(
        POD_MANAGER_CLASS,
        new_callable=pod_manager_mock_factory,
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_async_trigger_reentry_propagates_non_404_api_exception(self, mocked_hook, mock_manager):
        """Non-404 ApiException from get_pod should propagate unchanged."""
        mocked_hook.return_value.get_pod.side_effect = ApiException(status=500, reason="Server Error")
        k = KubernetesPodOperator(task_id="task", deferrable=True)
        context = create_context(k)
        context["ti"] = MagicMock(spec=["xcom_push"])

        with pytest.raises(ApiException) as exc_info:
            k.trigger_reentry(
                context=context,
                event={
                    "status": "success",
                    "message": TEST_SUCCESS_MESSAGE,
                    "name": TEST_NAME,
                    "namespace": TEST_NAMESPACE,
                },
            )
        assert exc_info.value.status == 500


@pytest.mark.parametrize("do_xcom_push", [True, False])
@patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
@patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
@patch(HOOK_CLASS, autospec=True)
def test_async_kpo_wait_termination_before_cleanup_on_success(
    mocked_hook, post_complete_action, mock_extract_xcom, do_xcom_push
):
    running_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(phase="Running"),
        spec=k8s.V1PodSpec(containers=[]),
    )
    succeeded_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(phase="Succeeded"),
        spec=k8s.V1PodSpec(containers=[]),
    )
    mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
    mocked_hook.return_value.get_pod.return_value = running_state
    read_pod_mock = mocked_hook.return_value.core_v1_client.read_namespaced_pod
    read_pod_mock.side_effect = [
        running_state,
        running_state,
        succeeded_state,
    ]

    success_event = {
        "status": "success",
        "message": TEST_SUCCESS_MESSAGE,
        "name": TEST_NAME,
        "namespace": TEST_NAMESPACE,
    }

    k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=do_xcom_push)
    context = create_context(k)
    context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

    result = k.trigger_reentry(context, success_event)

    # check if it gets the pod
    mocked_hook.return_value.get_pod.assert_called_once_with(TEST_NAME, TEST_NAMESPACE)

    if do_xcom_push:
        mock_extract_xcom.assert_called_once()
        assert result == mock_extract_xcom.return_value
        context["ti"].xcom_push.assert_not_called()
    else:
        mock_extract_xcom.assert_not_called()
        assert result is None
        context["ti"].xcom_push.assert_not_called()

    # check if it waits for the pod to complete
    assert read_pod_mock.call_count == 3

    # assert that the cleanup is called
    post_complete_action.assert_called_once()


@pytest.mark.parametrize("do_xcom_push", [True, False])
@patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
@patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
@patch(HOOK_CLASS, autospec=True)
def test_async_kpo_wait_termination_before_cleanup_on_failure(
    mocked_hook, post_complete_action, mock_extract_xcom, do_xcom_push
):
    running_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(phase="Running"),
        spec=k8s.V1PodSpec(containers=[]),
    )
    failed_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(phase="Failed"),
        spec=k8s.V1PodSpec(containers=[]),
    )
    mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
    mocked_hook.return_value.get_pod.return_value = running_state
    read_pod_mock = mocked_hook.return_value.core_v1_client.read_namespaced_pod
    read_pod_mock.side_effect = [
        running_state,
        running_state,
        failed_state,
    ]

    ti_mock = MagicMock(spec=["xcom_push"])

    success_event = {"status": "failed", "message": "error", "name": TEST_NAME, "namespace": TEST_NAMESPACE}

    post_complete_action.side_effect = AirflowException()

    k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=do_xcom_push)

    with pytest.raises(AirflowException):
        k.trigger_reentry({"ti": ti_mock}, success_event)

    # check if it gets the pod
    mocked_hook.return_value.get_pod.assert_called_once_with(TEST_NAME, TEST_NAMESPACE)

    # The failure-path push happens before the ``finally``-block ``_clean`` runs,
    # so even a failing cleanup (simulated here via side_effect) doesn't suppress it.
    if do_xcom_push:
        mock_extract_xcom.assert_called_once()
        ti_mock.xcom_push.assert_called_once_with(XCOM_RETURN_KEY, mock_extract_xcom.return_value)
    else:
        mock_extract_xcom.assert_not_called()
        ti_mock.xcom_push.assert_not_called()

    # check if it waits for the pod to complete
    assert read_pod_mock.call_count == 3

    # assert that the cleanup is called
    post_complete_action.assert_called_once()


@patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
@patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
@patch(HOOK_CLASS, autospec=True)
def test_async_trigger_reentry_returns_sidecar_output_for_multiple_outputs(
    mocked_hook, post_complete_action, mock_extract_xcom
):
    """On the success path with ``multiple_outputs=True``, ``trigger_reentry`` returns the
    sidecar dict and does not push ``return_value`` itself — the task runner's
    ``_push_xcom_if_needed`` handles both the ``return_value`` push and the per-key fan-out.
    """
    succeeded_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(phase="Succeeded"),
        spec=k8s.V1PodSpec(containers=[]),
    )
    mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
    mocked_hook.return_value.get_pod.return_value = succeeded_state
    mocked_hook.return_value.core_v1_client.read_namespaced_pod.return_value = succeeded_state

    sidecar_output = {"export_arn": "arn:aws:dynamodb:::export/x", "s3_uri": "s3://b/p"}
    mock_extract_xcom.return_value = sidecar_output

    k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=True, multiple_outputs=True)
    context = create_context(k)
    context["ti"].xcom_push = mock.create_autospec(context["ti"].xcom_push)

    success_event = {
        "status": "success",
        "message": TEST_SUCCESS_MESSAGE,
        "name": TEST_NAME,
        "namespace": TEST_NAMESPACE,
    }

    result = k.trigger_reentry(context, success_event)

    assert result == sidecar_output
    context["ti"].xcom_push.assert_not_called()


@patch(KUB_OP_PATH.format("extract_xcom"), autospec=True)
@patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
@patch(HOOK_CLASS, autospec=True)
def test_async_trigger_reentry_failure_fans_out_for_multiple_outputs(
    mocked_hook, post_complete_action, mock_extract_xcom
):
    """On the async failure path with ``multiple_outputs=True``, ``trigger_reentry`` must fan
    the partial sidecar dict out into per-key XComs before raising — matching the sync failure
    path so behaviour is consistent regardless of execution mode.
    """
    failed_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(
            phase="Failed",
            container_statuses=[],
            init_container_statuses=[],
        ),
        spec=k8s.V1PodSpec(containers=[]),
    )
    mocked_hook.return_value.get_pod.return_value = failed_state
    mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
    mocked_hook.return_value.core_v1_client.read_namespaced_pod.return_value = failed_state

    sidecar_output = {"export_arn": "arn:aws:dynamodb:::export/x", "s3_uri": "s3://b/p"}
    mock_extract_xcom.return_value = sidecar_output

    k = KubernetesPodOperator(task_id="task", deferrable=True, do_xcom_push=True, multiple_outputs=True)
    ti_mock = MagicMock(spec=["xcom_push"])
    failure_event = {"status": "failed", "message": "error", "name": TEST_NAME, "namespace": TEST_NAMESPACE}

    with pytest.raises(AirflowException):
        k.trigger_reentry({"ti": ti_mock}, failure_event)

    ti_mock.xcom_push.assert_any_call("export_arn", "arn:aws:dynamodb:::export/x")
    ti_mock.xcom_push.assert_any_call("s3_uri", "s3://b/p")
    ti_mock.xcom_push.assert_any_call(XCOM_RETURN_KEY, sidecar_output)


def test_default_container_logs():
    class TestSubclassKPO(KubernetesPodOperator):
        BASE_CONTAINER_NAME = "test-base-container"

    k = TestSubclassKPO(task_id="task")
    assert k.container_logs == "test-base-container"


@patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
@patch(HOOK_CLASS, autospec=True)
@patch(
    KUB_OP_PATH.format("pod_manager"),
    new_callable=lambda: MagicMock(spec=["await_pod_completion", "read_pod"]),
)
def test_async_skip_kpo_wait_termination_with_timeout_event(mock_manager, mocked_hook, post_complete_action):
    pending_state = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=TEST_NAME, namespace=TEST_NAMESPACE),
        status=k8s.V1PodStatus(
            phase="Pending",
            container_statuses=[],
            init_container_statuses=[],
        ),
        spec=k8s.V1PodSpec(containers=[]),
    )
    mocked_hook.return_value.core_v1_client = MagicMock(spec=CORE_V1_API_SPEC)
    mocked_hook.return_value.get_pod.return_value = pending_state
    ti_mock = MagicMock(spec=["xcom_push"])

    event = {"status": "timeout", "message": "timeout", "name": TEST_NAME, "namespace": TEST_NAMESPACE}

    k = KubernetesPodOperator(task_id="task", deferrable=True)

    # assert that the AirflowException is raised when the timeout event is present
    with pytest.raises(AirflowException):
        k.trigger_reentry({"ti": ti_mock}, event)

    # assert that the await_pod_completion is not called
    mock_manager.await_pod_completion.assert_not_called()

    # assert that the cleanup is called
    post_complete_action.assert_called_once()


@patch(
    "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.pod_manager",
    new_callable=lambda: MagicMock(spec=["read_pod_events"]),
)
@patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.log", autospec=True)
def test_read_pod_events(mock_log, mock_pod_manager):
    # Create a mock pod
    pod = V1Pod()

    # Create mock events
    mock_event_normal = MagicMock(spec=["type", "reason", "message"])
    mock_event_normal.type = PodEventType.NORMAL.value
    mock_event_normal.reason = "test-reason-normal"
    mock_event_normal.message = "test-message-normal"

    mock_event_error = MagicMock(spec=["type", "reason", "message"])
    mock_event_error.type = PodEventType.WARNING.value
    mock_event_error.reason = "test-reason-error"
    mock_event_error.message = "test-message-error"

    mock_pod_manager.read_pod_events.return_value.items = [mock_event_normal, mock_event_error]

    operator = KubernetesPodOperator(task_id="test-task")
    operator._read_pod_events(pod)

    # Assert that event with type `Normal` is logged as info.
    mock_log.info.assert_called_once_with(
        "Pod Event: %s - %s",
        mock_event_normal.reason,
        mock_event_normal.message,
    )
    # Assert that event with type `Warning` is logged as warning.
    mock_log.warning.assert_called_once_with(
        "Pod Event: %s - %s",
        mock_event_error.reason,
        mock_event_error.message,
    )


def _build_waiting_container_status(name: str, reason: str, message: str = "") -> k8s.V1ContainerStatus:
    return k8s.V1ContainerStatus(
        name=name,
        image="alpine",
        image_id="1",
        ready=False,
        restart_count=0,
        state=k8s.V1ContainerState(waiting=k8s.V1ContainerStateWaiting(reason=reason, message=message)),
    )


@patch(
    "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.pod_manager",
    spec=PodManager,
)
@patch(
    "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.log",
    spec=logging.Logger,
)
def test_read_pod_container_states_names_the_stuck_init_container(mock_log, mock_pod_manager):
    mock_pod_manager.read_pod.return_value = k8s.V1Pod(
        status=k8s.V1PodStatus(
            phase=PodPhase.PENDING,
            init_container_statuses=[
                _build_waiting_container_status("init", "ImagePullBackOff", "Back-off pulling image")
            ],
            container_statuses=[_build_waiting_container_status("base", "PodInitializing")],
        )
    )

    operator = KubernetesPodOperator(task_id="test-task")
    operator._read_pod_container_states(k8s.V1Pod())

    mock_log.warning.assert_any_call(
        "Container '%s': state='WAITING', reason='%s', message='%s'",
        "init",
        "ImagePullBackOff",
        "Back-off pulling image",
    )


class TestKubernetesPodOperatorConnectionSecrets:
    @pytest.fixture(autouse=True)
    def patch_hook(self):
        with patch(HOOK_CLASS, autospec=True) as mocked_hook:
            yield mocked_hook

    @patch(f"{KPO_MODULE}.BaseHook.get_connection", autospec=True)
    @patch(f"{KPO_MODULE}.create_unique_id", autospec=True)
    def test_build_pod_request_obj_creates_and_attaches_connection_secret(
        self, mocked_create_unique_id, mocked_get_connection
    ):
        mocked_create_unique_id.side_effect = ["pod-name-123", "secret-name-abc"]
        mocked_get_connection.return_value.get_uri.return_value = "postgresql://user:pass@host/db"
        connection_secret = KubernetesConnectionSecret(
            deploy_type="env", deploy_target="MY_CONN", conn_id="my_conn"
        )
        client = MagicMock(spec=["create_namespaced_secret", "delete_namespaced_secret"])
        k = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            connection_secrets=[connection_secret],
        )
        k.client = client

        pod = k.build_pod_request_obj()

        mocked_get_connection.assert_called_once_with("my_conn")
        assert mocked_create_unique_id.call_args.kwargs["max_length"] == 253
        client.create_namespaced_secret.assert_called_once()
        _, kwargs = client.create_namespaced_secret.call_args
        assert kwargs["namespace"] == "default"
        created_secret = kwargs["body"]
        assert created_secret.metadata.name == "secret-name-abc"
        assert created_secret.metadata.namespace == "default"
        assert created_secret.string_data == {"conn_uri": "postgresql://user:pass@host/db"}
        assert connection_secret.secret == "secret-name-abc"
        assert k._created_connection_secrets == [("default", "secret-name-abc")]
        assert pod.spec.containers[0].env == [
            k8s.V1EnvVar(
                name="MY_CONN",
                value_from=k8s.V1EnvVarSource(
                    secret_key_ref=k8s.V1SecretKeySelector(name="secret-name-abc", key="conn_uri")
                ),
            )
        ]

    @patch(f"{KPO_MODULE}.BaseHook.get_connection", autospec=True)
    @patch(f"{KPO_MODULE}.create_unique_id", autospec=True)
    def test_build_pod_request_obj_creates_one_secret_per_connection_secret(
        self, mocked_create_unique_id, mocked_get_connection
    ):
        mocked_create_unique_id.side_effect = ["secret-a", "secret-b"]
        mocked_get_connection.return_value.get_uri.return_value = "postgresql://user:pass@host/db"
        connection_secrets = [
            KubernetesConnectionSecret(deploy_type="env", deploy_target="CONN_A", conn_id="conn_a"),
            KubernetesConnectionSecret(deploy_type="env", deploy_target="CONN_B", conn_id="conn_b"),
        ]
        client = MagicMock(spec=["create_namespaced_secret", "delete_namespaced_secret"])
        k = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            name="pod",
            random_name_suffix=False,
            connection_secrets=connection_secrets,
        )
        k.client = client

        k.build_pod_request_obj()

        assert mocked_get_connection.call_args_list == [mock.call("conn_a"), mock.call("conn_b")]
        assert client.create_namespaced_secret.call_count == 2
        created_names = {connection_secret.secret for connection_secret in connection_secrets}
        assert created_names == {"secret-a", "secret-b"}
        assert {name for _, name in k._created_connection_secrets} == created_names

    @patch(f"{KPO_MODULE}.BaseHook.get_connection", autospec=True)
    @patch(f"{KPO_MODULE}.create_unique_id", autospec=True)
    def test_build_pod_request_obj_dry_run_skips_secret_creation(
        self, mocked_create_unique_id, mocked_get_connection
    ):
        mocked_create_unique_id.return_value = "secret-name-abc"
        connection_secret = KubernetesConnectionSecret(
            deploy_type="env", deploy_target="MY_CONN", conn_id="my_conn"
        )
        client = MagicMock(spec=["create_namespaced_secret", "delete_namespaced_secret"])
        k = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            name="pod",
            random_name_suffix=False,
            connection_secrets=[connection_secret],
        )
        k.client = client

        pod = k.build_pod_request_obj(dry_run=True)

        mocked_get_connection.assert_not_called()
        client.create_namespaced_secret.assert_not_called()
        assert k._created_connection_secrets == []
        assert connection_secret.secret == "secret-name-abc"
        assert pod.spec.containers[0].env[0].value_from.secret_key_ref.name == "secret-name-abc"

    def test_delete_connection_secrets_removes_all_created_secrets(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k._created_connection_secrets = [("ns-a", "secret-a"), ("ns-b", "secret-b")]

        k._delete_connection_secrets()

        assert client.delete_namespaced_secret.call_args_list == [
            mock.call(name="secret-a", namespace="ns-a"),
            mock.call(name="secret-b", namespace="ns-b"),
        ]
        assert k._created_connection_secrets == []

    def test_delete_connection_secrets_logs_and_clears_on_api_exception(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        client.delete_namespaced_secret.side_effect = ApiException(status=404)
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k._created_connection_secrets = [("ns", "secret-a")]

        k._delete_connection_secrets()

        assert k._created_connection_secrets == []

    def test_delete_connection_secrets_is_noop_without_created_secrets(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task")
        k.client = client

        k._delete_connection_secrets()

        client.delete_namespaced_secret.assert_not_called()

    def test_cleanup_deletes_connection_secrets_even_when_pod_never_ran(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k._created_connection_secrets = [("default", "secret-a")]

        k.cleanup(pod=None, remote_pod=None)

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    @pytest.mark.parametrize("on_kill_action", ["delete_pod", "keep_pod"])
    def test_on_kill_deletes_connection_secrets_regardless_of_on_kill_action(self, on_kill_action):
        client = MagicMock(spec=["delete_namespaced_pod", "delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task", on_kill_action=on_kill_action)
        k.client = client
        k.pod = None
        k._created_connection_secrets = [("default", "secret-a")]

        k.on_kill()

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    @patch(KUB_OP_PATH.format("get_or_create_pod"), autospec=True)
    @patch(f"{KPO_MODULE}.create_unique_id", autospec=True)
    @patch(f"{KPO_MODULE}.BaseHook.get_connection", autospec=True)
    def test_execute_async_failure_deletes_connection_secrets(
        self, mocked_get_connection, mocked_create_unique_id, mocked_get_or_create_pod
    ):
        mocked_create_unique_id.side_effect = ["pod-name-123", "secret-name-abc"]
        mocked_get_connection.return_value.get_uri.return_value = "postgresql://user:pass@host/db"
        mocked_get_or_create_pod.side_effect = RuntimeError("pod creation failed")
        connection_secret = KubernetesConnectionSecret(
            deploy_type="env", deploy_target="MY_CONN", conn_id="my_conn"
        )
        client = MagicMock(spec=["create_namespaced_secret", "delete_namespaced_secret"])
        k = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            connection_secrets=[connection_secret],
        )
        k.client = client

        with pytest.raises(RuntimeError, match="pod creation failed"):
            k.execute_async(create_context(k))

        client.create_namespaced_secret.assert_called_once()
        client.delete_namespaced_secret.assert_called_once_with(name="secret-name-abc", namespace="default")
        assert k._created_connection_secrets == []

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    @patch(KUB_OP_PATH.format("get_or_create_pod"), autospec=True)
    @patch(KUB_OP_PATH.format("build_pod_request_obj"), autospec=True)
    def test_execute_async_defer_keeps_connection_secrets(
        self, mocked_build_pod_request_obj, mocked_get_or_create_pod, mocked_invoke_defer_method
    ):
        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default"))
        mocked_build_pod_request_obj.return_value = pod
        mocked_get_or_create_pod.return_value = pod
        mocked_invoke_defer_method.side_effect = TaskDeferred(
            trigger=MagicMock(spec=KubernetesPodTrigger), method_name="trigger_reentry"
        )
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task", namespace="default")
        k.client = client
        k._created_connection_secrets = [("default", "secret-a")]

        with pytest.raises(TaskDeferred):
            k.execute_async({"ti": MagicMock(spec=TaskInstance)})

        client.delete_namespaced_secret.assert_not_called()
        assert k._created_connection_secrets == [("default", "secret-a")]

    @patch(KUB_OP_PATH.format("convert_config_file_to_dict"), autospec=True)
    @patch(f"{KPO_MODULE}.BaseHook.get_connection", autospec=True)
    @patch(f"{TRIGGER_CLASS}.define_pod_container_state", autospec=True, return_value=ContainerState.RUNNING)
    def test_invoke_defer_method_carries_connection_secrets(
        self, mocked_container_state, mocked_get_connection, mocked_convert_config
    ):
        mocked_get_connection.side_effect = AirflowNotFoundException("connection not found")
        k = KubernetesPodOperator(
            task_id="task",
            namespace="default",
            image="alpine",
            name="pod",
            in_cluster=True,
            deferrable=True,
        )
        k.pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default"))
        k._created_connection_secrets = [("default", "secret-a"), ("other", "secret-b")]

        with pytest.raises(TaskDeferred) as exc:
            k.invoke_defer_method()

        trigger_kwargs = exc.value.trigger.serialize()[1]["trigger_kwargs"]
        assert trigger_kwargs["_connection_secrets"] == [
            {"namespace": "default", "name": "secret-a"},
            {"namespace": "other", "name": "secret-b"},
        ]

    def test_trigger_reentry_restores_and_deletes_connection_secrets_when_pod_is_gone(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        hook = MagicMock(spec=["get_pod"])
        hook.get_pod.side_effect = ApiException(status=404)
        k = KubernetesPodOperator(task_id="task", namespace="default", do_xcom_push=False)
        k.client = client
        k.hook = hook

        k.trigger_reentry(
            create_context(k),
            {
                "name": "pod",
                "namespace": "default",
                "status": "success",
                "message": "pod completed",
                "_connection_secrets": [{"namespace": "default", "name": "secret-a"}],
            },
        )

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    def test_trigger_reentry_deletes_connection_secrets_when_get_pod_fails(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        hook = MagicMock(spec=["get_pod"])
        hook.get_pod.side_effect = ApiException(status=500)
        k = KubernetesPodOperator(task_id="task", namespace="default")
        k.client = client
        k.hook = hook

        with pytest.raises(ApiException):
            k.trigger_reentry(
                create_context(k),
                {
                    "name": "pod",
                    "namespace": "default",
                    "status": "success",
                    "message": "pod completed",
                    "_connection_secrets": [{"namespace": "default", "name": "secret-a"}],
                },
            )

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    def test_trigger_reentry_deletes_connection_secrets_when_hook_returns_no_pod(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        hook = MagicMock(spec=["get_pod"])
        hook.get_pod.return_value = None
        k = KubernetesPodOperator(task_id="task", namespace="default")
        k.client = client
        k.hook = hook

        with pytest.raises(PodNotFoundException):
            k.trigger_reentry(
                create_context(k),
                {
                    "name": "pod",
                    "namespace": "default",
                    "status": "success",
                    "message": "pod completed",
                    "_connection_secrets": [{"namespace": "default", "name": "secret-a"}],
                },
            )

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    @patch(KUB_OP_PATH.format("invoke_defer_method"), autospec=True)
    def test_trigger_reentry_redefer_failure_deletes_connection_secrets(self, mock_invoke_defer, patch_hook):
        mock_invoke_defer.side_effect = RuntimeError("defer failed")
        base_container = MagicMock(spec=["name", "state", "waiting"])
        base_container.name = "base"
        base_container.state.running = MagicMock(spec=[])
        base_container.state.terminated = None
        base_container.state.waiting = None
        remote_pod = MagicMock(spec=k8s.V1Pod())
        remote_pod.status.phase = "Running"
        remote_pod.status.container_statuses = [base_container]
        patch_hook.return_value.get_pod.return_value = remote_pod
        client = MagicMock(spec=["delete_namespaced_secret"])
        op = KubernetesPodOperator(task_id="test_task", name="test-pod", deferrable=True)
        op.client = client
        context = create_context(op)
        event = {
            "status": "error",
            "message": "some transient error",
            "name": "test-pod",
            "namespace": "default",
            "_connection_secrets": [{"namespace": "default", "name": "secret-a"}],
        }

        with pytest.raises(RuntimeError, match="defer failed"):
            op.trigger_reentry(context, event)

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert op._created_connection_secrets == []

    def test_clean_deletes_connection_secrets_when_pod_is_missing(self):
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k._created_connection_secrets = [("default", "secret-a")]

        k._clean(event={"status": "success"}, result=None, context={})

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    @patch(KUB_OP_PATH.format("is_istio_enabled"), autospec=True, return_value=False)
    def test_clean_deletes_connection_secrets_when_pod_await_returns_404(self, mocked_is_istio_enabled):
        client = MagicMock(spec=["delete_namespaced_secret"])
        pod_manager = MagicMock(spec=["await_pod_completion"])
        pod_manager.await_pod_completion.side_effect = ApiException(status=404)
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k.pod = k8s.V1Pod()
        k.pod_manager = pod_manager
        k._created_connection_secrets = [("default", "secret-a")]

        k._clean(event={"status": "success"}, result=None, context={})

        client.delete_namespaced_secret.assert_called_once_with(name="secret-a", namespace="default")
        assert k._created_connection_secrets == []

    @patch(KUB_OP_PATH.format("is_istio_enabled"), autospec=True, return_value=False)
    @patch(KUB_OP_PATH.format("post_complete_action"), autospec=True)
    def test_clean_leaves_connection_secret_deletion_to_post_complete_action(
        self, mocked_post_complete_action, mocked_is_istio_enabled
    ):
        client = MagicMock(spec=["delete_namespaced_secret"])
        k = KubernetesPodOperator(task_id="task")
        k.client = client
        k.pod = k8s.V1Pod()
        k._created_connection_secrets = [("default", "secret-a")]

        k._clean(event={"status": "timeout"}, result=None, context={})

        mocked_post_complete_action.assert_called_once_with(
            k, pod=k.pod, remote_pod=k.pod, context={}, result=None
        )
        client.delete_namespaced_secret.assert_not_called()
