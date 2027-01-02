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

import pickle
import random
import re
import string
from unittest import mock
from unittest.mock import patch

import pendulum
import pytest
import tenacity
from kubernetes.client import ApiClient, BatchV1Api, Configuration, models as k8s
from kubernetes.client.rest import ApiException

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import DAG, DagModel, DagRun, TaskInstance
from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.operators.job import (
    KubernetesDeleteJobOperator,
    KubernetesJobOperator,
    KubernetesPatchJobOperator,
)
from airflow.providers.cncf.kubernetes.triggers.job import KubernetesJobTrigger
from airflow.providers.cncf.kubernetes.utils.pod_manager import PodCommandException, PodManager
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred, timezone
from airflow.utils.session import create_session
from airflow.utils.types import DagRunType

from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.taskinstance import create_task_instance
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

DEFAULT_DATE = timezone.datetime(2016, 1, 1, 1, 0, 0)
JOB_OPERATORS_PATH = "airflow.providers.cncf.kubernetes.operators.job.{}"
HOOK_CLASS = JOB_OPERATORS_PATH.format("KubernetesHook")
POLL_INTERVAL = 100
JOB_NAME = "test-job"
JOB_NAMESPACE = "test-namespace"
JOB_POLL_INTERVAL = 20.0
KUBERNETES_CONN_ID = "test-conn_id"
POD_NAME = "test-pod"
POD_NAMESPACE = "test-namespace"
TEST_XCOM_RESULT = '{"result": "test-xcom-result"}'
POD_MANAGER_CLASS = "airflow.providers.cncf.kubernetes.utils.pod_manager.PodManager"
ON_KILL_PROPAGATION_POLICY = "Foreground"


def create_context(task, persist_to_db=False, map_index=None):
    if task.has_dag():
        dag = task.dag
    else:
        dag = DAG(dag_id="dag", schedule=None, start_date=pendulum.now())
        dag.add_task(task)
    if AIRFLOW_V_3_0_PLUS:
        sync_dag_to_db(dag)
        dag_run = DagRun(
            run_id=DagRun.generate_run_id(
                run_type=DagRunType.MANUAL, logical_date=DEFAULT_DATE, run_after=DEFAULT_DATE
            ),
            run_type=DagRunType.MANUAL,
            dag_id=dag.dag_id,
        )
    else:
        dag_run = DagRun(
            run_id=DagRun.generate_run_id(DagRunType.MANUAL, DEFAULT_DATE),
            run_type=DagRunType.MANUAL,
            dag_id=dag.dag_id,
        )
    if AIRFLOW_V_3_0_PLUS:
        from airflow.models.dag_version import DagVersion

        dag_version = DagVersion.get_latest_version(dag.dag_id)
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


def _recording_pod_manager():
    """A ``pod_manager`` mock that records ``delete_pod`` invocations by pod name.

    Tests should assert against ``pm.deleted`` to observe which monitoring pods
    were actually deleted — the only thing that matters to the cluster.
    """
    pm = mock.create_autospec(PodManager, instance=True)
    pm.deleted = []
    pm.delete_pod.side_effect = lambda pod: pm.deleted.append(pod.metadata.name)
    return pm


def _pod(name, phase="Succeeded", namespace=POD_NAMESPACE):
    """Build a real ``V1Pod`` with the minimum fields ``cleanup`` needs."""
    pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name=name, namespace=namespace))
    pod.status = k8s.V1PodStatus(phase=phase, container_statuses=[])
    return pod


@pytest.mark.db_test
@pytest.mark.execution_timeout(300)
class TestKubernetesJobOperator:
    @pytest.fixture(autouse=True)
    def setup_tests(self):
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self._default_client_mock = self._default_client_patch.start()
        read_pod_mock = patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()
        read_pod_mock.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="pod", namespace="default"),
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="base", image="busybox")]),
            status=k8s.V1PodStatus(phase="Succeeded", container_statuses=[]),
        )

        yield

        patch.stopall()

    def test_templates(self, create_task_instance_of_operator, session):
        dag_id = "TestKubernetesJobOperator"
        ti = create_task_instance_of_operator(
            KubernetesJobOperator,
            dag_id=dag_id,
            task_id="task-id",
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
            job_template_file="{{ dag.dag_id }}",
            config_file="{{ dag.dag_id }}",
            labels="{{ dag.dag_id }}",
            env_vars=["{{ dag.dag_id }}"],
            arguments="{{ dag.dag_id }}",
            cmds="{{ dag.dag_id }}",
            image="{{ dag.dag_id }}",
            annotations={"dag-id": "{{ dag.dag_id }}"},
            session=session,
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
        assert dag_id == rendered.namespace
        assert dag_id == rendered.config_file
        assert dag_id == rendered.labels
        assert dag_id == rendered.job_template_file
        assert dag_id == rendered.arguments
        assert dag_id == rendered.env_vars[0]
        assert dag_id == rendered.annotations["dag-id"]

    def sanitize_for_serialization(self, obj):
        return ApiClient().sanitize_for_serialization(obj)

    def test_backoff_limit_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            backoff_limit=6,
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.backoff_limit == 6

    def test_deserialize_job_template_file_is_picklable_in_cluster(self, tmp_path, monkeypatch):
        """A job deserialized from a template file must not capture the in-cluster Configuration.

        In-cluster, the kubernetes client installs a process-global default ``Configuration`` whose
        ``refresh_api_key_hook`` is an unpicklable local closure. ``deserialize_job_template_file`` must
        deserialize through a fresh ``Configuration`` so the job (and every nested model) stays picklable.
        """

        def _refresh_api_key(config):
            return None

        dirty = Configuration()
        dirty.refresh_api_key_hook = _refresh_api_key
        monkeypatch.setattr(Configuration, "_default", dirty, raising=False)

        template = tmp_path / "job.yaml"
        template.write_text(
            "apiVersion: batch/v1\n"
            "kind: Job\n"
            "metadata:\n"
            "  name: test-job\n"
            "spec:\n"
            "  template:\n"
            "    spec:\n"
            "      containers:\n"
            "        - name: base\n"
            "          image: airflow:3\n"
        )

        job = KubernetesJobOperator.deserialize_job_template_file(template.as_posix())

        assert isinstance(job, k8s.V1Job)
        restored = pickle.loads(pickle.dumps(job))
        assert restored.metadata.name == "test-job"
        assert restored.spec.template.spec.containers[0].image == "airflow:3"

    @pytest.mark.parametrize("template_contents", [None, ""], ids=["missing", "empty"])
    def test_build_job_with_missing_or_empty_template(self, tmp_path, template_contents):
        template = tmp_path / "job.yaml"
        if template_contents is not None:
            template.write_text(template_contents)
        operator = KubernetesJobOperator(
            task_id="task",
            name="test-job",
            namespace="default",
            image="busybox",
            random_name_suffix=False,
            job_template_file=str(template),
        )

        job = operator.build_job_request_obj(dry_run=True)

        assert job.metadata.name == "job-test-job"
        assert job.spec.template.spec.containers[0].image == "busybox"

    def test_completion_mode_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            completion_mode="NonIndexed",
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.completion_mode == "NonIndexed"

    def test_completions_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            completions=1,
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.completions == 1

    def test_manual_selector_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            manual_selector=False,
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.manual_selector is False

    def test_parallelism_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            parallelism=2,
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.parallelism == 2

    def test_selector(self, clean_dags_dagruns_and_dagbundles):
        selector = k8s.V1LabelSelector(
            match_expressions=[],
            match_labels={"foo": "bar", "hello": "airflow"},
        )

        k = KubernetesJobOperator(
            task_id="task",
            selector=selector,
        )

        job = k.build_job_request_obj(create_context(k))
        assert isinstance(job.spec.selector, k8s.V1LabelSelector)
        assert job.spec.selector == selector

    def test_suspend_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            suspend=True,
        )
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.suspend is True

    def test_ttl_seconds_after_finished_correctly_set(self, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(task_id="task", ttl_seconds_after_finished=5)
        job = k.build_job_request_obj(create_context(k))
        assert job.spec.ttl_seconds_after_finished == 5

    @pytest.mark.parametrize("randomize", [True, False])
    def test_provided_job_name(self, randomize, clean_dags_dagruns_and_dagbundles):
        name_base = "test"
        k = KubernetesJobOperator(
            name=name_base,
            random_name_suffix=randomize,
            task_id="task",
        )
        context = create_context(k)
        job = k.build_job_request_obj(context)

        if randomize:
            assert job.metadata.name.startswith(f"job-{name_base}")
            assert job.metadata.name != f"job-{name_base}"
        else:
            assert job.metadata.name == f"job-{name_base}"

    @pytest.fixture
    def job_spec(self):
        return k8s.V1Job(
            metadata=k8s.V1ObjectMeta(name="hello", labels={"foo": "bar"}, namespace="jobspecnamespace"),
            spec=k8s.V1JobSpec(
                template=k8s.V1PodTemplateSpec(
                    metadata=k8s.V1ObjectMeta(
                        name="world", labels={"foo": "bar"}, namespace="podspecnamespace"
                    ),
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
            ),
        )

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_full_job_spec(self, randomize_name, job_spec, clean_dags_dagruns_and_dagbundles):
        job_spec_name_base = job_spec.metadata.name

        k = KubernetesJobOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            full_job_spec=job_spec,
        )
        context = create_context(k)
        job = k.build_job_request_obj(context)

        if randomize_name:
            assert job.metadata.name.startswith(f"job-{job_spec_name_base}")
            assert job.metadata.name != f"job-{job_spec_name_base}"
        else:
            assert job.metadata.name == f"job-{job_spec_name_base}"
        assert job.metadata.namespace == job_spec.metadata.namespace
        assert job.spec.template.spec.containers[0].image == job_spec.spec.template.spec.containers[0].image
        assert (
            job.spec.template.spec.containers[0].command == job_spec.spec.template.spec.containers[0].command
        )
        assert job.metadata.labels == {"foo": "bar"}

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_full_job_spec_kwargs(self, randomize_name, job_spec, clean_dags_dagruns_and_dagbundles):
        # kwargs take precedence, however
        image = "some.custom.image:andtag"
        name_base = "world"
        k = KubernetesJobOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            full_job_spec=job_spec,
            name=name_base,
            image=image,
            labels={"hello": "world"},
        )
        job = k.build_job_request_obj(create_context(k))

        # make sure the kwargs takes precedence (and that name is randomized when expected)
        if randomize_name:
            assert job.metadata.name.startswith(f"job-{name_base}")
            assert job.metadata.name != f"job-{name_base}"
        else:
            assert job.metadata.name == f"job-{name_base}"
        assert job.spec.template.spec.containers[0].image == image
        assert job.metadata.labels == {
            "foo": "bar",
            "hello": "world",
        }

    @pytest.fixture
    def job_template_file(self, tmp_path):
        job_template_yaml = """
            apiVersion: batch/v1
            kind: Job
            metadata:
              name: hello
              namespace: templatenamespace
              labels:
                foo: bar
            spec:
              ttlSecondsAfterFinished: 60
              parallelism: 3
              completions: 3
              suspend: true
              template:
                spec:
                  serviceAccountName: foo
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
        tpl_file.write_text(job_template_yaml)

        return tpl_file

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_job_template_file(self, randomize_name, job_template_file, clean_dags_dagruns_and_dagbundles):
        k = KubernetesJobOperator(
            task_id="task",
            random_name_suffix=randomize_name,
            job_template_file=job_template_file,
        )
        job = k.build_job_request_obj(create_context(k))

        if randomize_name:
            assert job.metadata.name.startswith("job-hello")
            assert job.metadata.name != "job-hello"
        else:
            assert job.metadata.name == "job-hello"
        assert job.metadata.labels == {"foo": "bar"}
        assert job.metadata.namespace == "templatenamespace"
        assert job.spec.template.spec.containers[0].image == "ubuntu:16.04"
        assert job.spec.template.spec.containers[0].image_pull_policy == "Always"
        assert job.spec.template.spec.containers[0].command == ["something"]
        assert job.spec.template.spec.service_account_name == "foo"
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

        assert job.spec.template.spec.affinity.to_dict() == affinity

    @pytest.mark.parametrize("randomize_name", (True, False))
    def test_job_template_file_kwargs_override(
        self, randomize_name, job_template_file, clean_dags_dagruns_and_dagbundles
    ):
        # kwargs take precedence, however
        image = "some.custom.image:andtag"
        name_base = "world"
        k = KubernetesJobOperator(
            task_id="task",
            job_template_file=job_template_file,
            name=name_base,
            random_name_suffix=randomize_name,
            image=image,
            labels={"hello": "world"},
        )
        job = k.build_job_request_obj(create_context(k))

        # make sure the kwargs takes precedence (and that name is randomized when expected)
        if randomize_name:
            assert job.metadata.name.startswith(f"job-{name_base}")
            assert job.metadata.name != f"job-{name_base}"
        else:
            assert job.metadata.name == f"job-{name_base}"
        assert job.spec.template.spec.containers[0].image == image
        assert job.metadata.labels == {
            "foo": "bar",
            "hello": "world",
        }

    @patch(HOOK_CLASS, autospec=True)
    def test_build_job_request_obj_dry_run_skips_live_kube_client(self, hook_mock):
        """dry_run must not require a live Kubernetes API client (e.g. no kube config available)."""
        type(hook_mock.return_value).is_in_cluster = mock.PropertyMock(
            side_effect=RuntimeError("kube config not available")
        )
        hook_mock.return_value.get_namespace.return_value = "default"
        k = KubernetesJobOperator(
            name="test",
            task_id="task",
        )
        job = k.build_job_request_obj(dry_run=True)
        assert "airflow_kpo_in_cluster" not in job.spec.template.metadata.labels

        with pytest.raises(RuntimeError, match="kube config not available"):
            k.build_job_request_obj()

    @patch(HOOK_CLASS, autospec=True)
    def test_dry_run_method_prints_job_without_live_kube_client(self, hook_mock, capsys):
        type(hook_mock.return_value).is_in_cluster = mock.PropertyMock(
            side_effect=RuntimeError("kube config not available")
        )
        hook_mock.return_value.get_namespace.return_value = "default"
        k = KubernetesJobOperator(
            name="test",
            task_id="task",
        )
        k.dry_run()

        assert "kind: Job" in capsys.readouterr().out

    def test_task_id_as_name(self):
        k = KubernetesJobOperator(
            task_id=".hi.-_09HI",
            random_name_suffix=False,
        )
        job = k.build_job_request_obj({})
        assert job.metadata.name == "job-hi-09hi"

    def test_task_id_as_name_with_suffix(self):
        k = KubernetesJobOperator(
            task_id=".hi.-_09HI",
            random_name_suffix=True,
        )
        job = k.build_job_request_obj({})
        expected = "job-hi-09hi"
        assert job.metadata.name[: len(expected)] == expected
        assert re.match(rf"{expected}-[a-z0-9]{{8}}", job.metadata.name) is not None

    def test_task_id_as_name_with_suffix_very_long(self):
        k = KubernetesJobOperator(
            task_id="a" * 250,
            random_name_suffix=True,
        )
        job = k.build_job_request_obj({})
        assert (
            re.match(
                r"job-a{50}-[a-z0-9]{8}",
                job.metadata.name,
            )
            is not None
        )

    def test_task_id_as_name_dag_id_is_ignored(self):
        dag = DAG(dag_id="this_is_a_dag_name", schedule=None, start_date=pendulum.now())
        k = KubernetesJobOperator(
            task_id="a_very_reasonable_task_name",
            dag=dag,
        )
        job = k.build_job_request_obj({})
        assert re.match(r"job-a-very-reasonable-task-name-[a-z0-9-]+", job.metadata.name) is not None

    @pytest.mark.parametrize("randomize", [True, False])
    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_name_normalized_on_execution(
        self, mock_hook, mock_create_job, mock_build_job_request_obj, randomize
    ):
        """Test that names with underscores are normalized to hyphens on execution."""
        name_base = "test_extra-123"
        normalized_name = "test-extra-123"

        mock_hook.return_value.is_job_failed.return_value = False
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        mock_job.metadata.name = f"job-{normalized_name}"
        mock_job.metadata.namespace = "default"
        mock_create_job.return_value = mock_job
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = dict(ti=mock_ti)

        op = KubernetesJobOperator(
            name=name_base,
            random_name_suffix=randomize,
            task_id="task",
        )

        op.execute(context=context)

        # Verify the name was normalized (underscore replaced with hyphen)
        if randomize:
            assert op.name.startswith(normalized_name)
        else:
            assert op.name == normalized_name

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute(self, mock_hook, mock_create_job, mock_build_job_request_obj, mock_get_pods):
        mock_hook.return_value.is_job_failed.return_value = False
        mock_job_request_obj = mock_build_job_request_obj.return_value
        mock_job_expected = mock_create_job.return_value
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = dict(ti=mock_ti)

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=False)
        execute_result = op.execute(context=context)

        mock_build_job_request_obj.assert_called_once_with(op, context)
        mock_create_job.assert_called_once_with(op, job_request_obj=mock_job_request_obj)
        mock_ti.xcom_push.assert_has_calls(
            [
                mock.call(key="job_name", value=mock_job_expected.metadata.name),
                mock.call(key="job_namespace", value=mock_job_expected.metadata.namespace),
                mock.call(key="job", value=mock_job_expected.to_dict.return_value),
            ]
        )

        assert op.job_request_obj == mock_job_request_obj
        assert op.job == mock_job_expected
        assert not op.wait_until_job_complete
        assert execute_result is None
        assert not mock_hook.return_value.wait_until_job_complete.called

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_with_parallelism(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
    ):
        mock_hook.return_value.is_job_failed.return_value = False
        mock_job_request_obj = mock_build_job_request_obj.return_value
        mock_job_expected = mock_create_job.return_value
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = dict(ti=mock_ti)

        op = KubernetesJobOperator(task_id="test_task_id", parallelism=2, wait_until_job_complete=False)
        execute_result = op.execute(context=context)

        mock_build_job_request_obj.assert_called_once_with(op, context)
        mock_create_job.assert_called_once_with(op, job_request_obj=mock_job_request_obj)
        mock_ti.xcom_push.assert_has_calls(
            [
                mock.call(key="job_name", value=mock_job_expected.metadata.name),
                mock.call(key="job_namespace", value=mock_job_expected.metadata.namespace),
                mock.call(key="job", value=mock_job_expected.to_dict.return_value),
            ]
        )

        assert op.job_request_obj == mock_job_request_obj
        assert op.job == mock_job_expected
        mock_get_pods.assert_not_called()
        assert not op.wait_until_job_complete
        assert execute_result is None
        assert not mock_hook.return_value.wait_until_job_complete.called

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.execute_deferrable"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_in_deferrable(
        self,
        mock_hook,
        mock_execute_deferrable,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
    ):
        mock_hook.return_value.is_job_failed.return_value = False
        mock_job_request_obj = mock_build_job_request_obj.return_value
        mock_job_expected = mock_create_job.return_value
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = dict(ti=mock_ti)

        op = KubernetesJobOperator(
            task_id="test_task_id",
            wait_until_job_complete=True,
            deferrable=True,
        )
        actual_result = op.execute(context=context)

        mock_build_job_request_obj.assert_called_once_with(op, context)
        mock_create_job.assert_called_once_with(op, job_request_obj=mock_job_request_obj)
        mock_ti.xcom_push.assert_has_calls(
            [
                mock.call(key="job_name", value=mock_job_expected.metadata.name),
                mock.call(key="job_namespace", value=mock_job_expected.metadata.namespace),
            ]
        )
        mock_execute_deferrable.assert_called_once()

        assert op.job_request_obj == mock_job_request_obj
        assert op.job == mock_job_expected
        assert actual_result is None
        assert not mock_hook.return_value.wait_until_job_complete.called

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_fail(self, mock_hook, mock_create_job, mock_build_job_request_obj, mock_get_pods):
        mock_hook.return_value.is_job_failed.return_value = "Error"

        op = KubernetesJobOperator(
            task_id="test_task_id",
            wait_until_job_complete=True,
        )

        with pytest.raises(AirflowException):
            op.execute(context=dict(ti=mock.create_autospec(TaskInstance, instance=True)))

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.defer"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobTrigger"), autospec=True)
    def test_execute_deferrable(self, mock_trigger, mock_execute_deferrable):
        mock_cluster_context = "test-context"
        mock_config_file = "/path/to/kubeconfig"
        mock_in_cluster = False

        mock_job = mock.MagicMock(spec=k8s.V1Job())
        mock_job.metadata.name = JOB_NAME
        mock_job.metadata.namespace = JOB_NAMESPACE

        mock_pod = mock.MagicMock(spec=k8s.V1Pod())
        mock_pod.metadata.name = POD_NAME
        mock_pod.metadata.namespace = POD_NAMESPACE

        mock_trigger_instance = mock_trigger.return_value

        op = KubernetesJobOperator(
            task_id="test_task_id",
            kubernetes_conn_id=KUBERNETES_CONN_ID,
            cluster_context=mock_cluster_context,
            config_file=mock_config_file,
            in_cluster=mock_in_cluster,
            job_poll_interval=POLL_INTERVAL,
            wait_until_job_complete=True,
            deferrable=True,
        )
        op.job = mock_job
        op.pod = mock_pod
        op.pods = [
            mock_pod,
        ]

        actual_result = op.execute_deferrable()

        mock_execute_deferrable.assert_called_once_with(
            op,
            trigger=mock_trigger_instance,
            method_name="execute_complete",
        )
        mock_trigger.assert_called_once_with(
            job_name=JOB_NAME,
            job_namespace=JOB_NAMESPACE,
            pod_names=[
                POD_NAME,
            ],
            pod_namespace=POD_NAMESPACE,
            base_container_name=op.BASE_CONTAINER_NAME,
            kubernetes_conn_id=KUBERNETES_CONN_ID,
            cluster_context=mock_cluster_context,
            config_file=mock_config_file,
            in_cluster=mock_in_cluster,
            poll_interval=POLL_INTERVAL,
            get_logs=True,
            do_xcom_push=False,
        )
        assert actual_result is None

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.defer"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobTrigger"), autospec=True)
    def test_execute_deferrable_with_parallelism(self, mock_trigger, mock_execute_deferrable):
        mock_cluster_context = "test-context"
        mock_config_file = "/path/to/kubeconfig"
        mock_in_cluster = False

        mock_job = mock.MagicMock(spec=k8s.V1Job())
        mock_job.metadata.name = JOB_NAME
        mock_job.metadata.namespace = JOB_NAMESPACE

        pod_name_1 = POD_NAME + "-1"
        mock_pod_1 = mock.MagicMock(spec=k8s.V1Pod())
        mock_pod_1.metadata.name = pod_name_1
        mock_pod_1.metadata.namespace = POD_NAMESPACE

        pod_name_2 = POD_NAME + "-2"
        mock_pod_2 = mock.MagicMock(spec=k8s.V1Pod())
        mock_pod_2.metadata.name = pod_name_2
        mock_pod_2.metadata.namespace = POD_NAMESPACE

        mock_trigger_instance = mock_trigger.return_value

        op = KubernetesJobOperator(
            task_id="test_task_id",
            kubernetes_conn_id=KUBERNETES_CONN_ID,
            cluster_context=mock_cluster_context,
            config_file=mock_config_file,
            in_cluster=mock_in_cluster,
            job_poll_interval=POLL_INTERVAL,
            parallelism=2,
            wait_until_job_complete=True,
            deferrable=True,
        )
        op.job = mock_job
        op.pods = [mock_pod_1, mock_pod_2]

        actual_result = op.execute_deferrable()

        mock_execute_deferrable.assert_called_once_with(
            op,
            trigger=mock_trigger_instance,
            method_name="execute_complete",
        )
        mock_trigger.assert_called_once_with(
            job_name=JOB_NAME,
            job_namespace=JOB_NAMESPACE,
            pod_names=[pod_name_1, pod_name_2],
            pod_namespace=POD_NAMESPACE,
            base_container_name=op.BASE_CONTAINER_NAME,
            kubernetes_conn_id=KUBERNETES_CONN_ID,
            cluster_context=mock_cluster_context,
            config_file=mock_config_file,
            in_cluster=mock_in_cluster,
            poll_interval=POLL_INTERVAL,
            get_logs=True,
            do_xcom_push=False,
        )
        assert actual_result is None

    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(f"{HOOK_CLASS}.wait_until_job_complete", autospec=True)
    def test_wait_until_job_complete(
        self,
        mock_wait_until_job_complete,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
    ):
        mock_job_expected = mock_create_job.return_value
        mock_ti = mock.MagicMock(spec=TaskInstance)
        mock_get_pods.return_value = [k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default"))]
        mock_pods_expected = mock_get_pods.return_value

        op = KubernetesJobOperator(
            task_id="test_task_id", wait_until_job_complete=True, job_poll_interval=POLL_INTERVAL
        )
        op.execute(context=dict(ti=mock_ti))

        assert op.wait_until_job_complete
        assert op.job_poll_interval == POLL_INTERVAL
        mock_wait_until_job_complete.assert_called_once_with(
            op.hook,
            job_name=mock_job_expected.metadata.name,
            namespace=mock_job_expected.metadata.namespace,
            job_poll_interval=POLL_INTERVAL,
        )
        assert op.pods == mock_pods_expected
        with pytest.raises(AirflowProviderDeprecationWarning):
            assert op.pod == mock_pods_expected[0]

    @patch(f"{POD_MANAGER_CLASS}.extract_xcom_kill", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.extract_xcom_json", return_value='{"a": "true"}', autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.container_is_running", return_value=True, autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(f"{HOOK_CLASS}.wait_until_job_complete", autospec=True)
    def test_xcom_sidecar_kill_failure_fails_job_instead_of_hanging(
        self,
        mock_wait_until_job_complete,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_await_container_completion,
        mock_await_xcom_sidecar_container_start,
        mock_container_is_running,
        mock_extract_xcom_json,
        mock_extract_xcom_kill,
    ):
        """
        The Job path must not swallow a sidecar kill failure.

        ``wait_until_job_complete`` polls without a timeout and the Job can never reach a
        terminal state while the xcom sidecar keeps looping, so the task would hang. It
        has to fail loudly before the polling starts instead.
        """
        mock_get_pods.return_value = [k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", namespace="default"))]
        mock_extract_xcom_kill.side_effect = PodCommandException(
            "Command failed with stderr: Permission denied"
        )

        op = KubernetesJobOperator(
            task_id="test_task_id",
            wait_until_job_complete=True,
            job_poll_interval=POLL_INTERVAL,
            do_xcom_push=True,
        )

        with pytest.raises(PodCommandException, match="Permission denied"):
            op.execute(context=dict(ti=mock.create_autospec(TaskInstance, instance=True)))

        mock_wait_until_job_complete.assert_not_called()

    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @pytest.mark.parametrize("get_logs", [True, False])
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._write_logs"), autospec=True)
    def test_execute_complete(self, mocked_write_logs, get_logs, do_xcom_push):
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = {"ti": mock_ti}
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        event = {
            "job": mock_job,
            "status": "success",
            "pod_names": [
                POD_NAME,
            ]
            if get_logs
            else None,
            "pod_namespace": POD_NAMESPACE if get_logs else None,
            "xcom_result": [
                TEST_XCOM_RESULT,
            ]
            if do_xcom_push
            else None,
        }

        KubernetesJobOperator(
            task_id="test_task_id", get_logs=get_logs, do_xcom_push=do_xcom_push
        ).execute_complete(context=context, event=event)

        mock_ti.xcom_push.assert_called_once_with(key="job", value=mock_job)

        if get_logs:
            mocked_write_logs.assert_called_once()
        else:
            mocked_write_logs.assert_not_called()

    @pytest.mark.non_db_test_override
    def test_execute_complete_fail(self):
        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = {"ti": mock_ti}
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        event = {"job": mock_job, "status": "error", "message": "error message"}

        with pytest.raises(AirflowException):
            KubernetesJobOperator(task_id="test_task_id").execute_complete(context=context, event=event)

        mock_ti.xcom_push.assert_called_once_with(key="job", value=mock_job)

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._write_logs"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_execute_complete_pod_not_found_skips_logs(self, mock_hook, mocked_write_logs):
        """When a pod is deleted before log retrieval, the task should succeed instead of failing."""
        from kubernetes.client.rest import ApiException

        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = {"ti": mock_ti}
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        event = {
            "job": mock_job,
            "status": "success",
            "pod_names": [POD_NAME],
            "pod_namespace": POD_NAMESPACE,
            "xcom_result": None,
        }

        mock_hook.return_value.get_pod.side_effect = ApiException(status=404, reason="Not Found")

        operator = KubernetesJobOperator(task_id="test_task_id", get_logs=True, do_xcom_push=False)
        operator.execute_complete(context=context, event=event)

        mock_hook.return_value.get_pod.assert_called_once_with(POD_NAME, POD_NAMESPACE)
        mocked_write_logs.assert_not_called()

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._write_logs"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_execute_complete_pod_api_error_does_not_raise(
        self, mock_hook, mocked_write_logs, mock_pod_manager_prop
    ):
        """Non-404 errors fetching the monitoring pod must not fail ``execute_complete``.

        Cleanup is best-effort: log writing is skipped, but the pod is still
        targeted for deletion by name so it doesn't outlive the job.
        """
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_hook.return_value.get_pod.side_effect = ApiException(status=403, reason="Forbidden")
        event = {
            "job": {},
            "status": "success",
            "pod_names": [POD_NAME],
            "pod_namespace": POD_NAMESPACE,
            "xcom_result": None,
        }

        # Must return normally — any raise here is a regression.
        KubernetesJobOperator(task_id="test_task_id", get_logs=True, do_xcom_push=False).execute_complete(
            context={"ti": mock.create_autospec(TaskInstance, instance=True)}, event=event
        )

        # Best-effort cleanup: pod is still scheduled for deletion by name.
        assert pm.deleted == [POD_NAME]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._write_logs"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_execute_complete_uses_event_namespace_fallback(
        self, mock_hook, mocked_write_logs, mock_pod_manager_prop
    ):
        """``pod_namespace`` falls back to ``event["namespace"]`` when absent.

        The monitoring pod must be fetched and deleted from that namespace.
        """
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        pod = _pod(POD_NAME, namespace=JOB_NAMESPACE)

        fetched_namespaces: list[str] = []

        def get_pod(name, namespace):
            fetched_namespaces.append(namespace)
            return pod

        mock_hook.return_value.get_pod.side_effect = get_pod

        event = {
            "job": {"metadata": {"name": JOB_NAME, "namespace": JOB_NAMESPACE}},
            "namespace": JOB_NAMESPACE,
            "status": "success",
            "pod_names": [POD_NAME],
            "xcom_result": None,
        }

        KubernetesJobOperator(task_id="test_task_id", get_logs=True, do_xcom_push=False).execute_complete(
            context={"ti": mock.create_autospec(TaskInstance, instance=True)}, event=event
        )

        assert fetched_namespaces == [JOB_NAMESPACE]
        assert pm.deleted == [POD_NAME]

    @pytest.mark.non_db_test_override
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._write_logs"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_execute_complete_multi_pod_partial_not_found(self, mock_hook, mocked_write_logs):
        """With multiple pods, deleted pods are skipped while surviving pods still get logs written."""
        from kubernetes.client.rest import ApiException

        mock_ti = mock.MagicMock(spec=TaskInstance)
        context = {"ti": mock_ti}
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        surviving_pod = mock.MagicMock(spec=k8s.V1Pod())

        event = {
            "job": mock_job,
            "status": "success",
            "pod_names": ["deleted-pod", "surviving-pod"],
            "pod_namespace": POD_NAMESPACE,
            "xcom_result": None,
        }

        def get_pod_side_effect(name, namespace):
            if name == "deleted-pod":
                raise ApiException(status=404, reason="Not Found")
            return surviving_pod

        mock_hook.return_value.get_pod.side_effect = get_pod_side_effect

        operator = KubernetesJobOperator(task_id="test_task_id", get_logs=True, do_xcom_push=False)
        operator.execute_complete(context=context, event=event)

        assert mock_hook.return_value.get_pod.call_count == 2
        mocked_write_logs.assert_called_once_with(operator, surviving_pod)

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=BatchV1Api), **kwargs
        ),
    )
    def test_on_kill(self, mock_client):
        mock_job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=JOB_NAMESPACE))

        op = KubernetesJobOperator(task_id="test_task_id")
        op.job = mock_job
        op.on_kill()

        assert op._killed is True
        mock_client.return_value.delete_namespaced_job.assert_called_once_with(
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            propagation_policy=ON_KILL_PROPAGATION_POLICY,
        )

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=BatchV1Api), **kwargs
        ),
    )
    def test_on_kill_termination_grace_period(self, mock_client):
        mock_job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=JOB_NAMESPACE))
        termination_grace_period = 30

        op = KubernetesJobOperator(task_id="test_task_id", termination_grace_period=termination_grace_period)
        op.job = mock_job
        op.on_kill()

        mock_client.return_value.delete_namespaced_job.assert_called_once_with(
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            propagation_policy=ON_KILL_PROPAGATION_POLICY,
            grace_period_seconds=termination_grace_period,
        )

    @pytest.mark.non_db_test_override
    @mock.patch.object(KubernetesJobOperator._delete_job.retry, "wait", tenacity.wait_none())
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda: mock.create_autospec(BatchV1Api, instance=True),
    )
    def test_on_kill_retries_job_deletion(self, mock_client):
        mock_client.delete_namespaced_job.side_effect = [ApiException(status=503), None]

        op = KubernetesJobOperator(task_id="test_task_id")
        op.job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=JOB_NAMESPACE))
        op.on_kill()

        assert (
            mock_client.delete_namespaced_job.call_args_list
            == [
                mock.call(
                    name=JOB_NAME, namespace=JOB_NAMESPACE, propagation_policy=ON_KILL_PROPAGATION_POLICY
                )
            ]
            * 2
        )

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=BatchV1Api), **kwargs
        ),
    )
    def test_on_kill_none_job(self, mock_job_client):
        op = KubernetesJobOperator(task_id="test_task_id")
        op.on_kill()

        mock_job_client.return_value.delete_namespaced_job.assert_not_called()

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=BatchV1Api), **kwargs
        ),
    )
    def test_on_kill_respects_keep_pod_action(self, mock_client, mock_pod_manager_prop):
        """With ``on_kill_action="keep_pod"`` the job is deleted but monitoring pods survive."""
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=JOB_NAMESPACE))
        pod = _pod(POD_NAME)

        op = KubernetesJobOperator(task_id="test_task_id", on_kill_action="keep_pod")
        op.job = mock_job
        op.pods = [pod]
        op.on_kill()

        assert op._killed is True
        assert pm.deleted == []

    @pytest.mark.parametrize("parallelism", [1, 2])
    @pytest.mark.parametrize("do_xcom_push", [True, False])
    @pytest.mark.parametrize("get_logs", [True, False])
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.extract_xcom"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.fetch_requested_container_logs", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", autospec=True)
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", autospec=True)
    @patch(f"{HOOK_CLASS}.wait_until_job_complete", autospec=True)
    def test_execute_xcom_and_logs(
        self,
        mock_wait_until_job_complete,
        mock_await_container_completion,
        mock_await_xcom_sidecar_container_start,
        mocked_fetch_logs,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_extract_xcom,
        get_logs,
        do_xcom_push,
        parallelism,
    ):
        mock_pod_1 = mock.MagicMock(spec=k8s.V1Pod())
        if parallelism == 2:
            mock_pod_2 = mock.MagicMock(spec=k8s.V1Pod())
            mock_get_pods.return_value = [mock_pod_1, mock_pod_2]
        else:
            mock_get_pods.return_value = [mock_pod_1]
        mock_ti = mock.MagicMock(spec=TaskInstance)
        op = KubernetesJobOperator(
            task_id="test_task_id",
            wait_until_job_complete=True,
            job_poll_interval=POLL_INTERVAL,
            get_logs=get_logs,
            do_xcom_push=do_xcom_push,
            parallelism=parallelism,
        )

        op.execute(context=dict(ti=mock_ti))

        if do_xcom_push and not parallelism:
            mock_extract_xcom.assert_called_once()
        elif do_xcom_push and parallelism is not None:
            assert mock_extract_xcom.call_count == parallelism
        else:
            mock_extract_xcom.assert_not_called()

        if get_logs and not parallelism:
            mocked_fetch_logs.assert_called_once()
        elif get_logs and parallelism is not None:
            assert mocked_fetch_logs.call_count == parallelism
        else:
            mocked_fetch_logs.assert_not_called()

    @pytest.mark.parametrize("retries", [3, 0])
    @pytest.mark.parametrize("parallelism", [1, 2])
    @patch(JOB_OPERATORS_PATH.format("sleep"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.log_matching_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._build_find_pod_label_selector"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=["list_namespaced_pod", "delete_namespaced_job"]), **kwargs
        ),
    )
    def test_get_pods(
        self,
        mock_client,
        mock_build_find_pod_label_selector,
        mock_log_matching_pod,
        mock_sleep,
        parallelism,
        retries,
    ):
        mock_context = {"ti": mock.create_autospec(TaskInstance, instance=True)}
        mock_build_find_pod_label_selector.return_value = {
            "dag_id": "fakedag",
            "task_id": "faketask",
            "run_id": "fakerun",
            "kubernetes_pod_operator": "True",
        }
        mock_pod_1 = _pod("pod-1")
        return_value = [mock_pod_1]
        if parallelism == 2:
            mock_pod_2 = _pod("pod-2")
            return_value.append(mock_pod_2)
        side_effects = []
        for _i in range(retries):
            side_effects.append(k8s.V1PodList(items=[]))
        side_effects.append(k8s.V1PodList(items=return_value))
        mock_client.return_value.list_namespaced_pod.side_effect = side_effects

        op = KubernetesJobOperator(
            task_id="faketask", parallelism=parallelism, discover_pods_retry_number=retries
        )

        result = op.get_pods(mock.MagicMock(spec=k8s.V1Pod()), mock_context)

        assert result == return_value
        assert mock_sleep.call_args_list == [mock.call(2)] * retries

        for pod in return_value:
            mock_log_matching_pod.assert_any_call(op, pod=pod, context=mock_context)

    @pytest.mark.parametrize(
        ("successful_try", "delay"), [(3, None), (0, None), (None, None), (1, 0.5), (1, 0)]
    )
    @patch(JOB_OPERATORS_PATH.format("sleep"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.log_matching_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator._build_find_pod_label_selector"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=["list_namespaced_pod", "delete_namespaced_job"]), **kwargs
        ),
    )
    def test_get_pods_retry(
        self,
        mock_client,
        mock_build_find_pod_label_selector,
        mock_log_matching_pod,
        mock_sleep,
        successful_try,
        delay,
    ):
        retries = 3
        mock_context = {"ti": mock.create_autospec(TaskInstance, instance=True)}
        mock_build_find_pod_label_selector.return_value = {
            "dag_id": "fakedag",
            "task_id": "faketask",
            "run_id": "fakerun",
            "kubernetes_pod_operator": "True",
        }

        mock_pod_1 = _pod("pod-1")
        return_value = [mock_pod_1]

        side_effects = []
        for i in range(retries + 1):
            items = []
            if i == successful_try:
                items.append(mock_pod_1)
            side_effects.append(k8s.V1PodList(items=items))
        mock_client.return_value.list_namespaced_pod.side_effect = side_effects

        options = {} if delay is None else {"discover_pods_retry_delay": delay}
        op = KubernetesJobOperator(
            task_id="faketask", parallelism=1, discover_pods_retry_number=retries, **options
        )
        pod_request = _pod("request-pod")

        if successful_try is None:
            with pytest.raises(AirflowException, match="No pods running with labels"):
                op.get_pods(pod_request, mock_context)
            expected_retries = retries
        else:
            assert op.get_pods(pod_request, mock_context) == return_value
            expected_retries = successful_try

        assert mock_client.return_value.list_namespaced_pod.call_count == expected_retries + 1
        expected_delay = 2 if delay is None else delay
        assert mock_sleep.call_args_list == (
            [mock.call(expected_delay)] * expected_retries if expected_delay else []
        )

    @pytest.mark.non_db_test_override
    @pytest.mark.parametrize("delay", [-1, float("inf"), float("nan")], ids=["negative", "inf", "nan"])
    def test_reject_invalid_discover_pods_retry_delay(self, delay):
        with pytest.raises(ValueError, match="discover_pods_retry_delay must be finite and non-negative"):
            KubernetesJobOperator(task_id="test", discover_pods_retry_delay=delay)

    @pytest.mark.non_db_test_override
    @pytest.mark.parametrize(
        ("unwrap_single", "parallelism", "expected"),
        [
            (True, 1, "xcom-result"),
            (True, 2, ["xcom-result", "xcom-result"]),
            (False, 1, ["xcom-result"]),
        ],
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.extract_xcom"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"),
        mock.MagicMock(spec=["__call__"]),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), mock.MagicMock(spec=["__call__"]))
    @patch(f"{POD_MANAGER_CLASS}.await_xcom_sidecar_container_start", mock.MagicMock(spec=["__call__"]))
    @patch(f"{POD_MANAGER_CLASS}.await_container_completion", mock.MagicMock(spec=["__call__"]))
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_xcom_respects_unwrap_single(
        self,
        mock_hook,
        mock_get_pods,
        mock_extract_xcom,
        unwrap_single,
        parallelism,
        expected,
    ):
        mock_hook.return_value.is_job_failed.return_value = None
        mock_extract_xcom.return_value = "xcom-result"
        mock_get_pods.return_value = [mock.MagicMock(spec=k8s.V1Pod()) for _ in range(parallelism)]

        op = KubernetesJobOperator(
            task_id="test_task_id",
            wait_until_job_complete=True,
            do_xcom_push=True,
            get_logs=False,
            parallelism=parallelism,
            unwrap_single=unwrap_single,
        )

        result = op.execute(context=dict(ti=mock.create_autospec(TaskInstance, instance=True)))

        assert result == expected

    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_create_zero_parallelism_job(self, mock_hook, mock_build_job_request_obj, mock_get_pods):
        mock_context = {"ti": mock.create_autospec(TaskInstance, instance=True)}
        mock_job = mock.MagicMock(spec=k8s.V1Job())
        mock_job.to_dict.return_value = {}
        mock_hook.return_value.get_namespace.return_value = "fakenamespace"
        mock_build_job_request_obj.return_value = mock_job
        op = KubernetesJobOperator(task_id="faketask", parallelism=0, wait_until_job_complete=False)

        op.execute(mock_context)

        mock_hook.return_value.create_job.assert_called_once_with(job=mock_job)
        mock_get_pods.assert_not_called()

    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.hook"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=KubernetesHook), **kwargs
        ),
    )
    def test_create_zero_parallelism_fails_validation(
        self, mock_hook, mock_build_job_request_obj, mock_get_pods
    ):
        mock_context = {"ti": mock.create_autospec(TaskInstance, instance=True)}
        op = KubernetesJobOperator(task_id="faketask", parallelism=0, wait_until_job_complete=True)

        with pytest.raises(AirflowException):
            op.execute(mock_context)

        mock_build_job_request_obj.assert_not_called()
        mock_hook.return_value.create_job.assert_not_called()
        mock_get_pods.assert_not_called()

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.find_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_cleans_up_all_pods_on_success(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_find_pod,
        mock_pod_manager_prop,
    ):
        """Every monitoring pod is deleted after a successful job, including under ``parallelism>1``.

        Real ``post_complete_action`` runs; only the K8s SDK boundary is faked.
        """
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_hook.return_value.is_job_failed.return_value = False
        pod_1 = _pod("pod-1")
        pod_2 = _pod("pod-2")
        mock_get_pods.return_value = [pod_1, pod_2]
        mock_find_pod.side_effect = [pod_1, pod_2]
        mock_hook.return_value.get_pod.side_effect = lambda name, namespace: (
            pod_1 if name == "pod-1" else pod_2
        )

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=True, parallelism=2)
        op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        assert sorted(pm.deleted) == ["pod-1", "pod-2"]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.find_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_cleans_up_pod_on_failure(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_find_pod,
        mock_pod_manager_prop,
    ):
        """When the job fails, the monitoring pod is still deleted and the error propagates."""
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_hook.return_value.is_job_failed.return_value = "Error"
        pod = _pod("pod-1", phase="Failed")
        mock_get_pods.return_value = [pod]
        mock_find_pod.return_value = pod
        mock_hook.return_value.get_pod.return_value = pod

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=True)
        with pytest.raises(AirflowException, match="is failed with error"):
            op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        assert pm.deleted == ["pod-1"]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_keep_pod_skips_cleanup(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_pod_manager_prop,
    ):
        """``on_finish_action=keep_pod`` leaves the monitoring pod untouched."""
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_hook.return_value.is_job_failed.return_value = False
        pod = _pod("pod-1")
        mock_get_pods.return_value = [pod]
        mock_hook.return_value.get_pod.return_value = pod

        op = KubernetesJobOperator(
            task_id="test_task_id", wait_until_job_complete=True, on_finish_action="keep_pod"
        )
        op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        assert pm.deleted == []

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.find_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_cleanup_error_on_success_does_not_raise(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_find_pod,
        mock_pod_manager_prop,
    ):
        """A delete failure on one pod must not stop cleanup of the others nor fail the task.

        Exercises the real ``post_complete_action`` against a recording pod_manager
        whose first ``delete_pod`` raises at the K8s SDK boundary.
        """
        mock_hook.return_value.is_job_failed.return_value = False
        pod_1 = _pod("pod-1")
        pod_2 = _pod("pod-2")
        mock_get_pods.return_value = [pod_1, pod_2]
        mock_find_pod.side_effect = [pod_1, pod_2]
        mock_hook.return_value.get_pod.side_effect = lambda name, namespace: (
            pod_1 if name == "pod-1" else pod_2
        )
        pm = _recording_pod_manager()
        original_side_effect = pm.delete_pod.side_effect

        def delete_side_effect(pod):
            if pod.metadata.name == "pod-1":
                raise ApiException(status=500, reason="boom")
            original_side_effect(pod)

        pm.delete_pod.side_effect = delete_side_effect
        mock_pod_manager_prop.return_value = pm

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=True, parallelism=2)
        op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        # pod-1's delete blew up; pod-2 still got deleted.
        assert pm.deleted == ["pod-2"]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.find_pod"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_cleanup_error_does_not_mask_job_failure(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_find_pod,
        mock_pod_manager_prop,
    ):
        """When the job already failed, a cleanup error must not replace the job-level error.

        The recording side_effect lets us observe that cleanup was *attempted*
        even when it raises — the contract is "attempt cleanup, swallow any
        error, preserve the original job failure".
        """
        mock_hook.return_value.is_job_failed.return_value = "Error"
        pod = _pod("pod-1", phase="Failed")
        mock_get_pods.return_value = [pod]
        mock_find_pod.return_value = pod
        mock_hook.return_value.get_pod.return_value = pod
        attempted: list[str] = []

        def boom(pod):
            attempted.append(pod.metadata.name)
            raise ApiException(status=500, reason="boom")

        pm = mock.create_autospec(PodManager, instance=True)
        pm.delete_pod.side_effect = boom
        mock_pod_manager_prop.return_value = pm

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=True)
        # The job-level error wins; the cleanup ApiException is swallowed.
        with pytest.raises(AirflowException, match="is failed with error"):
            op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        # Cleanup was still attempted even though it raised.
        assert attempted == ["pod-1"]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.execute_deferrable"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.get_pods"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.build_job_request_obj"), autospec=True)
    @patch(JOB_OPERATORS_PATH.format("KubernetesJobOperator.create_job"), autospec=True)
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_does_not_cleanup_when_deferring(
        self,
        mock_hook,
        mock_create_job,
        mock_build_job_request_obj,
        mock_get_pods,
        mock_execute_deferrable,
        mock_pod_manager_prop,
    ):
        """A ``TaskDeferred`` on the way out of ``execute()`` must leave pods alive.

        The trigger still needs to watch them; cleanup happens on resume in
        ``execute_complete``.
        """
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        pod = _pod("pod-1")
        mock_get_pods.return_value = [pod]
        mock_execute_deferrable.side_effect = TaskDeferred(
            trigger=mock.create_autospec(KubernetesJobTrigger, instance=True), method_name="execute_complete"
        )

        op = KubernetesJobOperator(task_id="test_task_id", wait_until_job_complete=True, deferrable=True)
        with pytest.raises(TaskDeferred):
            op.execute(context={"ti": mock.create_autospec(TaskInstance, instance=True)})

        assert pm.deleted == []

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(HOOK_CLASS, autospec=True)
    def test_execute_complete_cleans_up_pods(self, mock_hook, mock_pod_manager_prop):
        """Deferrable resume path cleans up every monitoring pod listed in the event.

        Covers ``parallelism>1`` and the original leak vector ``get_logs=False``.
        Real ``post_complete_action`` runs; only the K8s SDK boundary is faked.
        """
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        pod_1 = _pod("pod-1")
        pod_2 = _pod("pod-2")
        mock_hook.return_value.get_pod.side_effect = lambda name, namespace: (
            pod_1 if name == "pod-1" else pod_2
        )
        event = {
            "status": "success",
            "message": "ok",
            "job": {"metadata": {"name": JOB_NAME, "namespace": JOB_NAMESPACE}},
            "pod_names": ["pod-1", "pod-2"],
            "pod_namespace": POD_NAMESPACE,
            "xcom_result": None,
        }

        KubernetesJobOperator(task_id="test_task_id", get_logs=False).execute_complete(
            context={"ti": mock.create_autospec(TaskInstance, instance=True)}, event=event
        )

        assert sorted(pm.deleted) == ["pod-1", "pod-2"]

    @pytest.mark.non_db_test_override
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.pod_manager"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=PodManager), **kwargs
        ),
    )
    @patch(
        JOB_OPERATORS_PATH.format("KubernetesJobOperator.job_client"),
        new_callable=lambda **kwargs: mock.PropertyMock(
            return_value=mock.MagicMock(spec=BatchV1Api), **kwargs
        ),
    )
    def test_on_kill_deletes_monitoring_pods(self, mock_client, mock_pod_manager_prop):
        """``on_kill`` deletes the job and every monitoring pod owned by the operator."""
        pm = _recording_pod_manager()
        mock_pod_manager_prop.return_value = pm
        mock_job = k8s.V1Job(metadata=k8s.V1ObjectMeta(name=JOB_NAME, namespace=JOB_NAMESPACE))
        pod_1 = _pod("pod-1")
        pod_2 = _pod("pod-2")

        op = KubernetesJobOperator(task_id="test_task_id")
        op.job = mock_job
        op.pods = [pod_1, pod_2]
        op.on_kill()

        assert sorted(pm.deleted) == ["pod-1", "pod-2"]


@pytest.mark.db_test
@pytest.mark.execution_timeout(300)
class TestKubernetesDeleteJobOperator:
    @pytest.fixture(autouse=True)
    def setup_tests(self):
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self._default_client_mock = self._default_client_patch.start()
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()

        yield

        patch.stopall()

    @patch(f"{HOOK_CLASS}.get_job_status", autospec=True)
    @patch(f"{HOOK_CLASS}.wait_until_job_complete", autospec=True)
    @patch("kubernetes.config.load_kube_config", autospec=True)
    @patch("kubernetes.client.api.BatchV1Api.delete_namespaced_job", autospec=True)
    def test_execute(
        self,
        mock_delete_namespaced_job,
        mock_load_kube_config,
        mock_wait_until_job_complete,
        mock_get_job_status,
    ):
        op = KubernetesDeleteJobOperator(
            kubernetes_conn_id="kubernetes_default",
            task_id="test_delete_job",
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
        )

        op.execute(None)

        assert not mock_wait_until_job_complete.called
        mock_get_job_status.assert_called_once_with(op.hook, job_name=JOB_NAME, namespace=JOB_NAMESPACE)
        mock_delete_namespaced_job.assert_called_once_with(op.client, name=JOB_NAME, namespace=JOB_NAMESPACE)

    @patch(f"{HOOK_CLASS}.get_job_status", autospec=True)
    @patch(f"{HOOK_CLASS}.wait_until_job_complete", autospec=True)
    @patch("kubernetes.config.load_kube_config", autospec=True)
    @patch("kubernetes.client.api.BatchV1Api.delete_namespaced_job", autospec=True)
    def test_execute_wait_for_completion_true(
        self,
        mock_delete_namespaced_job,
        mock_load_kube_config,
        mock_wait_until_job_complete,
        mock_get_job_status,
    ):
        op = KubernetesDeleteJobOperator(
            kubernetes_conn_id="kubernetes_default",
            task_id="test_delete_job",
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            wait_for_completion=True,
            poll_interval=JOB_POLL_INTERVAL,
        )

        op.execute({})

        mock_wait_until_job_complete.assert_called_once_with(
            op.hook,
            job_name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            job_poll_interval=JOB_POLL_INTERVAL,
        )
        assert not mock_get_job_status.called
        mock_delete_namespaced_job.assert_called_once_with(op.client, name=JOB_NAME, namespace=JOB_NAMESPACE)

    @pytest.mark.parametrize(
        ("on_status", "success", "fail", "deleted"),
        [
            (None, True, True, True),
            (None, True, False, True),
            (None, False, True, True),
            (None, False, False, True),
            ("Complete", True, True, True),
            ("Complete", True, False, True),
            ("Complete", False, True, False),
            ("Complete", False, False, False),
            ("Failed", True, True, True),
            ("Failed", True, False, False),
            ("Failed", False, True, True),
            ("Failed", False, False, False),
        ],
    )
    @patch(f"{HOOK_CLASS}.is_job_failed", autospec=True)
    @patch(f"{HOOK_CLASS}.is_job_successful", autospec=True)
    @patch("kubernetes.config.load_kube_config", autospec=True)
    @patch("kubernetes.client.api.BatchV1Api.delete_namespaced_job", autospec=True)
    def test_execute_delete_on_status(
        self,
        mock_delete_namespaced_job,
        mock_load_kube_config,
        mock_is_job_successful,
        mock_is_job_failed,
        on_status,
        success,
        fail,
        deleted,
    ):
        mock_is_job_successful.return_value = success
        mock_is_job_failed.return_value = fail

        op = KubernetesDeleteJobOperator(
            kubernetes_conn_id="kubernetes_default",
            task_id="test_delete_job",
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            delete_on_status=on_status,
        )

        op.execute({})

        assert mock_delete_namespaced_job.called == deleted

    def test_execute_delete_on_status_exception(self):
        invalid_delete_on_status = "".join(
            random.choices(string.ascii_letters + string.digits, k=random.randint(1, 16))
        )

        op = KubernetesDeleteJobOperator(
            kubernetes_conn_id="kubernetes_default",
            task_id="test_delete_job",
            name=JOB_NAME,
            namespace=JOB_NAMESPACE,
            delete_on_status=invalid_delete_on_status,
        )

        with pytest.raises(AirflowException):
            op.execute({})


@pytest.mark.execution_timeout(300)
class TestKubernetesPatchJobOperator:
    @pytest.fixture(autouse=True)
    def setup_tests(self):
        self._default_client_patch = patch(f"{HOOK_CLASS}._get_default_client", autospec=True)
        self._default_client_mock = self._default_client_patch.start()
        patch("kubernetes.client.CoreV1Api.read_namespaced_pod", autospec=True).start()

        yield

        patch.stopall()

    @pytest.mark.db_test
    @patch("kubernetes.config.load_kube_config", autospec=True)
    @patch("kubernetes.client.api.BatchV1Api.patch_namespaced_job", autospec=True)
    def test_update_execute(self, mock_patch_namespaced_job, mock_load_kube_config):
        op = KubernetesPatchJobOperator(
            kubernetes_conn_id="kubernetes_default",
            task_id="test_update_job",
            name="test_job_name",
            namespace="test_job_namespace",
            body={"spec": {"suspend": False}},
        )

        op.execute(None)

        mock_patch_namespaced_job.assert_called()
