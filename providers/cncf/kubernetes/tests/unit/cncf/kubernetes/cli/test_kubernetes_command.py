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

import importlib
import os
from datetime import timedelta
from unittest import mock
from unittest.mock import MagicMock, call, create_autospec

import kubernetes
import pytest
import time_machine
from dateutil.parser import parse
from kubernetes.client import models as k8s

from airflow.cli import cli_parser
from airflow.executors import executor_loader
from airflow.providers.cncf.kubernetes.cli import kubernetes_command
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor import KubernetesExecutor

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS

pytestmark = pytest.mark.db_test

NOW = parse("2024-01-01T13:15:17Z")


def get_bound_method_spec(cls, method_name):
    method = getattr(cls, method_name)
    return method.__get__(mock.sentinel.spec_instance, cls)


def make_container_status(state):
    return k8s.V1ContainerStatus(
        name="base", ready=False, restart_count=0, image="img", image_id="id", state=state
    )


def make_terminated_status(finished_at):
    return make_container_status(
        k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0, finished_at=finished_at))
    )


def make_terminal_pod(
    name,
    phase,
    reason=None,
    restart_policy="Never",
    finished_at=None,
    init_finished_at=None,
    condition_time=None,
):
    conditions = (
        [k8s.V1PodCondition(type="Ready", status="False", last_transition_time=condition_time)]
        if condition_time
        else []
    )
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=name, creation_timestamp=NOW - timedelta(hours=1)),
        spec=k8s.V1PodSpec(containers=[], restart_policy=restart_policy),
        status=k8s.V1PodStatus(
            phase=phase,
            reason=reason,
            container_statuses=[make_terminated_status(finished_at)] if finished_at else [],
            init_container_statuses=[make_terminated_status(init_finished_at)] if init_finished_at else [],
            conditions=conditions,
        ),
    )


def make_pod_list(pods, continue_token=None):
    return k8s.V1PodList(metadata=k8s.V1ListMeta(_continue=continue_token), items=pods)


def make_pod(name, phase, reason=None, restart_policy="Never"):
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name=name, creation_timestamp=NOW - timedelta(hours=1)),
        spec=k8s.V1PodSpec(containers=[], restart_policy=restart_policy),
        status=k8s.V1PodStatus(phase=phase, reason=reason),
    )


def assert_list_namespaced_pod_called_once(mock_list_pods, **expected_kwargs):
    assert mock_list_pods.call_count == 1
    assert mock_list_pods.call_args.args == ()
    assert mock_list_pods.call_args.kwargs == expected_kwargs


def assert_delete_pod_called_once(delete_pod, pod_name, namespace):
    delete_pod.assert_called_once()
    actual_name, actual_namespace, kube_client = delete_pod.call_args.args
    assert (actual_name, actual_namespace) == (pod_name, namespace)
    assert isinstance(kube_client, kubernetes.client.CoreV1Api)


class TestGenerateDagYamlCommand:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "KubernetesExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    def test_generate_dag_yaml(self, tmp_path):
        path = tmp_path / "miscellaneous_test_dag_run_after_loop_2020-11-03T00_00_00_plus_00_00.yml"
        kubernetes_command.generate_pod_yaml(
            self.parser.parse_args(
                [
                    "kubernetes",
                    "generate-dag-yaml",
                    "miscellaneous_test_dag",
                    "--logical-date",
                    "2020-11-03",
                    "--output-path",
                    os.fspath(path.parent),
                ]
                if AIRFLOW_V_3_0_PLUS
                else [
                    "kubernetes",
                    "generate-dag-yaml",
                    "miscellaneous_test_dag",
                    "2020-11-03",
                    "--output-path",
                    os.fspath(path.parent),
                ]
            )
        )
        assert sum(1 for _ in path.parent.iterdir()) == 1
        output_path = path.parent / "airflow_yaml_output"
        assert sum(1 for _ in output_path.iterdir()) == 6
        assert os.path.isfile(output_path / path.name)
        assert (output_path / path.name).stat().st_size > 0


class _ExecutorWithOwnClient(KubernetesExecutor):
    client_factory = "my_company.build_client"


TEAM_CONF = {
    ("core", "multi_team"): "True",
    ("core", "executor"): (
        f"KubernetesExecutor;team_a={__name__}._ExecutorWithOwnClient,KubernetesExecutor;"
        "team_b=LocalExecutor,KubernetesExecutor"
    ),
    ("kubernetes_executor", "namespace"): "global-namespace",
}
TEAM_NAMESPACES = {
    "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__NAMESPACE": "team-a-namespace",
    "AIRFLOW__TEAM_B___KUBERNETES_EXECUTOR__NAMESPACE": "team-b-namespace",
}


class TestCleanUpPodsCommand:
    label_selector = "dag_id,task_id,try_number,airflow_version"

    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "KubernetesExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    def test_delete_pod(self):
        kube_client = create_autospec(kubernetes.client.CoreV1Api, instance=True)
        kubernetes_command._delete_pod("dummy", "awesome-namespace", kube_client)
        kube_client.delete_namespaced_pod.assert_called_once()
        assert kube_client.delete_namespaced_pod.call_args.kwargs["name"] == "dummy"
        assert kube_client.delete_namespaced_pod.call_args.kwargs["namespace"] == "awesome-namespace"
        assert isinstance(kube_client.delete_namespaced_pod.call_args.kwargs["body"], k8s.V1DeleteOptions)

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.config.load_incluster_config", autospec=True)
    def test_running_pods_are_not_cleaned(self, load_incluster_config, list_namespaced_pod, delete_pod):
        pods = make_pod_list([make_pod("dummy", "Running")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        delete_pod.assert_not_called()
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.config.load_incluster_config", autospec=True)
    def test_cleanup_succeeded_pods(self, load_incluster_config, list_namespaced_pod, delete_pod):
        pods = make_pod_list([make_pod("dummy", "Succeeded")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        assert_delete_pod_called_once(delete_pod, "dummy", "awesome-namespace")
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_no_cleanup_failed_pods_wo_restart_policy_never(
        self, load_incluster_config, list_namespaced_pod, delete_pod
    ):
        pods = make_pod_list([make_pod("dummy2", "Failed", restart_policy="Always")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        delete_pod.assert_not_called()
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_cleanup_failed_pods_w_restart_policy_never(
        self, load_incluster_config, list_namespaced_pod, delete_pod
    ):
        pods = make_pod_list([make_pod("dummy3", "Failed")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        assert_delete_pod_called_once(delete_pod, "dummy3", "awesome-namespace")
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_cleanup_evicted_pods(self, load_incluster_config, list_namespaced_pod, delete_pod):
        pods = make_pod_list([make_pod("dummy4", "Failed", reason="Evicted")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        assert_delete_pod_called_once(delete_pod, "dummy4", "awesome-namespace")
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_cleanup_pending_pods(self, load_incluster_config, list_namespaced_pod, delete_pod):
        pods = make_pod_list([make_pod("dummy5", "Pending", reason="Unschedulable")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        assert_delete_pod_called_once(delete_pod, "dummy5", "awesome-namespace")
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_cleanup_api_exception_continue(self, load_incluster_config, list_namespaced_pod, delete_pod):
        delete_pod.side_effect = kubernetes.client.rest.ApiException(status=0)
        pods = make_pod_list([make_pod("dummy", "Succeeded")])
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        assert_list_namespaced_pod_called_once(
            list_namespaced_pod, namespace="awesome-namespace", limit=500, label_selector=self.label_selector
        )
        load_incluster_config.assert_called_once()

    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_list_pod_with_continue_token(self, load_incluster_config, list_namespaced_pod, delete_pod):
        pod1 = make_pod("dummy", "Succeeded")
        pods = make_pod_list([pod1], continue_token="dummy-token")
        next_pods = make_pod_list([pod1])
        list_namespaced_pod.side_effect = [pods, next_pods]
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(["kubernetes", "cleanup-pods", "--namespace", "awesome-namespace"])
        )
        calls = [
            call(namespace="awesome-namespace", limit=500, label_selector=self.label_selector),
            call(
                namespace="awesome-namespace",
                limit=500,
                label_selector=self.label_selector,
                _continue="dummy-token",
            ),
        ]
        assert list_namespaced_pod.call_args_list == calls
        assert delete_pod.call_count == 2
        assert all(call.args[:2] == ("dummy", "awesome-namespace") for call in delete_pod.call_args_list)
        assert delete_pod.call_args_list[0].args[2] is delete_pod.call_args_list[1].args[2]
        assert isinstance(delete_pod.call_args_list[0].args[2], kubernetes.client.CoreV1Api)
        load_incluster_config.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.usefixtures("clean_executor_loader")
    @pytest.mark.parametrize("has_resolve_executor_name", [True, False], ids=["resolve", "pre-3.4"])
    @pytest.mark.parametrize(
        ("cli_args", "team_client_kwargs", "namespace"),
        [
            pytest.param([], None, "global-namespace", id="global"),
            pytest.param(
                ["--team", "team_a"],
                {"team_name": "team_a", "executor_client_factory": "my_company.build_client"},
                "team-a-namespace",
                id="team-default-executor",
            ),
            pytest.param(
                ["--team", "team_a", "--executor", "KubernetesExecutor"],
                {"team_name": "team_a", "executor_client_factory": None},
                "team-a-namespace",
                id="team-named-executor",
            ),
            pytest.param(
                ["--team", "team_a", "--namespace", "other-namespace"],
                {"team_name": "team_a", "executor_client_factory": "my_company.build_client"},
                "other-namespace",
                id="namespace-flag",
            ),
            pytest.param(
                ["--team", "team_a", "--namespace", "global-namespace", "--allow-shared-namespace"],
                {"team_name": "team_a", "executor_client_factory": "my_company.build_client"},
                "global-namespace",
                id="allow-shared-namespace",
            ),
        ],
    )
    @conf_vars(TEAM_CONF)
    @mock.patch.dict(os.environ, TEAM_NAMESPACES)
    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.cli.kubernetes_command._get_executor_kube_client", autospec=True
    )
    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command.get_kube_client", autospec=True)
    def test_cleanup_pods_uses_the_teams_executor_client(
        self,
        get_kube_client,
        get_executor_kube_client,
        delete_pod,
        monkeypatch,
        cli_args,
        team_client_kwargs,
        namespace,
        has_resolve_executor_name,
    ):
        if not has_resolve_executor_name:
            monkeypatch.delattr(kubernetes_command.ExecutorLoader, "resolve_executor_name", raising=False)
        client_factory = get_executor_kube_client if team_client_kwargs else get_kube_client
        client_factory.return_value = MagicMock(spec=kubernetes.client.CoreV1Api)
        kube_client = client_factory.return_value
        pod = make_pod("dummy", "Succeeded")
        kube_client.list_namespaced_pod.return_value = make_pod_list([pod])
        kubernetes_command.cleanup_pods(self.parser.parse_args(["kubernetes", "cleanup-pods", *cli_args]))
        if team_client_kwargs:
            get_executor_kube_client.assert_called_once_with(**team_client_kwargs)
            get_kube_client.assert_not_called()
        else:
            get_kube_client.assert_called_once_with()
            get_executor_kube_client.assert_not_called()
        kube_client.list_namespaced_pod.assert_called_once_with(
            namespace=namespace, limit=500, label_selector=self.label_selector
        )
        delete_pod.assert_called_once_with("dummy", namespace, kube_client)

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.usefixtures("clean_executor_loader")
    @pytest.mark.parametrize("has_resolve_executor_name", [True, False], ids=["resolve", "pre-3.4"])
    @pytest.mark.parametrize(
        ("cli_args", "error"),
        [
            pytest.param(["--executor", "KubernetesExecutor"], "--executor requires --team", id="no-team"),
            pytest.param(["--team", "team_c"], "Team 'team_c' has no executors", id="unknown-team"),
            pytest.param(
                ["--team", "team_a", "--executor", "CeleryExecutor"],
                "Unknown executor",
                id="unknown-executor",
            ),
            pytest.param(
                ["--team", "team_b"],
                "LocalExecutor of team 'team_b' isn't a KubernetesExecutor",
                id="not-k8s",
            ),
            pytest.param(
                ["--team", "team_a", "--namespace", "global-namespace"],
                "also used by a global KubernetesExecutor",
                id="shared-with-global",
            ),
            pytest.param(
                ["--team", "team_a", "--namespace", "team-b-namespace"],
                "also used by a KubernetesExecutor of team 'team_b'",
                id="shared-with-team",
            ),
        ],
    )
    @conf_vars(TEAM_CONF)
    @mock.patch.dict(os.environ, TEAM_NAMESPACES)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.cli.kubernetes_command._get_executor_kube_client",
        autospec=True,
        side_effect=AssertionError("connected"),
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.cli.kubernetes_command.get_kube_client",
        autospec=True,
        side_effect=AssertionError("connected"),
    )
    def test_cleanup_pods_team_refuses(
        self,
        get_kube_client,
        get_executor_kube_client,
        monkeypatch,
        cli_args,
        error,
        has_resolve_executor_name,
    ):
        if not has_resolve_executor_name:
            monkeypatch.delattr(kubernetes_command.ExecutorLoader, "resolve_executor_name", raising=False)
        with pytest.raises(SystemExit, match=error):
            kubernetes_command.cleanup_pods(self.parser.parse_args(["kubernetes", "cleanup-pods", *cli_args]))

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.usefixtures("clean_executor_loader")
    @pytest.mark.parametrize(
        "extra_conf",
        [
            pytest.param({("core", "executor"): "LocalExecutor;team_a=KubernetesExecutor"}, id="global"),
            pytest.param(
                {
                    ("core", "executor"): "KubernetesExecutor;team_a=KubernetesExecutor;team_b=LocalExecutor",
                    ("kubernetes_executor", "namespace"): "global-namespace",
                },
                id="team",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.cli.kubernetes_command._get_executor_kube_client", autospec=True
    )
    def test_cleanup_pods_team_ignores_scopes_without_kubernetes_executor(
        self, get_executor_kube_client, extra_conf
    ):
        # The other scope has no namespace set, so it has team_a's built-in default, but makes no pods.
        get_executor_kube_client.return_value = MagicMock(spec=kubernetes.client.CoreV1Api)
        kube_client = get_executor_kube_client.return_value
        kube_client.list_namespaced_pod.return_value = make_pod_list([])
        with conf_vars({("core", "multi_team"): "True", **extra_conf}):
            kubernetes_command.cleanup_pods(
                self.parser.parse_args(["kubernetes", "cleanup-pods", "--team", "team_a"])
            )
        kube_client.list_namespaced_pod.assert_called_once_with(
            namespace="default", limit=500, label_selector=self.label_selector
        )

    @mock.patch.object(kubernetes_command, "AIRFLOW_V_3_2_PLUS", False)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.cli.kubernetes_command.get_kube_client",
        autospec=True,
        side_effect=AssertionError("connected"),
    )
    def test_cleanup_pods_team_requires_airflow_3_2(self, get_kube_client):
        with pytest.raises(SystemExit, match=r"--team requires Airflow 3\.2\+"):
            kubernetes_command.cleanup_pods(
                self.parser.parse_args(["kubernetes", "cleanup-pods", "--team", "team_a"])
            )

    @pytest.mark.parametrize(
        ("pod_kwargs", "min_completed_minutes", "expect_deleted"),
        [
            pytest.param(
                {"phase": "Succeeded", "finished_at": NOW - timedelta(seconds=3)},
                1,
                False,
                id="succeeded-just-finished-kept",
            ),
            pytest.param(
                {"phase": "Succeeded", "finished_at": NOW - timedelta(minutes=5)},
                1,
                True,
                id="succeeded-old-enough-deleted",
            ),
            pytest.param(
                {"phase": "Succeeded", "finished_at": NOW - timedelta(seconds=3)},
                0,
                True,
                id="zero-disables-guard",
            ),
            pytest.param(
                {"phase": "Failed", "finished_at": NOW - timedelta(seconds=3)},
                1,
                False,
                id="failed-just-finished-kept",
            ),
            pytest.param(
                {"phase": "Failed", "init_finished_at": NOW - timedelta(seconds=3)},
                1,
                False,
                id="init-container-failed-just-finished-kept",
            ),
            pytest.param(
                {"phase": "Failed", "reason": "Evicted", "condition_time": NOW - timedelta(seconds=3)},
                1,
                False,
                id="evicted-before-containers-started-kept",
            ),
            pytest.param(
                {"phase": "Failed", "reason": "Evicted", "condition_time": NOW - timedelta(minutes=5)},
                1,
                True,
                id="evicted-old-enough-deleted",
            ),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    @mock.patch("airflow.providers.cncf.kubernetes.cli.kubernetes_command._delete_pod", autospec=True)
    @mock.patch(
        "kubernetes.client.CoreV1Api.list_namespaced_pod",
        new_callable=lambda: mock.Mock(
            spec=get_bound_method_spec(kubernetes.client.CoreV1Api, "list_namespaced_pod")
        ),
    )
    @mock.patch("kubernetes.config.load_incluster_config", autospec=True)
    def test_cleanup_pods_min_completed_minutes(
        self,
        load_incluster_config,
        list_namespaced_pod,
        delete_pod,
        pod_kwargs,
        min_completed_minutes,
        expect_deleted,
    ):
        pods = MagicMock(spec=k8s.V1PodList)
        pods.metadata = MagicMock(spec=k8s.V1ListMeta)
        pods.metadata._continue = None
        pods.items = [make_terminal_pod("run-o1sxc2on", **pod_kwargs)]
        list_namespaced_pod.return_value = pods
        kubernetes_command.cleanup_pods(
            self.parser.parse_args(
                [
                    "kubernetes",
                    "cleanup-pods",
                    "--namespace",
                    "awesome-namespace",
                    "--min-completed-minutes",
                    str(min_completed_minutes),
                ]
            )
        )
        if expect_deleted:
            assert_delete_pod_called_once(delete_pod, "run-o1sxc2on", "awesome-namespace")
        else:
            delete_pod.assert_not_called()


class TestGetPodCompletionTime:
    T1 = parse("2024-01-01T10:00:00Z")
    T2 = parse("2024-01-01T10:05:00Z")
    CREATED_AT = parse("2024-01-01T09:00:00Z")  # earlier than T1/T2

    def _pod(self, container_statuses=None, init_container_statuses=None, conditions=None):
        return k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="run-o1sxc2on", creation_timestamp=self.CREATED_AT),
            status=k8s.V1PodStatus(
                container_statuses=container_statuses,
                init_container_statuses=init_container_statuses,
                conditions=conditions,
            ),
        )

    def test_single_main_container(self):
        pod = self._pod(container_statuses=[make_terminated_status(self.T1)])
        assert kubernetes_command._get_pod_completion_time(pod) == self.T1

    def test_single_init_container_no_main(self):
        pod = self._pod(container_statuses=[], init_container_statuses=[make_terminated_status(self.T1)])
        assert kubernetes_command._get_pod_completion_time(pod) == self.T1

    def test_main_and_init_returns_max(self):
        pod = self._pod(
            container_statuses=[make_terminated_status(self.T1)],
            init_container_statuses=[make_terminated_status(self.T2)],
        )
        assert kubernetes_command._get_pod_completion_time(pod) == self.T2

    @pytest.mark.parametrize(
        "container_status",
        [
            pytest.param(make_container_status(state=None), id="no-state"),
            pytest.param(
                make_container_status(
                    k8s.V1ContainerState(waiting=k8s.V1ContainerStateWaiting(reason="ContainerCreating"))
                ),
                id="never-terminated",
            ),
            pytest.param(make_terminated_status(finished_at=None), id="terminated-without-finished-at"),
        ],
    )
    def test_falls_back_to_conditions(self, container_status):
        pod = self._pod(
            container_statuses=[container_status],
            conditions=[k8s.V1PodCondition(type="Ready", status="False", last_transition_time=self.T1)],
        )
        assert kubernetes_command._get_pod_completion_time(pod) == self.T1

    def test_no_containers_no_conditions_falls_back_to_creation_timestamp(self):
        pod = self._pod(container_statuses=[], init_container_statuses=[], conditions=[])
        assert kubernetes_command._get_pod_completion_time(pod) == self.CREATED_AT
