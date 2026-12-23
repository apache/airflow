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

import jmespath
import pytest
from chart_utils.helm_template_generator import render_chart


def _build_bundles(name):
    return [{"name": name, "classpath": "a.B", "kwargs": {}}]


class TestSCCActivation:
    """Tests SCCs."""

    @pytest.mark.parametrize(
        "executor",
        ["LocalExecutor", "CeleryExecutor", "KubernetesExecutor", "CeleryExecutor,KubernetesExecutor"],
    )
    def test_should_render(self, executor):
        docs = render_chart(
            values={"rbac": {"create": True, "createSCCRoleBinding": True}, "executor": executor},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert len(docs) == 1

    @pytest.mark.parametrize(("create", "role_binding"), [(True, False), (False, True), (False, False)])
    @pytest.mark.parametrize(
        "executor",
        ["LocalExecutor", "CeleryExecutor", "KubernetesExecutor", "CeleryExecutor,KubernetesExecutor"],
    )
    def test_should_not_render(self, create, role_binding, executor):
        docs = render_chart(
            values={"rbac": {"create": create, "createSCCRoleBinding": role_binding}, "executor": executor},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert len(docs) == 0

    def test_multi_namespace_mode_disabled(self):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={"rbac": {"create": True, "createSCCRoleBinding": True}, "multiNamespaceMode": False},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "RoleBinding"

        metadata = jmespath.search("metadata", docs[0])
        assert metadata["namespace"] == "airflow"
        assert metadata["name"] == "prod-scc-rolebinding"
        assert "namespace" not in metadata["labels"]

    def test_multi_namespace_mode_enabled(self):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={"rbac": {"create": True, "createSCCRoleBinding": True}, "multiNamespaceMode": True},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "ClusterRoleBinding"

        metadata = jmespath.search("metadata", docs[0])
        assert "namespace" not in metadata
        assert metadata["name"] == "airflow-prod-scc-rolebinding"
        assert metadata["labels"]["namespace"] == "airflow"

    def test_role_ref_default(self):
        docs = render_chart(
            values={"rbac": {"create": True, "createSCCRoleBinding": True}},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("roleRef", docs[0]) == {
            "apiGroup": "rbac.authorization.k8s.io",
            "kind": "ClusterRole",
            "name": "system:openshift:scc:anyuid",
        }

    def test_no_role_bindings(self):
        docs = render_chart(
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": "LocalExecutor",
                "cleanup": {"enabled": False},
                "databaseCleanup": {"enabled": False},
                "flower": {"enabled": False},
                "dagProcessor": {"enabled": False},
                "apiServer": {"enabled": False},
                "scheduler": {"enabled": False},
                "statsd": {"enabled": False},
                "triggerer": {"enabled": False},
                "redis": {"enabled": False},
                "migrateDatabaseJob": {"enabled": False},
                "createUserJob": {"enabled": False},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects", docs[0]) is None

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "LocalExecutor,CeleryExecutor",
        ],
    )
    def test_worker_role_binding_should_exists(self, executor):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={"rbac": {"create": True, "createSCCRoleBinding": True}, "executor": executor},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-worker",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize(
        "executor",
        [
            "LocalExecutor",
            "KubernetesExecutor",
            "LocalExecutor,KubernetesExecutor",
        ],
    )
    def test_worker_role_binding_should_not_exists(self, executor):
        docs = render_chart(
            name="prod",
            values={"rbac": {"create": True, "createSCCRoleBinding": True}, "executor": executor},
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker']", docs[0]) == []

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "CeleryExecutor,KubernetesExecutor",
            "LocalExecutor,CeleryExecutor,KubernetesExecutor",
        ],
    )
    @pytest.mark.parametrize("create", [False, True, None])
    def test_worker_role_binding_should_exists_with_kubernetes(self, executor, create):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"kubernetes": {"serviceAccount": {"create": create}}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-worker",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize(
        "executor", ["KubernetesExecutor", "LocalExecutor", "LocalExecutor,KubernetesExecutor"]
    )
    @pytest.mark.parametrize("create", [False, True])
    def test_worker_role_binding_should_not_exists_with_kubernetes(self, executor, create):
        docs = render_chart(
            name="prod",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"kubernetes": {"serviceAccount": {"create": create}}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker']", docs[0]) == []

    @pytest.mark.parametrize(
        "executor",
        [
            "KubernetesExecutor",
            "CeleryExecutor,KubernetesExecutor",
            "LocalExecutor,CeleryExecutor,KubernetesExecutor",
        ],
    )
    @pytest.mark.parametrize(
        "service_account_values",
        [
            {"create": True},
            {"name": "prod-airflow-worker-kubernetes"},
            {"create": False, "name": "prod-airflow-worker-kubernetes"},
        ],
    )
    def test_worker_kubernetes_role_binding_should_exists(self, executor, service_account_values):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"kubernetes": {"serviceAccount": service_account_values}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker-kubernetes'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-worker-kubernetes",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize("executor", ["LocalExecutor", "CeleryExecutor", "KubernetesExecutor"])
    @pytest.mark.parametrize(
        "service_account_values",
        [{"create": False}, {"create": False, "name": None}],
    )
    def test_worker_kubernetes_role_binding_should_not_exists(self, executor, service_account_values):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"kubernetes": {"serviceAccount": service_account_values}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker-kubernetes']", docs[0]) == []

    @pytest.mark.parametrize("executor", ["LocalExecutor", "CeleryExecutor"])
    def test_worker_kubernetes_role_binding_should_not_exists_default(self, executor):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "allowJobLaunching": True,
                "executor": executor,
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker-kubernetes']", docs[0]) == []

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "CeleryExecutor,KubernetesExecutor",
            "LocalExecutor,CeleryExecutor,KubernetesExecutor",
        ],
    )
    def test_worker_role_binding_should_exists_with_celery(self, executor):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"celery": {"serviceAccount": {"create": True}}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-worker",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize("executor", ["CeleryExecutor", "LocalExecutor", "LocalExecutor,CeleryExecutor"])
    def test_worker_celery_role_binding_should_not_exists(self, executor):
        docs = render_chart(
            name="prod",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"celery": {"serviceAccount": {"create": False}}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker']", docs[0]) == []

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "CeleryExecutor,KubernetesExecutor",
            "LocalExecutor,CeleryExecutor,KubernetesExecutor",
        ],
    )
    @pytest.mark.parametrize(
        "service_account_values",
        [
            {"create": True},
            {"name": "prod-airflow-worker"},
            {"create": False, "name": "prod-airflow-worker"},
        ],
    )
    def test_worker_celery_role_binding_should_exists(self, executor, service_account_values):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "workers": {"celery": {"serviceAccount": service_account_values}},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-worker'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-worker",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize("executor", ["CeleryExecutor", "LocalExecutor,CeleryExecutor"])
    def test_flower_role_binding_should_exists(self, executor):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "flower": {"enabled": True},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-flower'] | [0]", docs[0]) == {
            "kind": "ServiceAccount",
            "name": "prod-airflow-flower",
            "namespace": "airflow",
        }

    @pytest.mark.parametrize(
        ("executor", "enabled"),
        [
            ("LocalExecutor", True),
            ("LocalExecutor", False),
            ("KubernetesExecutor", True),
            ("KubernetesExecutor", False),
            ("CeleryExecutor", False),
        ],
    )
    def test_flower_role_binding_should_not_exists(self, executor, enabled):
        docs = render_chart(
            name="prod",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "flower": {"enabled": enabled},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[?name=='prod-airflow-flower']", docs[0]) == []

    @pytest.mark.parametrize(
        "executor",
        [
            "LocalExecutor",
            "KubernetesExecutor",
            "CeleryExecutor",
            "KubernetesExecutor,LocalExecutor,CeleryExecutor",
        ],
    )
    def test_only_enable_components_role_binding_should_exists(self, executor):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": executor,
                "scheduler": {"enabled": True},
                "apiServer": {"enabled": True},
                "statsd": {"enabled": True},
                "redis": {"enabled": True},
                "triggerer": {"enabled": True},
                "migrateDatabaseJob": {"enabled": True},
                "createUserJob": {"enabled": True, "defaultUser": {"username": "admin", "password": "admin"}},
                "cleanup": {"enabled": True},
                "databaseCleanup": {"enabled": True},
                "dagProcessor": {"enabled": True},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        subjects = jmespath.search("subjects", docs[0])
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-scheduler",
            "namespace": "airflow",
        } in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-api-server",
            "namespace": "airflow",
        } in subjects
        assert {"kind": "ServiceAccount", "name": "prod-airflow-statsd", "namespace": "airflow"} in subjects
        assert {"kind": "ServiceAccount", "name": "prod-airflow-redis", "namespace": "airflow"} in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-triggerer",
            "namespace": "airflow",
        } in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-migrate-database-job",
            "namespace": "airflow",
        } in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-create-user-job",
            "namespace": "airflow",
        } in subjects
        assert {"kind": "ServiceAccount", "name": "prod-airflow-cleanup", "namespace": "airflow"} in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-database-cleanup",
            "namespace": "airflow",
        } in subjects
        assert {
            "kind": "ServiceAccount",
            "name": "prod-airflow-dag-processor",
            "namespace": "airflow",
        } in subjects

    @pytest.mark.parametrize(
        ("dag_processor", "expected"),
        [
            ({}, ["prod-airflow-dag-processor"]),
            (
                {"enableDefault": False, "sets": [{"name": "one", "serviceAccount": {"name": "team-a"}}]},
                ["team-a"],
            ),
            (
                {"sets": [{"name": "one", "serviceAccount": {"name": "team-a"}}]},
                ["team-a"],
            ),
            (
                {
                    "enableDefault": True,
                    "sets": [
                        {
                            "name": "one",
                            "dagBundleConfigList": _build_bundles("one"),
                            "serviceAccount": {"name": "team-a"},
                        }
                    ],
                },
                ["prod-airflow-dag-processor", "team-a"],
            ),
            (
                {
                    "enableDefault": True,
                    "sets": [
                        {
                            "name": "one",
                            "dagBundleConfigList": _build_bundles("one"),
                            "serviceAccount": {"create": False, "name": "team-a"},
                        }
                    ],
                },
                ["prod-airflow-dag-processor", "team-a"],
            ),
            (
                {
                    "enableDefault": False,
                    "sets": [
                        {
                            "name": "one",
                            "dagBundleConfigList": _build_bundles("one"),
                            "serviceAccount": {"name": "team-a"},
                        },
                        {
                            "name": "two",
                            "dagBundleConfigList": _build_bundles("two"),
                            "serviceAccount": {"name": "team-a"},
                        },
                        {"name": "three", "dagBundleConfigList": _build_bundles("three")},
                    ],
                },
                ["team-a", "prod-airflow-dag-processor"],
            ),
        ],
    )
    def test_dag_processor_sets_service_accounts_are_bound_once(self, dag_processor, expected):
        docs = render_chart(
            name="prod",
            namespace="airflow",
            values={
                "rbac": {"create": True, "createSCCRoleBinding": True},
                "executor": "LocalExecutor",
                "triggerer": {"enabled": False},
                "scheduler": {"enabled": False},
                "apiServer": {"enabled": False},
                "statsd": {"enabled": False},
                "redis": {"enabled": False},
                "flower": {"enabled": False},
                "cleanup": {"enabled": False},
                "databaseCleanup": {"enabled": False},
                "migrateDatabaseJob": {"enabled": False},
                "createUserJob": {"enabled": False},
                "dagProcessor": {"enabled": True, **dag_processor},
            },
            show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
        )

        assert jmespath.search("subjects[*].name", docs[0]) == expected
