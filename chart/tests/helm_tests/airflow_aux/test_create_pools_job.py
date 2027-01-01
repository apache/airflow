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

import jmespath
import pytest
from chart_utils.helm_template_generator import render_chart

CREATE_POOLS_TEMPLATES = [
    "templates/configmaps/configmap.yaml",
    "templates/jobs/create-pools-job.yaml",
    "templates/jobs/create-pools-job-serviceaccount.yaml",
]


class TestCreatePoolsJob:
    def test_should_not_render_by_default(self):
        docs = render_chart(show_only=CREATE_POOLS_TEMPLATES)

        assert [doc["kind"] for doc in docs] == ["ConfigMap"]
        assert "pools.json" not in docs[0]["data"]

    def test_should_render_configured_pools(self):
        pools = {
            "batch_pool": {
                "slots": 5,
                "description": "Batch workloads",
                "include_deferred": True,
            },
            "unlimited_pool": {"slots": -1, "description": None},
        }
        docs = render_chart(
            values={"createPoolsJob": {"enabled": True, "pools": pools}},
            show_only=CREATE_POOLS_TEMPLATES,
        )
        resources = {doc["kind"]: doc for doc in docs}
        job = resources["Job"]

        assert json.loads(resources["ConfigMap"]["data"]["pools.json"]) == pools
        assert jmespath.search("spec.template.spec.containers[0].args", job) == [
            "bash",
            "-c",
            'exec airflow pools import "/opt/airflow/pools.json"',
        ]
        assert {
            "name": "config",
            "mountPath": "/opt/airflow/pools.json",
            "subPath": "pools.json",
            "readOnly": True,
        } in jmespath.search("spec.template.spec.containers[0].volumeMounts", job)
        assert (
            jmespath.search("spec.template.spec.serviceAccountName", job)
            == resources["ServiceAccount"]["metadata"]["name"]
        )
        assert resources["ServiceAccount"]["automountServiceAccountToken"] is False

    @pytest.mark.parametrize(
        ("use_helm_hooks", "expected_hooks"),
        [
            (True, "post-install,post-upgrade"),
            (False, None),
        ],
    )
    def test_should_configure_helm_hooks(self, use_helm_hooks, expected_hooks):
        docs = render_chart(
            values={"createPoolsJob": {"enabled": True, "useHelmHooks": use_helm_hooks}},
            show_only=["templates/jobs/create-pools-job.yaml"],
        )

        assert jmespath.search('metadata.annotations."helm.sh/hook"', docs[0]) == expected_hooks

    def test_should_apply_job_configuration(self):
        docs = render_chart(
            values={
                "createPoolsJob": {
                    "enabled": True,
                    "annotations": {"pod": "annotation"},
                    "affinity": {"podAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": []}},
                    "jobAnnotations": {"job": "annotation"},
                    "labels": {"pool-job": "true"},
                    "nodeSelector": {"disk": "ssd"},
                    "priorityClassName": "high-priority",
                    "resources": {"requests": {"cpu": "100m"}},
                    "securityContexts": {
                        "pod": {"runAsUser": 8000},
                        "container": {"allowPrivilegeEscalation": False},
                    },
                    "tolerations": [{"key": "jobs", "operator": "Exists"}],
                    "topologySpreadConstraints": [
                        {
                            "maxSkew": 1,
                            "topologyKey": "topology.kubernetes.io/zone",
                            "whenUnsatisfiable": "ScheduleAnyway",
                            "labelSelector": {"matchLabels": {"component": "create-pools-job"}},
                        }
                    ],
                }
            },
            show_only=["templates/jobs/create-pools-job.yaml"],
        )
        job = docs[0]

        assert jmespath.search("metadata.annotations.job", job) == "annotation"
        assert jmespath.search("spec.template.metadata.annotations.pod", job) == "annotation"
        assert jmespath.search('spec.template.metadata.labels."pool-job"', job) == "true"
        assert jmespath.search("spec.template.spec.nodeSelector.disk", job) == "ssd"
        assert jmespath.search("spec.template.spec.affinity.podAffinity", job) == {
            "preferredDuringSchedulingIgnoredDuringExecution": []
        }
        assert jmespath.search("spec.template.spec.priorityClassName", job) == "high-priority"
        assert jmespath.search("spec.template.spec.securityContext.runAsUser", job) == 8000
        assert (
            jmespath.search("spec.template.spec.containers[0].securityContext.allowPrivilegeEscalation", job)
            is False
        )
        assert jmespath.search("spec.template.spec.containers[0].resources.requests.cpu", job) == "100m"
        assert jmespath.search("spec.template.spec.tolerations[0].key", job) == "jobs"
        assert jmespath.search("spec.template.spec.topologySpreadConstraints[0].maxSkew", job) == 1

    @pytest.mark.parametrize("restart_policy", ["OnFailure", "Never"])
    def test_should_configure_restart_policy(self, restart_policy):
        docs = render_chart(
            values={"createPoolsJob": {"enabled": True, "restartPolicy": restart_policy}},
            show_only=["templates/jobs/create-pools-job.yaml"],
        )

        assert jmespath.search("spec.template.spec.restartPolicy", docs[0]) == restart_policy

    @pytest.mark.parametrize("ttl", [300, 0, None])
    def test_should_configure_job_ttl(self, ttl):
        docs = render_chart(
            values={"createPoolsJob": {"enabled": True, "ttlSecondsAfterFinished": ttl}},
            show_only=["templates/jobs/create-pools-job.yaml"],
        )

        assert jmespath.search("spec.ttlSecondsAfterFinished", docs[0]) == ttl

    def test_should_apply_only_job_env_when_custom_env_is_disabled(self):
        docs = render_chart(
            values={
                "env": [{"name": "GLOBAL_ENV", "value": "global"}],
                "createPoolsJob": {
                    "enabled": True,
                    "applyCustomEnv": False,
                    "env": [{"name": "JOB_ENV", "value": "job"}],
                },
            },
            show_only=["templates/jobs/create-pools-job.yaml"],
        )
        env = jmespath.search("spec.template.spec.containers[0].env", docs[0])

        assert {item["name"] for item in env}.isdisjoint({"GLOBAL_ENV"})
        assert {"name": "JOB_ENV", "value": "job"} in env

    def test_should_use_global_scheduler_name(self):
        docs = render_chart(
            values={"schedulerName": "custom-scheduler", "createPoolsJob": {"enabled": True}},
            show_only=["templates/jobs/create-pools-job.yaml"],
        )

        assert jmespath.search("spec.template.spec.schedulerName", docs[0]) == "custom-scheduler"


class TestCreatePoolsJobServiceAccount:
    def test_should_allow_service_account_token_mount(self):
        docs = render_chart(
            values={
                "createPoolsJob": {
                    "enabled": True,
                    "serviceAccount": {"automountServiceAccountToken": True},
                }
            },
            show_only=["templates/jobs/create-pools-job-serviceaccount.yaml"],
        )

        assert docs[0]["automountServiceAccountToken"] is True

    def test_should_use_custom_service_account(self):
        docs = render_chart(
            values={
                "createPoolsJob": {
                    "enabled": True,
                    "serviceAccount": {"create": False, "name": "pool-manager"},
                }
            },
            show_only=CREATE_POOLS_TEMPLATES,
        )

        assert all(doc["kind"] != "ServiceAccount" for doc in docs)
        job = next(doc for doc in docs if doc["kind"] == "Job")
        assert jmespath.search("spec.template.spec.serviceAccountName", job) == "pool-manager"

    def test_should_add_service_account_annotations(self):
        docs = render_chart(
            values={
                "createPoolsJob": {
                    "enabled": True,
                    "serviceAccount": {"annotations": {"release": "{{ .Release.Name }}"}},
                }
            },
            show_only=["templates/jobs/create-pools-job-serviceaccount.yaml"],
        )

        assert jmespath.search("metadata.annotations.release", docs[0]) == "release-name"


def test_should_add_create_pools_job_to_scc_role_binding():
    docs = render_chart(
        name="prod",
        namespace="airflow",
        values={
            "createPoolsJob": {"enabled": True},
            "rbac": {"create": True, "createSCCRoleBinding": True},
        },
        show_only=["templates/rbac/security-context-constraint-rolebinding.yaml"],
    )

    assert jmespath.search("subjects[?name=='prod-airflow-create-pools-job'] | [0]", docs[0]) == {
        "kind": "ServiceAccount",
        "name": "prod-airflow-create-pools-job",
        "namespace": "airflow",
    }
