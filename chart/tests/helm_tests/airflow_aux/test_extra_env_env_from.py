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

import textwrap
from typing import Any

import jmespath
import pytest
import yaml
from chart_utils.helm_template_generator import HelmFailedError, prepare_k8s_lookup_dict, render_chart

RELEASE_NAME = "test-extra-env-env-from"

# Test Params: k8s object key and paths with expected env / envFrom
PARAMS = [
    (
        ("Job", f"{RELEASE_NAME}-create-user"),
        ("spec.template.spec.containers[0]",),
    ),
    (
        ("Job", f"{RELEASE_NAME}-run-airflow-migrations"),
        ("spec.template.spec.containers[0]",),
    ),
    (
        ("CronJob", f"{RELEASE_NAME}-database-cleanup"),
        ("spec.jobTemplate.spec.template.spec.containers[0]",),
    ),
    (
        ("Deployment", f"{RELEASE_NAME}-scheduler"),
        (
            "spec.template.spec.initContainers[0]",
            "spec.template.spec.containers[0]",
        ),
    ),
    (
        ("StatefulSet", f"{RELEASE_NAME}-worker"),
        (
            "spec.template.spec.initContainers[0]",
            "spec.template.spec.containers[0]",
        ),
    ),
    (
        ("StatefulSet", f"{RELEASE_NAME}-triggerer"),
        (
            "spec.template.spec.initContainers[0]",
            "spec.template.spec.containers[0]",
        ),
    ),
    (
        ("Deployment", f"{RELEASE_NAME}-flower"),
        ("spec.template.spec.containers[0]",),
    ),
]


class TestExtraEnvEnvFrom:
    """Tests extra env from."""

    k8s_objects: list[dict[str, Any]]
    k8s_objects_by_key: dict[tuple[str, str], dict[str, Any]]

    @classmethod
    def setup_class(cls) -> None:
        values_str = textwrap.dedent(
            """
            createUserJob:
              enabled: true
              defaultUser:
                username: admin
                password: admin
            databaseCleanup:
              enabled: true
              applyCustomEnv: true
            flower:
              enabled: true
            extraEnvFrom: |
              - secretRef:
                  name: '{{ .Release.Name }}-airflow-connections'
              - configMapRef:
                  name: '{{ .Release.Name }}-airflow-variables'
            extraEnv: |
              - name: PLATFORM
                value: FR
              - name: TEST
                valueFrom:
                  secretKeyRef:
                    name: '{{ .Release.Name }}-some-secret'
                    key: connection
            """
        )
        values = yaml.safe_load(values_str)
        cls.k8s_objects = render_chart(RELEASE_NAME, values=values)
        cls.k8s_objects_by_key = prepare_k8s_lookup_dict(cls.k8s_objects)

    @pytest.mark.parametrize(("k8s_obj_key", "env_paths"), PARAMS)
    def test_extra_env(self, k8s_obj_key, env_paths):
        expected_env_as_str = textwrap.dedent(
            f"""
            - name: PLATFORM
              value: FR
            - name: TEST
              valueFrom:
                secretKeyRef:
                  key: connection
                  name: {RELEASE_NAME}-some-secret
            """
        ).lstrip()
        k8s_object = self.k8s_objects_by_key[k8s_obj_key]
        for path in env_paths:
            env = jmespath.search(f"{path}.env", k8s_object)
            assert expected_env_as_str in yaml.dump(env)

    @pytest.mark.parametrize(("k8s_obj_key", "env_from_paths"), PARAMS)
    def test_extra_env_from(self, k8s_obj_key, env_from_paths):
        expected_env_from_as_str = textwrap.dedent(
            f"""
            - secretRef:
                name: {RELEASE_NAME}-airflow-connections
            - configMapRef:
                name: {RELEASE_NAME}-airflow-variables
            """
        ).lstrip()

        k8s_object = self.k8s_objects_by_key[k8s_obj_key]
        for path in env_from_paths:
            env_from = jmespath.search(f"{path}.envFrom", k8s_object)
            assert expected_env_from_as_str in yaml.dump(env_from)


class TestComponentEnv:
    COMPONENT_PARAMS = [
        ("apiServer", "api-server/api-server-deployment.yaml", "CeleryExecutor", "spec.template"),
        ("scheduler", "scheduler/scheduler-deployment.yaml", "CeleryExecutor", "spec.template"),
        ("triggerer", "triggerer/triggerer-deployment.yaml", "CeleryExecutor", "spec.template"),
        ("dagProcessor", "dag-processor/dag-processor-deployment.yaml", "CeleryExecutor", "spec.template"),
        ("flower", "flower/flower-deployment.yaml", "CeleryExecutor", "spec.template"),
        ("createUserJob", "jobs/create-user-job.yaml", "CeleryExecutor", "spec.template"),
        ("cleanup", "cleanup/cleanup-cronjob.yaml", "KubernetesExecutor", "spec.jobTemplate.spec.template"),
        (
            "databaseCleanup",
            "database-cleanup/database-cleanup-cronjob.yaml",
            "CeleryExecutor",
            "spec.jobTemplate.spec.template",
        ),
    ]

    @pytest.mark.parametrize(("component", "template", "executor", "pod_path"), COMPONENT_PARAMS)
    def test_component_env_pod_field_refs(self, component, template, executor, pod_path):
        env = [
            {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
            {"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
        ]

        docs = render_chart(
            values={
                "executor": executor,
                component: {"enabled": True, "env": env},
            },
            show_only=[f"templates/{template}"],
        )

        assert (
            jmespath.search(
                f"{pod_path}.spec.containers[0].env[?name == 'POD_NAME' || name == 'POD_NAMESPACE']", docs[0]
            )
            == env
        )

    @pytest.mark.parametrize(("component", "template", "executor", "pod_path"), COMPONENT_PARAMS)
    def test_component_env_pod_field_refs_with_api_version(self, component, template, executor, pod_path):
        env = [
            {
                "name": "POD_NAME",
                "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.name"}},
            },
            {
                "name": "POD_NAMESPACE",
                "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}},
            },
        ]
        docs = render_chart(
            values={
                "executor": executor,
                component: {"enabled": True, "env": env},
            },
            show_only=[f"templates/{template}"],
        )

        assert (
            jmespath.search(
                f"{pod_path}.spec.containers[0].env[?name == 'POD_NAME' || name == 'POD_NAMESPACE']", docs[0]
            )
            == env
        )

    @pytest.mark.parametrize(
        "component",
        [
            "apiServer",
            "scheduler",
            "triggerer",
            "dagProcessor",
            "flower",
            "createUserJob",
            "cleanup",
            "databaseCleanup",
        ],
    )
    @pytest.mark.parametrize(
        "value_from",
        [
            pytest.param({"resourceFieldRef": {"resource": "limits.cpu"}}, id="unsupported-resource-field"),
            pytest.param({"fieldRef": {"apiVersion": "v1"}}, id="missing-field-path"),
        ],
    )
    def test_component_env_rejects_invalid_selectors(self, component, value_from):
        values: dict[str, Any] = {component: {"env": [{"name": "INVALID_SELECTOR", "valueFrom": value_from}]}}

        with pytest.raises(HelmFailedError):
            render_chart(values=values, show_only=["templates/api-server/api-server-deployment.yaml"])

    @pytest.mark.parametrize("worker", ["celery", "kubernetes"])
    @pytest.mark.parametrize(
        "value_from",
        [
            pytest.param({"resourceFieldRef": {"resource": "limits.cpu"}}, id="unsupported-resource-field"),
            pytest.param({"fieldRef": {"apiVersion": "v1"}}, id="missing-field-path"),
        ],
    )
    def test_worker_env_rejects_invalid_selectors(self, worker, value_from):
        values = {"workers": {worker: {"env": [{"name": "INVALID_SELECTOR", "valueFrom": value_from}]}}}

        with pytest.raises(HelmFailedError):
            render_chart(values=values, show_only=["templates/api-server/api-server-deployment.yaml"])
