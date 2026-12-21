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

TEMPLATED_SERVICE_ACCOUNT_NAME = "{{ .Release.Name }}-sa"

SERVICE_ACCOUNT_NAMES = [
    pytest.param("airflow", {}, "airflow", id="plain"),
    pytest.param("airflow-ml", {}, "airflow-ml", id="plain-with-suffix"),
    pytest.param("airflow-{{ .Values.team }}", {"team": "ml"}, "airflow-ml", id="templated-team"),
]


def _replace_service_account_name(value, service_account_name):
    if isinstance(value, dict):
        return {key: _replace_service_account_name(item, service_account_name) for key, item in value.items()}
    if isinstance(value, list):
        return [_replace_service_account_name(item, service_account_name) for item in value]
    if value == TEMPLATED_SERVICE_ACCOUNT_NAME:
        return service_account_name
    return value


class TestServiceAccountNameTemplating:
    @pytest.mark.parametrize(
        ("service_account_name", "extra_values", "rendered_service_account_name"),
        SERVICE_ACCOUNT_NAMES,
    )
    @pytest.mark.parametrize(
        ("values", "service_account_template"),
        [
            (
                {"apiServer": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/api-server/api-server-serviceaccount.yaml",
            ),
            (
                {"scheduler": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/scheduler/scheduler-serviceaccount.yaml",
            ),
            (
                {"triggerer": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/triggerer/triggerer-serviceaccount.yaml",
            ),
            (
                {"dagProcessor": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/dag-processor/dag-processor-serviceaccount.yaml",
            ),
            (
                {"createUserJob": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/jobs/create-user-job-serviceaccount.yaml",
            ),
            (
                {"migrateDatabaseJob": {"serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/jobs/migrate-database-job-serviceaccount.yaml",
            ),
            (
                {
                    "executor": "CeleryExecutor",
                    "workers": {
                        "celery": {"serviceAccount": {"create": True, "name": TEMPLATED_SERVICE_ACCOUNT_NAME}}
                    },
                },
                "templates/workers/worker-serviceaccount.yaml",
            ),
            (
                {
                    "executor": "KubernetesExecutor",
                    "workers": {
                        "kubernetes": {
                            "serviceAccount": {"create": True, "name": TEMPLATED_SERVICE_ACCOUNT_NAME}
                        }
                    },
                },
                "templates/workers/worker-kubernetes-serviceaccount.yaml",
            ),
            (
                {
                    "executor": "CeleryExecutor",
                    "flower": {"enabled": True, "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}},
                },
                "templates/flower/flower-serviceaccount.yaml",
            ),
            (
                {"statsd": {"enabled": True, "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/statsd/statsd-serviceaccount.yaml",
            ),
            (
                {
                    "executor": "CeleryExecutor",
                    "redis": {"enabled": True, "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}},
                },
                "templates/redis/redis-serviceaccount.yaml",
            ),
            (
                {"pgbouncer": {"enabled": True, "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}}},
                "templates/pgbouncer/pgbouncer-serviceaccount.yaml",
            ),
            (
                {
                    "otelCollector": {
                        "tracesEnabled": True,
                        "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME},
                    }
                },
                "templates/otel-collector/otel-collector-serviceaccount.yaml",
            ),
            (
                {
                    "executor": "KubernetesExecutor",
                    "cleanup": {"enabled": True, "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME}},
                },
                "templates/cleanup/cleanup-serviceaccount.yaml",
            ),
            (
                {
                    "databaseCleanup": {
                        "enabled": True,
                        "serviceAccount": {"name": TEMPLATED_SERVICE_ACCOUNT_NAME},
                    }
                },
                "templates/database-cleanup/database-cleanup-serviceaccount.yaml",
            ),
        ],
    )
    def test_tpl_rendered_service_account_name(
        self,
        values,
        service_account_template,
        service_account_name,
        extra_values,
        rendered_service_account_name,
    ):
        docs = render_chart(
            values={
                **_replace_service_account_name(values, service_account_name),
                **extra_values,
            },
            show_only=[service_account_template],
        )

        assert len(docs) == 1
        assert docs[0]["metadata"]["name"] == rendered_service_account_name

    @pytest.mark.parametrize(
        ("service_account_name", "extra_values", "rendered_service_account_name"),
        SERVICE_ACCOUNT_NAMES,
    )
    def test_tpl_rendered_external_service_account_name(
        self, service_account_name, extra_values, rendered_service_account_name
    ):
        docs = render_chart(
            values={
                **extra_values,
                "scheduler": {
                    "serviceAccount": {"create": False, "name": service_account_name},
                },
            },
            show_only=["templates/scheduler/scheduler-deployment.yaml"],
        )

        assert len(docs) == 1
        assert (
            jmespath.search("spec.template.spec.serviceAccountName", docs[0]) == rendered_service_account_name
        )
