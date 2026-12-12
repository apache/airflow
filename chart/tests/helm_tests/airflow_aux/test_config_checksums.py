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

import pytest
import yaml
from chart_utils.helm_template_generator import render_chart

# jwtSecret is generated when not supplied, which would make any two renders differ for reasons
# unrelated to the configuration.
STABLE_VALUES = {
    "jwtSecret": "a-fixed-jwt-secret",
    "flower": {"enabled": True, "username": "flower", "password": "a-fixed-password"},
    "pgbouncer": {"enabled": True},
    "otelCollector": {"metricsEnabled": True},
}

CHECKSUM_BEARING_TEMPLATES = [
    "templates/api-server/api-server-deployment.yaml",
    "templates/scheduler/scheduler-deployment.yaml",
    "templates/workers/worker-deployment.yaml",
    "templates/triggerer/triggerer-deployment.yaml",
    "templates/dag-processor/dag-processor-deployment.yaml",
    "templates/statsd/statsd-deployment.yaml",
    "templates/flower/flower-deployment.yaml",
    "templates/pgbouncer/pgbouncer-deployment.yaml",
    "templates/otel-collector/otel-collector-deployment.yaml",
]


def _get_checksums(values, show_only):
    """Every checksum/* pod annotation rendered by the given templates."""
    checksums = {}
    for template in show_only:
        for doc in render_chart(values=values, show_only=[template]):
            annotations = doc["spec"]["template"]["metadata"].get("annotations", {})
            for key, value in annotations.items():
                if key.startswith("checksum/"):
                    checksums[f"{template}:{key}"] = value
    return checksums


class TestConfigChecksums:
    """The checksum/* annotations must track configuration, not the chart version."""

    def test_checksums_ignore_object_labels(self):
        before = _get_checksums(STABLE_VALUES, CHECKSUM_BEARING_TEMPLATES)
        assert {key.split(":")[0] for key in before} == set(CHECKSUM_BEARING_TEMPLATES)

        after = _get_checksums(
            {**STABLE_VALUES, "labels": {"probe": "xyz"}},
            CHECKSUM_BEARING_TEMPLATES,
        )

        assert before == after

    def test_pod_template_kerberos_keytab_checksum_ignores_object_labels(self):
        values = {
            **STABLE_VALUES,
            "executor": "KubernetesExecutor",
            "kerberos": {"enabled": True, "keytabBase64Content": "dGVzdGtleXRhYg=="},
            "workers": {"kubernetes": {"kerberosSidecar": {"enabled": True}}},
        }

        def get_keytab_checksum(chart_values):
            (configmap,) = render_chart(
                values=chart_values, show_only=["templates/configmaps/configmap.yaml"]
            )
            pod_template = yaml.safe_load(configmap["data"]["pod_template_file.yaml"])
            return pod_template["metadata"]["annotations"]["checksum/kerberos-keytab"]

        assert get_keytab_checksum(values) == get_keytab_checksum({**values, "labels": {"probe": "xyz"}})

    def test_airflow_config_checksum_tracks_a_config_change(self):
        template = ["templates/scheduler/scheduler-deployment.yaml"]
        before = _get_checksums(STABLE_VALUES, template)
        after = _get_checksums(
            {**STABLE_VALUES, "config": {"core": {"parallelism": 99}}},
            template,
        )

        key = "templates/scheduler/scheduler-deployment.yaml:checksum/airflow-config"
        assert before[key] != after[key]

    @pytest.mark.parametrize(
        ("values_key", "content_key", "checksum"),
        [
            ("extraConfigMaps", "data", "checksum/extra-configmaps"),
            ("extraSecrets", "stringData", "checksum/extra-secrets"),
        ],
    )
    def test_extra_resources_checksum_tracks_every_resource(self, values_key, content_key, checksum):
        template = ["templates/scheduler/scheduler-deployment.yaml"]

        def render(second_value):
            resources = {
                "first-resource": {content_key: "key: value"},
                "second-resource": {content_key: f"key: {second_value}"},
            }
            return _get_checksums({**STABLE_VALUES, values_key: resources}, template)

        key = f"templates/scheduler/scheduler-deployment.yaml:{checksum}"
        assert render("before")[key] != render("after")[key]
