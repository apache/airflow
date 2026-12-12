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

COMPONENTS = [
    ("apiServer", "templates/api-server/api-server-deployment.yaml", "api-server"),
    ("scheduler", "templates/scheduler/scheduler-deployment.yaml", "scheduler"),
    ("dagProcessor", "templates/dag-processor/dag-processor-deployment.yaml", "dag-processor"),
    ("triggerer", "templates/triggerer/triggerer-deployment.yaml", "triggerer"),
]


class TestComponentImages:
    """Tests the per-component image overrides of the Airflow control plane components."""

    @pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
    @pytest.mark.parametrize(
        ("image", "expected"),
        [
            (None, ["global-repo@sha256:global", "IfNotPresent"]),
            ({"repository": "component-repo"}, ["component-repo:global-tag", "IfNotPresent"]),
            ({"tag": "component-tag"}, ["global-repo:component-tag", "IfNotPresent"]),
            ({"digest": "sha256:component"}, ["global-repo@sha256:component", "IfNotPresent"]),
            ({"pullPolicy": "Never"}, ["global-repo@sha256:global", "Never"]),
            (
                {
                    "repository": "component-repo",
                    "tag": "component-tag",
                    "digest": "sha256:component",
                    "pullPolicy": "Always",
                },
                ["component-repo@sha256:component", "Always"],
            ),
        ],
    )
    def test_component_image(self, values_key, template, container_name, image, expected):
        docs = render_chart(
            values={
                "images": {
                    "airflow": {"repository": "global-repo", "tag": "global-tag", "digest": "sha256:global"}
                },
                values_key: {"image": image},
            },
            show_only=[template],
        )

        assert (
            jmespath.search(
                f"spec.template.spec.containers[?name=='{container_name}'] | [0].[image, imagePullPolicy]",
                docs[0],
            )
            == expected
        )

    @pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
    @pytest.mark.parametrize(
        ("image", "expected"),
        [
            ({}, "default-repo@sha256:default"),
            ({"repository": "component-repo"}, "component-repo:default-tag"),
            ({"tag": "component-tag"}, "default-repo:component-tag"),
            ({"digest": "sha256:component"}, "default-repo@sha256:component"),
        ],
    )
    def test_component_image_falls_back_to_chart_defaults(
        self, values_key, template, container_name, image, expected
    ):
        docs = render_chart(
            values={
                "defaultAirflowRepository": "default-repo",
                "defaultAirflowTag": "default-tag",
                "defaultAirflowDigest": "sha256:default",
                values_key: {"image": image},
            },
            show_only=[template],
        )

        assert (
            jmespath.search(f"spec.template.spec.containers[?name=='{container_name}'] | [0].image", docs[0])
            == expected
        )

    @pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
    def test_component_image_only_applies_to_the_component_container(
        self, values_key, template, container_name
    ):
        docs = render_chart(
            values={
                "images": {"airflow": {"repository": "global-repo", "tag": "global-tag"}},
                values_key: {"image": {"repository": "component-repo", "pullPolicy": "Always"}},
            },
            show_only=[template],
        )

        containers = jmespath.search("spec.template.spec.[initContainers, containers][]", docs[0])
        images = {
            container["name"]: (container["image"], container["imagePullPolicy"]) for container in containers
        }
        assert images.pop(container_name) == ("component-repo:global-tag", "Always")
        assert set(images.values()) == {("global-repo:global-tag", "IfNotPresent")}
