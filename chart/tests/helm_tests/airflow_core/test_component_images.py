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


def _main_container_image(docs, container_name):
    containers = jmespath.search("spec.template.spec.containers", docs[0])
    main = next(container for container in containers if container["name"] == container_name)

    return main["image"]


def _sidecar_images(docs, container_name):
    containers = jmespath.search("spec.template.spec.containers", docs[0])

    return [container["image"] for container in containers if container["name"] != container_name]


@pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
def test_component_image_defaults_to_the_global_airflow_image(values_key, template, container_name):
    docs = render_chart(
        values={"images": {"airflow": {"repository": "global/repo", "tag": "global-tag"}}},
        show_only=[template],
    )

    assert _main_container_image(docs, container_name) == "global/repo:global-tag"


@pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
def test_component_image_override_leaves_sidecars_on_the_global_image(values_key, template, container_name):
    docs = render_chart(
        values={
            "images": {"airflow": {"repository": "global/repo", "tag": "global-tag"}},
            values_key: {"image": {"repository": "component/repo", "tag": "component-tag"}},
        },
        show_only=[template],
    )

    assert _main_container_image(docs, container_name) == "component/repo:component-tag"
    for sidecar_image in _sidecar_images(docs, container_name):
        assert sidecar_image == "global/repo:global-tag"


@pytest.mark.parametrize(("values_key", "template", "container_name"), COMPONENTS)
def test_component_image_digest_is_not_inherited_from_the_global_image(values_key, template, container_name):
    docs = render_chart(
        values={
            "images": {"airflow": {"repository": "global/repo", "tag": "global-tag", "digest": "sha256:global"}},
            values_key: {"image": {"tag": "component-tag"}},
        },
        show_only=[template],
    )

    # The repository falls back to the global one, but the global digest must not pin the component.
    assert _main_container_image(docs, container_name) == "global/repo:component-tag"
