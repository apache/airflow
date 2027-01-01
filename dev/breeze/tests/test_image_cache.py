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

import re
from pathlib import Path
from unittest import mock

import pytest
import yaml

from airflow_breeze.params.build_ci_params import BuildCiParams
from airflow_breeze.utils.docker_command_utils import prepare_docker_build_cache_command
from airflow_breeze.utils.image_cache import IMAGE_CACHE_KEY_INPUTS, compute_image_cache_key
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH


def make_tree(root: Path) -> Path:
    for input_path in IMAGE_CACHE_KEY_INPUTS:
        path = root / input_path
        if input_path == "scripts/docker":
            path.mkdir(parents=True)
            (path / "install_os_dependencies.sh").write_text("apt-get install gdb\n")
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"{input_path}\n")
    (root / "pyproject.toml").write_text("dependencies = []\n")
    return root


@pytest.mark.parametrize(
    ("changed_file", "key_changes"),
    [
        pytest.param("Dockerfile.ci", True, id="dockerfile"),
        pytest.param("scripts/docker/install_os_dependencies.sh", True, id="script"),
        pytest.param("scripts/docker/new_script.sh", True, id="new-script"),
        pytest.param(
            "dev/breeze/src/airflow_breeze/files/hardened_os_deps_image_digests.json", True, id="pins"
        ),
        pytest.param("pyproject.toml", False, id="dependencies"),
        pytest.param("scripts/docker/__pycache__/x.pyc", False, id="pycache"),
    ],
)
def test_cache_key_follows_the_lower_layer_inputs_only(tmp_path, changed_file, key_changes):
    before = compute_image_cache_key(make_tree(tmp_path / "before"))
    after_root = make_tree(tmp_path / "after")
    changed = after_root / changed_file
    changed.parent.mkdir(parents=True, exist_ok=True)
    changed.write_text("changed\n")
    assert (compute_image_cache_key(after_root) != before) is key_changes


def test_builds_read_the_keyed_cache_before_the_plain_one():
    params = BuildCiParams(docker_cache="registry")
    cache_from = [flag for flag in params.common_docker_build_flags if flag.startswith("--cache-from=")]
    keyed = params.get_keyed_cache(params.platform)
    assert re.fullmatch(rf"{re.escape(params.get_cache(params.platform))}-[0-9a-f]{{12}}", keyed)
    assert cache_from == [f"--cache-from={keyed}", f"--cache-from={params.get_cache(params.platform)}"]


@mock.patch(
    "airflow_breeze.utils.docker_command_utils.get_and_use_docker_context",
    autospec=True,
    return_value="default",
)
def test_cache_builds_write_the_keyed_and_the_plain_cache(_):
    params = BuildCiParams(docker_cache="registry", builder="default")
    command = prepare_docker_build_cache_command(params)
    assert [flag for flag in command if flag.startswith("--cache-to=")] == [
        f"--cache-to=type=registry,ref={params.get_keyed_cache(params.platform)},mode=max",
        f"--cache-to=type=registry,ref={params.get_cache(params.platform)},mode=max",
    ]


def test_refresh_workflow_watches_the_cache_key_inputs():
    workflow = yaml.safe_load(
        (AIRFLOW_ROOT_PATH / ".github" / "workflows" / "refresh-image-registry-cache.yml").read_text()
    )
    step = next(s for s in workflow["jobs"]["build-info"]["steps"] if s.get("id") == "image-inputs")
    paths = re.search(r'git diff --quiet "\$\{BEFORE\}" HEAD -- (.*?); then', step["run"], re.DOTALL)
    assert paths
    assert sorted(paths.group(1).replace("\\", " ").split()) == sorted(IMAGE_CACHE_KEY_INPUTS)
