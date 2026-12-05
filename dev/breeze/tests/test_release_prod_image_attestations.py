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
import re
from subprocess import CompletedProcess
from unittest import mock

import pytest
from click.testing import CliRunner

from airflow_breeze.commands.release_management_commands import merge_prod_images, release_prod_images
from airflow_breeze.global_constants import (
    ALL_PYTHON_VERSION_TO_PATCHLEVEL_VERSION,
    HARDENED_OS_DEPS_IMAGE_DIGESTS,
    HARDENED_PYTHON_IMAGE_DIGESTS,
    OS_DEPS_IMAGE_TYPES,
)
from airflow_breeze.utils.os_deps_images import (
    compute_os_deps_image_inputs_hash,
    get_os_deps_image_build_args,
)
from airflow_breeze.utils.shared_options import set_dry_run

PATCH_PREFIX = "airflow_breeze.commands.release_management_commands"
PYTHON_TAG = f"{ALL_PYTHON_VERSION_TO_PATCHLEVEL_VERSION['3.12']}-debian13-dev"
PYTHON_DIGEST = "sha256:" + "12" * 32
RUNTIME_DIGEST = "sha256:" + "e1" * 32
MIRROR = "ghcr.io/apache/airflow/base/python"
OS_DEPS = "ghcr.io/apache/airflow/base/os-deps"
RUNTIME_IMAGE_TYPE = next(image_type for image_type in OS_DEPS_IMAGE_TYPES if image_type.name == "runtime")
RUNTIME_PIN = {
    "digest": RUNTIME_DIGEST,
    "inputs_hash": compute_os_deps_image_inputs_hash(
        RUNTIME_IMAGE_TYPE, get_os_deps_image_build_args(RUNTIME_IMAGE_TYPE, PYTHON_TAG, "")
    ),
}


def _flag_values(command: list[str], flag: str) -> list[str]:
    return [command[i + 1] for i, arg in enumerate(command) if arg == flag]


@pytest.mark.parametrize(
    ("os_deps_pins", "base_name", "base_digest"),
    [
        pytest.param(
            {f"runtime-{PYTHON_TAG}": RUNTIME_PIN},
            f"{OS_DEPS}:runtime-{PYTHON_TAG}",
            RUNTIME_DIGEST,
            id="pinned-os-deps-image",
        ),
        pytest.param({}, f"{MIRROR}:{PYTHON_TAG}", PYTHON_DIGEST, id="python-base-image"),
    ],
)
@mock.patch.dict(HARDENED_PYTHON_IMAGE_DIGESTS, {PYTHON_TAG: PYTHON_DIGEST}, clear=True)
@mock.patch(f"{PATCH_PREFIX}.perform_environment_checks", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_remote_ghcr_io_commands", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_airflow_cache_builder_configured", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_docker_buildx_plugin", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.run_command", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.console_print", autospec=True)
def test_release_prod_images_attach_sbom_provenance_and_base_image(
    mock_console_print,
    mock_run_command,
    mock_buildx,
    mock_builder,
    mock_ghcr,
    mock_environment,
    os_deps_pins,
    base_name,
    base_digest,
    tmp_path,
):
    with mock.patch.dict(HARDENED_OS_DEPS_IMAGE_DIGESTS, os_deps_pins, clear=True):
        result = CliRunner().invoke(
            release_prod_images,
            [
                *("--airflow-version", "3.2.0", "--python", "3.12", "--platform", "linux/amd64"),
                *("--metadata-folder", str(tmp_path), "--skip-latest"),
            ],
            catch_exceptions=False,
        )

    assert result.exit_code == 0
    command = mock_run_command.call_args.args[0]
    assert "--sbom=true" in command
    assert "--provenance=mode=max" in command
    assert _flag_values(command, "--annotation") == [
        f"index,manifest:org.opencontainers.image.base.name={base_name}",
        f"index,manifest:org.opencontainers.image.base.digest={base_digest}",
    ]
    build_args = dict(arg.split("=", 1) for arg in _flag_values(command, "--build-arg"))
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", build_args["AIRFLOW_IMAGE_DATE_CREATED"])


LABELS = {
    "org.opencontainers.image.version": "3.2.0",
    "org.opencontainers.image.revision": "abc123",
    "org.opencontainers.image.created": "",
    "org.apache.airflow.version": "3.2.0",
}
SINGLE_PLATFORM_CONFIG = {"config": {"Labels": LABELS}}


@pytest.mark.parametrize(
    "image_config",
    [
        pytest.param(SINGLE_PLATFORM_CONFIG, id="single-platform"),
        pytest.param({"linux/amd64": SINGLE_PLATFORM_CONFIG}, id="per-platform"),
    ],
)
@mock.patch.dict(HARDENED_PYTHON_IMAGE_DIGESTS, {PYTHON_TAG: PYTHON_DIGEST}, clear=True)
@mock.patch.dict(HARDENED_OS_DEPS_IMAGE_DIGESTS, {}, clear=True)
@mock.patch(f"{PATCH_PREFIX}.perform_environment_checks", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_remote_ghcr_io_commands", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_docker_buildx_plugin", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_regctl_installed", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.alias_images", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.run_command", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.console_print", autospec=True)
def test_merge_prod_images_annotate_the_index_with_the_oci_labels_and_base_image(
    mock_console_print,
    mock_run_command,
    mock_alias_images,
    mock_regctl,
    mock_buildx,
    mock_ghcr,
    mock_environment,
    image_config,
    tmp_path,
):
    digest = "sha256:" + "aa" * 32
    (tmp_path / "metadata-3.2.0-linux_amd64-3.12.json").write_text(
        json.dumps({"containerimage.digest": digest})
    )
    mock_run_command.side_effect = lambda command, **kwargs: CompletedProcess(
        command, 0, stdout=json.dumps(image_config) if "inspect" in command else ""
    )

    result = CliRunner().invoke(
        merge_prod_images,
        ["--airflow-version", "3.2.0", "--python", "3.12", "--metadata-folder", str(tmp_path)],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    inspect_command, create_command = (call.args[0] for call in mock_run_command.call_args_list)
    assert inspect_command[-3:] == [f"apache/airflow@{digest}", "--format", "{{json .Image}}"]
    assert create_command[:4] == ["docker", "buildx", "imagetools", "create"]
    assert _flag_values(create_command, "--annotation") == [
        "index:org.opencontainers.image.revision=abc123",
        "index:org.opencontainers.image.version=3.2.0",
        f"index:org.opencontainers.image.base.name={MIRROR}:{PYTHON_TAG}",
        f"index:org.opencontainers.image.base.digest={PYTHON_DIGEST}",
    ]
    assert create_command[-3:] == [f"apache/airflow@{digest}", "-t", "apache/airflow:3.2.0-python3.12"]


@pytest.fixture
def reset_dry_run():
    yield
    set_dry_run(False)


@mock.patch.dict(HARDENED_PYTHON_IMAGE_DIGESTS, {PYTHON_TAG: PYTHON_DIGEST}, clear=True)
@mock.patch.dict(HARDENED_OS_DEPS_IMAGE_DIGESTS, {}, clear=True)
@mock.patch(f"{PATCH_PREFIX}.perform_environment_checks", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_remote_ghcr_io_commands", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_docker_buildx_plugin", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.check_regctl_installed", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.alias_images", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.run_command", autospec=True)
@mock.patch(f"{PATCH_PREFIX}.console_print", autospec=True)
def test_merge_prod_images_dry_run_does_not_inspect_the_image(
    mock_console_print,
    mock_run_command,
    mock_alias_images,
    mock_regctl,
    mock_buildx,
    mock_ghcr,
    mock_environment,
    tmp_path,
    reset_dry_run,
):
    digest = "sha256:" + "aa" * 32
    (tmp_path / "metadata-3.2.0-linux_amd64-3.12.json").write_text(
        json.dumps({"containerimage.digest": digest})
    )
    mock_run_command.return_value = CompletedProcess([], 0, stdout="")

    result = CliRunner().invoke(
        merge_prod_images,
        ["--airflow-version", "3.2.0", "--python", "3.12", "--metadata-folder", str(tmp_path), "--dry-run"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    (create_command,) = (call.args[0] for call in mock_run_command.call_args_list)
    assert _flag_values(create_command, "--annotation") == [
        f"index:org.opencontainers.image.base.name={MIRROR}:{PYTHON_TAG}",
        f"index:org.opencontainers.image.base.digest={PYTHON_DIGEST}",
    ]
