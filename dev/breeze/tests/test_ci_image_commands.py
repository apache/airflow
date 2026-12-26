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
import subprocess
from pathlib import Path
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner

from airflow_breeze.commands.ci_image_commands import (
    build_ci_image_if_needed,
    confirm_build_if_sources_changed,
    get_ci_image_sources_hash_label,
    import_mount_cache,
    is_ci_image_built_from_current_sources,
    load,
    pull,
    run_build_ci_image,
    save,
)
from airflow_breeze.global_constants import CI_IMAGE_SOURCES_HASH_LABEL
from airflow_breeze.params.build_ci_params import BuildCiParams
from airflow_breeze.utils.console import Output
from airflow_breeze.utils.md5_build_check import calculate_ci_image_cache_key, calculate_ci_sources_hash
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

CI_IMAGE = BuildCiParams(python="3.11").airflow_image_name


def test_calculate_ci_sources_hash_is_stable_across_checkouts(tmp_path, monkeypatch):
    watched_files = ["Dockerfile.ci", "scripts/docker/common.sh"]
    for checkout in ("worktree-a", "worktree-b"):
        root = tmp_path / checkout
        (root / "scripts" / "docker").mkdir(parents=True)
        (root / "Dockerfile.ci").write_text("FROM base")
        (root / "scripts" / "docker" / "common.sh").write_text("echo common")
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.FILES_FOR_REBUILD_CHECK", watched_files)
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.AIRFLOW_ROOT_PATH", tmp_path / "worktree-a")
    hash_of_first_checkout = calculate_ci_sources_hash()
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.AIRFLOW_ROOT_PATH", tmp_path / "worktree-b")
    assert calculate_ci_sources_hash() == hash_of_first_checkout
    (tmp_path / "worktree-b" / "Dockerfile.ci").write_text("FROM other")
    assert calculate_ci_sources_hash() != hash_of_first_checkout


def _make_checkout(root, uv_lock: str) -> None:
    (root / "providers" / "foo").mkdir(parents=True)
    (root / "Dockerfile.ci").write_text("FROM base")
    (root / "pyproject.toml").write_text("[project]")
    (root / "providers" / "foo" / "pyproject.toml").write_text("[project]")
    (root / "uv.lock").write_text(uv_lock)
    subprocess.run(["git", "init", "-q"], cwd=root, check=True)
    subprocess.run(["git", "add", "-A"], cwd=root, check=True)


@pytest.fixture
def compute_cache_key(monkeypatch):
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.FILES_FOR_REBUILD_CHECK", ["Dockerfile.ci"])

    def compute(root):
        calculate_ci_image_cache_key.cache_clear()
        monkeypatch.setattr("airflow_breeze.utils.md5_build_check.AIRFLOW_ROOT_PATH", root)
        return calculate_ci_image_cache_key()

    yield compute
    calculate_ci_image_cache_key.cache_clear()


def test_ci_image_cache_key_is_stable_across_checkouts(tmp_path, compute_cache_key):
    for checkout in ("worktree-a", "worktree-b"):
        _make_checkout(tmp_path / checkout, uv_lock="lock-1")

    assert compute_cache_key(tmp_path / "worktree-a") == compute_cache_key(tmp_path / "worktree-b")


@pytest.mark.parametrize("changed_file", ["uv.lock", "providers/foo/pyproject.toml", "Dockerfile.ci"])
def test_ci_image_cache_key_changes_with_dependency_inputs(tmp_path, compute_cache_key, changed_file):
    _make_checkout(tmp_path, uv_lock="lock-1")
    key_before = compute_cache_key(tmp_path)

    (tmp_path / changed_file).write_text("changed")

    assert compute_cache_key(tmp_path) != key_before


def test_ci_image_cache_key_is_none_outside_git_checkout(tmp_path, compute_cache_key):
    assert compute_cache_key(tmp_path) is None


@pytest.mark.parametrize(
    ("returncode", "stdout", "expected"),
    [
        pytest.param(0, json.dumps({CI_IMAGE_SOURCES_HASH_LABEL: "abc"}), "abc", id="label-present"),
        pytest.param(0, json.dumps({"other-label": "abc"}), None, id="label-absent"),
        pytest.param(0, "null", None, id="no-labels-at-all"),
        pytest.param(0, "", None, id="empty-output"),
        pytest.param(0, "not-json", None, id="invalid-json"),
        pytest.param(1, "", None, id="image-missing"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command")
def test_get_ci_image_sources_hash_label(mock_run_command, returncode, stdout, expected):
    mock_run_command.return_value = mock.MagicMock(returncode=returncode, stdout=stdout)
    assert get_ci_image_sources_hash_label(CI_IMAGE) == expected


@pytest.mark.parametrize(
    ("image_hash", "current_hash", "expected"),
    [
        pytest.param("abc", "abc", True, id="match"),
        pytest.param("abc", "def", False, id="mismatch"),
        pytest.param(None, "abc", False, id="no-label"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.calculate_ci_sources_hash")
@mock.patch("airflow_breeze.commands.ci_image_commands.get_ci_image_sources_hash_label")
def test_is_ci_image_built_from_current_sources(
    mock_get_ci_image_sources_hash_label,
    mock_calculate_ci_sources_hash,
    image_hash,
    current_hash,
    expected,
):
    mock_get_ci_image_sources_hash_label.return_value = image_hash
    mock_calculate_ci_sources_hash.return_value = current_hash
    assert is_ci_image_built_from_current_sources(BuildCiParams()) is expected


@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_confirm_build_if_sources_changed_skips_build_when_image_matches_current_sources(
    mock_is_ci_image_built_from_current_sources, mock_mark_image_as_rebuilt
):
    mock_is_ci_image_built_from_current_sources.return_value = True
    build_ci_params = BuildCiParams()
    assert confirm_build_if_sources_changed(build_ci_params) is False
    mock_mark_image_as_rebuilt.assert_called_once_with(ci_image_params=build_ci_params)


@mock.patch("airflow_breeze.commands.ci_image_commands.md5sum_check_if_build_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_confirm_build_if_sources_changed_falls_back_to_md5_check_when_image_does_not_match(
    mock_is_ci_image_built_from_current_sources,
    mock_mark_image_as_rebuilt,
    mock_md5sum_check_if_build_is_needed,
):
    mock_is_ci_image_built_from_current_sources.return_value = False
    mock_md5sum_check_if_build_is_needed.return_value = False
    assert confirm_build_if_sources_changed(BuildCiParams()) is False
    mock_mark_image_as_rebuilt.assert_not_called()
    mock_md5sum_check_if_build_is_needed.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_reuses_image_built_in_another_checkout(
    mock_is_ci_image_built_from_current_sources,
    mock_mark_image_as_rebuilt,
    mock_run_build_ci_image,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_is_ci_image_built_from_current_sources.return_value = True
    build_ci_image_if_needed(command_params=BuildCiParams())
    mock_mark_image_as_rebuilt.assert_called_once()
    mock_run_build_ci_image.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.check_buildx_version", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_forces_build_when_image_does_not_match_sources(
    mock_is_ci_image_built_from_current_sources,
    mock_run_build_ci_image,
    mock_check_if_image_building_is_needed,
    mock_check_buildx_version,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_is_ci_image_built_from_current_sources.return_value = False
    mock_check_if_image_building_is_needed.return_value = True
    mock_run_build_ci_image.return_value = (0, "built")
    build_ci_image_if_needed(command_params=BuildCiParams())
    assert mock_check_if_image_building_is_needed.call_args.kwargs["ci_image_params"].force_build is True
    mock_run_build_ci_image.assert_called_once()
    mock_check_buildx_version.assert_called_once_with(quiet=True)


@mock.patch("airflow_breeze.commands.ci_image_commands.check_buildx_version", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_does_not_reuse_image_when_force_build_requested(
    mock_is_ci_image_built_from_current_sources,
    mock_run_build_ci_image,
    mock_check_if_image_building_is_needed,
    mock_check_buildx_version,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_check_if_image_building_is_needed.return_value = True
    mock_run_build_ci_image.return_value = (0, "built")
    build_ci_image_if_needed(command_params=BuildCiParams(force_build=True))
    mock_is_ci_image_built_from_current_sources.assert_not_called()
    mock_run_build_ci_image.assert_called_once()
    mock_check_buildx_version.assert_called_once_with(quiet=True)


@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_does_not_query_docker_when_marker_present(
    mock_is_ci_image_built_from_current_sources,
    mock_check_if_image_building_is_needed,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    command_params = BuildCiParams()
    marker = tmp_path / command_params.airflow_branch / f".built_{command_params.python}"
    marker.parent.mkdir(parents=True)
    marker.touch()
    mock_check_if_image_building_is_needed.return_value = False
    build_ci_image_if_needed(command_params=command_params)
    mock_is_ci_image_built_from_current_sources.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.make_sure_builder_configured", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_import_mount_cache_does_not_prune_the_imported_cache_mount(
    mock_perform_environment_checks,
    mock_make_sure_builder_configured,
    mock_run_command,
    tmp_path,
):
    cache_file = tmp_path / "ci-cache-mount-save-v3-3.11.tar.gz"
    cache_file.write_bytes(b"")
    import_mount_cache.callback(builder="autodetect", cache_file=cache_file)
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert commands[-2:] == [
        ["docker", "rmi", "airflow-import-cache"],
        ["docker", "image", "prune", "-f"],
    ]


def save_snapshot(snapshot_file, image_file_dir):
    save.callback(
        python="3.11",
        platform="linux/amd64",
        github_repository="apache/airflow",
        image_file=None,
        image_file_dir=image_file_dir,
        snapshot_file=snapshot_file,
    )


def load_snapshot(snapshot_file, image_file_dir):
    load.callback(
        from_run=None,
        from_pr=None,
        github_repository="apache/airflow",
        github_token=None,
        image_file=None,
        image_file_dir=image_file_dir,
        platform="linux/amd64",
        python="3.11",
        skip_image_file_deletion=False,
        snapshot_file=snapshot_file,
        tag_as=None,
    )


def get_stash_key_of_workflow() -> str:
    """The key that ci-image-build.yml stashes the image under, for linux/amd64 and Python 3.11."""
    workflow = yaml.safe_load((AIRFLOW_ROOT_PATH / ".github/workflows/ci-image-build.yml").read_text())
    keys = [
        step["with"]["key"]
        for step in workflow["jobs"]["build-ci-images"]["steps"]
        if step.get("uses", "").endswith("/stash-save")
        and step["with"]["key"].startswith("ci-image-save-")
        and "image-stash-ref" not in step["with"]["key"]
    ]
    assert len(keys) == 1
    key = keys[0].replace("${{ inputs.platform }}", "linux_amd64")
    return key.replace("${{ env.PYTHON_MAJOR_MINOR_VERSION }}", "3.11")


@pytest.mark.parametrize("image_file", [None, Path("ci-image-save-v3-linux_amd64-custom-3.11.tar")])
@pytest.mark.parametrize("source", ["from_run", "from_pr"])
@mock.patch("airflow_breeze.commands.ci_image_commands.download_artifact_from_pr", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.download_artifact_from_run_id", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_downloads_the_artifact_stashed_by_the_workflow(
    mock_perform_environment_checks,
    mock_run_command,
    mock_mark_image_as_rebuilt,
    mock_download_from_run,
    mock_download_from_pr,
    source,
    image_file,
    tmp_path,
):
    mock_download = {"from_run": mock_download_from_run, "from_pr": mock_download_from_pr}[source]
    mock_download.side_effect = lambda _id, _prefix, output_file, *_: output_file.touch()
    mock_run_command.return_value = mock.MagicMock(spec=subprocess.CompletedProcess, returncode=0)
    expected_file = tmp_path / (image_file or "ci-image-save-v3-linux_amd64-3.11.tar")

    load.callback(
        **{"from_run": "", "from_pr": "", source: "123"},
        github_repository="apache/airflow",
        github_token="token",
        image_file=image_file,
        image_file_dir=tmp_path,
        platform="linux/amd64",
        python="3.11",
        skip_image_file_deletion=False,
        snapshot_file=None,
        tag_as=None,
    )

    mock_download.assert_called_once_with(
        "123", get_stash_key_of_workflow(), expected_file, "apache/airflow", "token"
    )
    assert ["docker", "image", "load", "-i", expected_file.as_posix()] in [
        call.args[0] for call in mock_run_command.call_args_list
    ]


@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_restores_snapshot_with_the_checks_of_an_image_file_load(
    mock_perform_environment_checks, mock_run_command, mock_mark_image_as_rebuilt, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=0)
    snapshot_file = tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst"

    load_snapshot(snapshot_file, tmp_path)

    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert commands[0][1:] == ["restore", str(snapshot_file)]
    assert commands[0][0].endswith("scripts/ci/docker_data_root_snapshot.sh")
    assert commands[1] == ["docker", "image", "inspect", "--format", "{{.Id}}", CI_IMAGE]
    assert not [command for command in commands if command[:3] == ["docker", "image", "load"]]
    mock_perform_environment_checks.assert_called_once()
    mock_mark_image_as_rebuilt.assert_called_once()


@pytest.mark.parametrize(
    ("returncodes", "expected_exit"),
    [pytest.param([3], 3, id="snapshot-does-not-fit"), pytest.param([0, 1], 1, id="image-missing")],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_exits_when_snapshot_is_not_restored(
    mock_perform_environment_checks,
    mock_run_command,
    mock_mark_image_as_rebuilt,
    tmp_path,
    returncodes,
    expected_exit,
):
    mock_run_command.side_effect = [mock.MagicMock(returncode=code) for code in returncodes]

    with pytest.raises(SystemExit) as exit_info:
        load_snapshot(tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst", tmp_path)

    assert exit_info.value.code == expected_exit
    mock_mark_image_as_rebuilt.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_save_creates_snapshot_with_the_snapshot_script(
    mock_perform_environment_checks, mock_run_command, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=0)
    snapshot_file = tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst"

    save_snapshot(snapshot_file, tmp_path)

    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert len(commands) == 1
    assert commands[0][0].endswith("scripts/ci/docker_data_root_snapshot.sh")
    assert commands[0][1:] == ["create", str(snapshot_file)]
    mock_perform_environment_checks.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_save_exits_with_the_snapshot_script_code(
    mock_perform_environment_checks, mock_run_command, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=3)

    with pytest.raises(SystemExit) as exit_info:
        save_snapshot(tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst", tmp_path)

    assert exit_info.value.code == 3


@pytest.mark.parametrize(
    ("parallel", "returncode", "expected_calls"),
    [
        pytest.param(
            False, 0, [mock.call(airflow_image_name=CI_IMAGE, docker_host="tcp://docker:2375")], id="single"
        ),
        pytest.param(True, 0, [], id="parallel"),
        pytest.param(False, 1, [], id="build-fails"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.report_unused_ci_images", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.prepare_docker_build_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.get_docker_build_env", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.subprocess.run", autospec=True)
def test_run_build_ci_image_reports_unused_images_only_after_a_single_successful_build(
    mock_subprocess_run,
    _mock_get_docker_build_env,
    _mock_prepare_docker_build_command,
    mock_run_command,
    _mock_mark_image_as_rebuilt,
    mock_report_unused_ci_images,
    parallel,
    returncode,
    expected_calls,
    tmp_path,
):
    mock_subprocess_run.return_value = subprocess.CompletedProcess(args=[], returncode=0)
    mock_run_command.return_value = subprocess.CompletedProcess(args=[], returncode=returncode)
    output = Output(title="3.11", file_name=str(tmp_path / "build.log")) if parallel else None

    run_build_ci_image(
        ci_image_params=BuildCiParams(python="3.11", docker_host="tcp://docker:2375"),
        param_description="3.11",
        output=output,
    )

    assert mock_report_unused_ci_images.call_args_list == expected_calls


@pytest.mark.parametrize(
    ("pull_result", "exit_code", "expected_calls"),
    [
        pytest.param((0, "pulled"), 0, [mock.call(airflow_image_name=CI_IMAGE)], id="pulled"),
        pytest.param((1, "failed"), 1, [], id="pull-fails"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.report_unused_ci_images", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_pull_image", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.check_remote_ghcr_io_commands", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_pull_reports_unused_images_only_after_a_successful_pull(
    _mock_perform_environment_checks,
    _mock_check_remote_ghcr_io_commands,
    mock_run_pull_image,
    mock_report_unused_ci_images,
    pull_result,
    exit_code,
    expected_calls,
    monkeypatch,
):
    monkeypatch.setenv("SKIP_SAVING_CHOICES", "true")
    mock_run_pull_image.return_value = pull_result

    result = CliRunner().invoke(pull, ["--python", "3.11"], catch_exceptions=False)

    assert result.exit_code == exit_code
    assert mock_report_unused_ci_images.call_args_list == expected_calls
