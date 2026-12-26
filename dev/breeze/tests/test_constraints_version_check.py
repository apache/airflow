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

import contextlib
import json
from datetime import datetime
from http.client import HTTPResponse, IncompleteRead
from pathlib import Path
from unittest import mock

import pytest

from airflow_breeze.branch_defaults import DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH
from airflow_breeze.utils.constraints_version_check import (
    constraints_version_check,
    explain_package_upgrade,
    get_release_cutoff,
    get_table_format,
    process_packages,
)

MODULE = "airflow_breeze.utils.constraints_version_check"

# Old enough that the default 4-day cooldown never filters these releases out.
OLD_UPLOAD_TIME = "2020-01-01T00:00:00.000000Z"
# Far enough ahead to sit inside any cooldown window, whenever the test runs.
FRESH_UPLOAD_TIME = "2099-01-01T00:00:00.000000Z"


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_saved_constraints_are_used_without_downloading_current_branch(
    mock_overrides, mock_download, tmp_path, pypi
):
    constraints_file = tmp_path / "constraints.txt"
    constraints_file.write_text("pkg-a==1.0.0\n")
    constraints_version_check(
        python="3.14",
        airflow_constraints_mode="constraints-source-providers",
        diff_mode="full",
        constraints_file=constraints_file,
    )
    mock_download.assert_not_called()


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_missing_saved_constraints_do_not_fall_back_to_current_branch(
    mock_overrides, mock_download, tmp_path
):
    with pytest.raises(FileNotFoundError):
        constraints_version_check(
            python="3.14",
            airflow_constraints_mode="constraints",
            diff_mode="full",
            constraints_file=tmp_path / "missing.txt",
        )
    mock_download.assert_not_called()


def _download(*, output_file, **_):
    output_file.write_text("pkg-a==1.0.0\n")
    return True


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True, side_effect=_download)
@mock.patch(f"{MODULE}.get_branch_commit", autospec=True, return_value="c" * 40)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_downloaded_constraints_are_saved_with_the_commit_they_were_downloaded_at(
    mock_overrides, mock_commit, mock_download, tmp_path, pypi
):
    constraints_version_check(
        python="3.14",
        airflow_constraints_mode="constraints",
        diff_mode="full",
        save_constraints_to=tmp_path / "saved",
    )
    assert mock_download.call_args.kwargs["constraints_reference"] == "c" * 40
    assert (tmp_path / "saved" / "constraints.txt").read_text() == "pkg-a==1.0.0\n"
    assert (tmp_path / "saved" / "constraints-commit.txt").read_text() == "c" * 40 + "\n"


@mock.patch("requests.get")
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_saved_constraints_and_their_commit_come_from_constraints_github_repository(
    mock_overrides, mock_get, monkeypatch, tmp_path, pypi
):
    monkeypatch.setenv("CONSTRAINTS_GITHUB_REPOSITORY", "my-org/airflow")
    commit = "c" * 40
    mock_get.side_effect = lambda url, **_: (
        mock.Mock(status_code=200, text=commit)
        if "/commits/" in url
        else mock.Mock(status_code=200, content=b"pkg-a==1.0.0\n")
    )
    constraints_version_check(
        python="3.14",
        airflow_constraints_mode="constraints",
        diff_mode="full",
        save_constraints_to=tmp_path / "saved",
    )
    assert [call.args[0] for call in mock_get.call_args_list] == [
        f"https://api.github.com/repos/my-org/airflow/commits/{DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH}",
        f"https://api.github.com/repos/my-org/airflow/contents/constraints-3.14.txt?ref={commit}",
    ]
    assert (tmp_path / "saved" / "constraints-commit.txt").read_text() == commit + "\n"


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True, side_effect=_download)
@mock.patch(f"{MODULE}.get_branch_commit", autospec=True, return_value=None)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_constraints_are_still_checked_when_their_commit_cannot_be_read(
    mock_overrides, mock_commit, mock_download, tmp_path, pypi
):
    constraints_version_check(
        python="3.14",
        airflow_constraints_mode="constraints",
        diff_mode="full",
        save_constraints_to=tmp_path / "saved",
    )
    assert mock_download.call_args.kwargs["constraints_reference"] == DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH
    assert not (tmp_path / "saved").exists()


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True, side_effect=_download)
@mock.patch(f"{MODULE}.get_branch_commit", autospec=True, return_value="c" * 40)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_constraints_are_still_checked_when_they_cannot_be_saved(
    mock_overrides, mock_commit, mock_download, tmp_path, pypi
):
    (tmp_path / "file").write_text("")
    constraints_version_check(
        python="3.14",
        airflow_constraints_mode="constraints",
        diff_mode="full",
        save_constraints_to=tmp_path / "file" / "saved",
    )
    assert mock_download.call_count == 1


@mock.patch(f"{MODULE}.download_constraints_file", autospec=True, side_effect=_download)
@mock.patch(f"{MODULE}.get_branch_commit", autospec=True)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
def test_constraints_branch_is_not_resolved_unless_saving(mock_overrides, mock_commit, mock_download, pypi):
    constraints_version_check(python="3.14", airflow_constraints_mode="constraints", diff_mode="full")
    mock_commit.assert_not_called()
    assert mock_download.call_args.kwargs["constraints_reference"] == DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH


@mock.patch(f"{MODULE}.update_pyproject_dependency", autospec=True)
@mock.patch(f"{MODULE}.sync_and_freeze", autospec=True)
@pytest.mark.parametrize("package", ["pkg-a", "Pkg_A", "pkg.a"])
def test_latest_baseline_version_needs_no_pinned_resolution(mock_sync, mock_update, package):
    explanation = explain_package_upgrade(
        pkg=package,
        pinned_version="1.0.0",
        latest_version="2.0.0",
        python_version="3.14",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
        baseline_text="successful baseline",
        baseline_versions={"pkg-a": "2.0.0"},
    )
    mock_sync.assert_not_called()
    mock_update.assert_not_called()
    assert "already resolves to 2.0.0" in explanation


def _pypi_payload(latest: str, *versions: str, fresh: str | None = None) -> bytes:
    releases = {
        v: [{"upload_time_iso_8601": FRESH_UPLOAD_TIME if v == fresh else OLD_UPLOAD_TIME, "yanked": False}]
        for v in versions
    }
    return json.dumps({"info": {"version": latest}, "releases": releases}).encode()


@pytest.fixture
def pypi(monkeypatch):
    """Serve every package the same two-release history: pinned 1.0.0, latest 2.0.0."""

    def fake_urlopen(_url):
        response = mock.MagicMock()
        response.read.return_value = _pypi_payload("2.0.0", "1.0.0", "2.0.0")
        return contextlib.nullcontext(response)

    monkeypatch.setattr(f"{MODULE}.urllib.request.urlopen", fake_urlopen)


def _run_process_packages(packages, explain_why=True):
    col_widths, format_str, _, _ = get_table_format(packages)
    return process_packages(
        packages=packages,
        constraints_date=None,
        mode="full",
        explain_why=explain_why,
        col_widths=col_widths,
        format_str=format_str,
        python_version="3.11",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
    )


@pytest.mark.parametrize(("read_failures", "processed_count"), [(1, 2), (2, 1)])
@mock.patch(f"{MODULE}.urllib.request.urlopen", autospec=True)
def test_incomplete_pypi_response_is_retried(mock_urlopen, read_failures, processed_count):
    response = mock.Mock(spec=HTTPResponse)
    payload = _pypi_payload("2.0.0", "1.0.0", "2.0.0")
    response.read.side_effect = [IncompleteRead(b"{")] * read_failures + [payload] * processed_count
    mock_urlopen.return_value = contextlib.nullcontext(response)

    outdated_count, _, _, _ = _run_process_packages(
        [("pkg-a", "1.0.0"), ("pkg-b", "1.0.0")], explain_why=False
    )

    assert outdated_count == processed_count
    assert mock_urlopen.call_args_list == [
        mock.call("https://pypi.org/pypi/pkg-a/json"),
        mock.call("https://pypi.org/pypi/pkg-a/json"),
        mock.call("https://pypi.org/pypi/pkg-b/json"),
    ]


@mock.patch(f"{MODULE}.explain_package_upgrade", return_value="explanation")
@mock.patch(f"{MODULE}.resolve_baseline_versions", return_value=("baseline log", {"pkg-a": "1.0.0"}))
def test_baseline_is_resolved_once_for_all_outdated_packages(mock_baseline, mock_explain, pypi):
    packages = [("pkg-a", "1.0.0"), ("pkg-b", "1.0.0"), ("pkg-c", "1.0.0")]

    _, _, explanations, _ = _run_process_packages(packages)

    assert mock_explain.call_count == 3
    assert len(explanations) == 3
    mock_baseline.assert_called_once_with(
        python_version="3.11",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
    )
    for call in mock_explain.call_args_list:
        assert call.kwargs["baseline_text"] == "baseline log"
        assert call.kwargs["baseline_versions"] == {"pkg-a": "1.0.0"}


@mock.patch(f"{MODULE}.explain_package_upgrade", return_value="explanation")
@mock.patch(f"{MODULE}.resolve_baseline_versions")
def test_baseline_is_not_resolved_when_nothing_needs_explaining(mock_baseline, mock_explain, pypi):
    # Already at the latest version, so no package triggers an explanation.
    _run_process_packages([("pkg-a", "2.0.0"), ("pkg-b", "2.0.0")])

    mock_explain.assert_not_called()
    mock_baseline.assert_not_called()


@mock.patch(f"{MODULE}.explain_package_upgrade")
@mock.patch(f"{MODULE}.resolve_baseline_versions")
def test_baseline_is_not_resolved_without_explain_why(mock_baseline, mock_explain, pypi):
    _run_process_packages([("pkg-a", "1.0.0")], explain_why=False)

    mock_explain.assert_not_called()
    mock_baseline.assert_not_called()


@mock.patch(f"{MODULE}.explain_package_upgrade")
@mock.patch(f"{MODULE}.resolve_baseline_versions")
@mock.patch(f"{MODULE}.get_latest_version_with_cooldown", return_value="1.0.0")
def test_pin_newer_than_cooldown_latest_is_up_to_date(mock_cooldown, mock_baseline, mock_explain, pypi):
    # Constraints already moved to 2.0.0 while the cooldown still reports 1.0.0 as latest.
    outdated_count, _, explanations, status_counts = _run_process_packages([("pkg-a", "2.0.0")])

    assert outdated_count == 0
    assert explanations == []
    assert status_counts["ok"] == 1
    mock_explain.assert_not_called()
    mock_baseline.assert_not_called()


@pytest.mark.parametrize(
    ("overrides", "expected_outdated"),
    [
        pytest.param({}, 0, id="third-party release inside the cooldown is not latest yet"),
        pytest.param({"pkg-a": False}, 1, id="exempt distribution counts its fresh release right away"),
    ],
)
@mock.patch(f"{MODULE}.explain_package_upgrade", return_value="explanation")
@mock.patch(f"{MODULE}.resolve_baseline_versions", return_value=("baseline log", {}))
def test_cooldown_follows_exclude_newer_package_overrides(
    mock_baseline, mock_explain, monkeypatch, overrides, expected_outdated
):
    def fake_urlopen(_url):
        response = mock.MagicMock()
        response.read.return_value = _pypi_payload("2.0.0", "1.0.0", "2.0.0", fresh="2.0.0")
        return contextlib.nullcontext(response)

    monkeypatch.setattr(f"{MODULE}.urllib.request.urlopen", fake_urlopen)
    col_widths, format_str, _, _ = get_table_format([("pkg-a", "1.0.0")])

    outdated_count, _, _, _ = process_packages(
        packages=[("pkg-a", "1.0.0")],
        constraints_date=None,
        mode="full",
        explain_why=True,
        col_widths=col_widths,
        format_str=format_str,
        python_version="3.11",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
        cooldown_overrides=overrides,
    )

    assert outdated_count == expected_outdated
    assert mock_explain.call_count == expected_outdated


@pytest.mark.parametrize(
    ("override", "expected"),
    [
        pytest.param(False, None, id="false lifts the cooldown"),
        pytest.param("2026-08-13T00:00:00Z", datetime(2026, 8, 13), id="timestamp fixes the cutoff"),
    ],
)
def test_release_cutoff_honours_override_shapes(override, expected):
    assert get_release_cutoff("Pkg_A", 4, {"pkg-a": override}) == expected


@mock.patch(f"{MODULE}.update_pyproject_dependency")
@mock.patch(f"{MODULE}.preserve_files")
@mock.patch(f"{MODULE}.sync_and_freeze")
def test_explain_package_upgrade_syncs_only_the_pinned_resolution(
    mock_sync, mock_preserve, mock_update_pyproject
):
    mock_preserve.return_value = contextlib.nullcontext()
    mock_sync.return_value = (mock.MagicMock(returncode=0), "after log", {"pkg-a": "2.0.0"})

    explanation = explain_package_upgrade(
        pkg="pkg-a",
        pinned_version="1.0.0",
        latest_version="2.0.0",
        python_version="3.11",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
        baseline_text="baseline log",
        baseline_versions={"pkg-a": "1.0.0"},
    )

    mock_sync.assert_called_once()
    assert mock_sync.call_args.kwargs["title"] == "output_after"
    assert "can be upgraded from 1.0.0 to 2.0.0" in explanation


@mock.patch(f"{MODULE}.update_pyproject_dependency")
@mock.patch(f"{MODULE}.preserve_files")
@mock.patch(f"{MODULE}.execute_command_in_shell")
@mock.patch(f"{MODULE}.sync_and_freeze")
def test_explain_package_upgrade_reads_baseline_for_downgrade_detection(
    mock_sync, mock_conflict_probe, mock_preserve, mock_update_pyproject
):
    mock_preserve.return_value = contextlib.nullcontext()

    def write_conflict_narrative(*_args, **kwargs):
        # The downgrade branch reruns uv from scratch to capture the resolver narrative.
        Path(kwargs["output"].file_name).write_text(
            "No solution found\nBecause pkg-a==2.0.0 depends on other-pkg<5"
        )
        return mock.MagicMock(returncode=1)

    mock_conflict_probe.side_effect = write_conflict_narrative
    # Reaching pkg-a 2.0.0 pushed other-pkg back from 5.0.0 to 4.0.0.
    mock_sync.return_value = (
        mock.MagicMock(returncode=0),
        "after log",
        {"pkg-a": "2.0.0", "other-pkg": "4.0.0"},
    )

    explanation = explain_package_upgrade(
        pkg="pkg-a",
        pinned_version="1.0.0",
        latest_version="2.0.0",
        python_version="3.11",
        airflow_constraints_mode="constraints",
        github_repository="apache/airflow",
        baseline_text="baseline log",
        baseline_versions={"pkg-a": "1.0.0", "other-pkg": "5.0.0"},
    )

    assert "only by DOWNGRADING" in explanation
    assert "other-pkg: 5.0.0 -> 4.0.0" in explanation


@mock.patch(f"{MODULE}.process_packages", autospec=True)
@mock.patch(f"{MODULE}.load_cooldown_overrides", autospec=True, return_value={})
@mock.patch(f"{MODULE}.download_constraints_file", autospec=True, return_value=False)
def test_missing_constraints_file_skips_the_check(mock_download, mock_overrides, mock_process):
    # A newly added Python version has no constraints on the constraints branch until they are first committed.
    constraints_version_check(python="3.15", airflow_constraints_mode="constraints", diff_mode="full")

    mock_download.assert_called_once()
    assert mock_download.call_args.kwargs["python_version"] == "3.15"
    mock_process.assert_not_called()
