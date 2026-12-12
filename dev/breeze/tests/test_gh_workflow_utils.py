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
import subprocess
from unittest import mock

import pytest

from airflow_breeze.utils.gh_workflow_utils import (
    NEW_RUN_TIMEOUT_SECONDS,
    check_can_dispatch_workflows,
    get_latest_workflow_run_id,
    get_staging_only_commits,
    mirror_hardened_base_images,
    monitor_workflow_run,
    trigger_workflow_and_monitor,
    wait_for_follow_up_workflow_run,
    wait_for_new_workflow_run,
)
from airflow_breeze.utils.shared_options import set_dry_run


@mock.patch("airflow_breeze.utils.gh_workflow_utils.monitor_workflow_run")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.make_sure_gh_is_installed")
def test_trigger_workflow_and_monitor_stops_after_the_dispatch_in_dry_run(_, mock_monitor):
    """A dry run dispatches nothing, so the empty `gh run list` must not read as a missing run."""
    set_dry_run(True)
    try:
        trigger_workflow_and_monitor(
            workflow_name="release-constraints.yml",
            repo="apache/airflow",
            version="3.2.0rc1",
            ref="v3-2-stable",
        )
    finally:
        set_dry_run(False)

    mock_monitor.assert_not_called()


@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.make_sure_gh_is_installed")
def test_get_latest_workflow_run_id_only_looks_at_dispatched_runs(_, mock_run_gh_command):
    """Push and pull_request runs of the same workflow must not be mistaken for the dispatched one."""
    mock_run_gh_command.return_value = subprocess.CompletedProcess(
        args=[], returncode=0, stdout='[{"databaseId": 123}]', stderr=""
    )

    assert get_latest_workflow_run_id("build.yml", "apache/airflow-site") == 123

    command = mock_run_gh_command.call_args.args[0]
    assert command[command.index("--event") + 1] == "workflow_dispatch"


@pytest.mark.parametrize(
    ("exit_on_error", "expectation"),
    [(True, pytest.raises(SystemExit)), (False, contextlib.nullcontext())],
)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.make_sure_gh_is_installed")
def test_get_latest_workflow_run_id_lets_a_polling_caller_survive_a_failed_lookup(
    _, mock_run_gh_command, exit_on_error, expectation
):
    mock_run_gh_command.return_value = subprocess.CompletedProcess(
        args=[], returncode=1, stdout="", stderr="could not connect to api.github.com"
    )

    with expectation:
        assert get_latest_workflow_run_id("build.yml", "apache/airflow", exit_on_error=exit_on_error) is None


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_latest_workflow_run_id")
def test_wait_for_new_workflow_run_retries_after_a_failed_lookup(mock_latest, _):
    """A transient `gh` failure while polling must not abort the whole publishing chain."""
    mock_latest.side_effect = [None, 222]

    assert wait_for_new_workflow_run("build.yml", "apache/airflow-site", previous_run_id=111) == 222
    assert all(call.kwargs["exit_on_error"] is False for call in mock_latest.call_args_list)


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_latest_workflow_run_id")
def test_wait_for_new_workflow_run_ignores_the_run_that_predates_the_dispatch(mock_latest, _):
    mock_latest.side_effect = [111, 111, 222]

    assert wait_for_new_workflow_run("publish-docs-to-s3.yml", "apache/airflow", previous_run_id=111) == 222


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_latest_workflow_run_id")
def test_wait_for_new_workflow_run_accepts_the_first_ever_run(mock_latest, _):
    mock_latest.return_value = 42

    assert wait_for_new_workflow_run("build.yml", "apache/airflow-site", previous_run_id=None) == 42


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.monotonic")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep")
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_latest_workflow_run_id")
def test_wait_for_new_workflow_run_gives_up_when_no_new_run_appears(mock_latest, _, mock_monotonic):
    mock_latest.return_value = 111
    mock_monotonic.side_effect = [0, 0, NEW_RUN_TIMEOUT_SECONDS]

    with pytest.raises(SystemExit) as exc_info:
        wait_for_new_workflow_run("publish-docs-to-s3.yml", "apache/airflow", previous_run_id=111)

    assert exc_info.value.code == 1


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "timed_out", "action_required"])
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_workflow_run_info")
def test_monitor_workflow_run_fails_on_any_unsuccessful_conclusion(mock_info, conclusion):
    mock_info.side_effect = [
        {"jobs": []},
        {"status": "completed", "conclusion": conclusion, "name": "Publish Docs to S3"},
    ]

    with pytest.raises(SystemExit) as exc_info:
        monitor_workflow_run(run_id="123", repo="apache/airflow")

    assert exc_info.value.code == 1


def _make_run_list(*runs):
    return subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=json.dumps([{"databaseId": run_id, "displayTitle": title} for run_id, title in runs]),
        stderr="",
    )


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command", autospec=True)
def test_wait_for_follow_up_workflow_run_finds_the_run_named_after_the_trigger(mock_run_gh_command, _):
    """The run of another trigger is not taken for it, even one whose id ends the same way."""
    mock_run_gh_command.side_effect = [
        _make_run_list((501, "Publish artifacts of run 1112")),
        subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="HTTP 502"),
        _make_run_list((502, "Publish artifacts of run 112"), (501, "Publish artifacts of run 1112")),
    ]

    assert wait_for_follow_up_workflow_run("publish-artifacts-to-s3.yml", "apache/airflow", 112) == 502

    command = mock_run_gh_command.call_args.args[0]
    assert command[command.index("--event") + 1] == "workflow_run"


@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.monotonic", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.time.sleep", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command", autospec=True)
def test_wait_for_follow_up_workflow_run_gives_up_when_no_run_appears(mock_run_gh_command, _, mock_monotonic):
    mock_run_gh_command.return_value = _make_run_list()
    mock_monotonic.side_effect = [0, 0, NEW_RUN_TIMEOUT_SECONDS]

    with pytest.raises(SystemExit) as exc_info:
        wait_for_follow_up_workflow_run("publish-artifacts-to-s3.yml", "apache/airflow", 112)

    assert exc_info.value.code == 1


@mock.patch("airflow_breeze.utils.gh_workflow_utils.monitor_workflow_run", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.wait_for_follow_up_workflow_run", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.wait_for_new_workflow_run", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.get_latest_workflow_run_id", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.tigger_workflow", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.make_sure_gh_is_installed", autospec=True)
def test_trigger_workflow_and_monitor_waits_for_the_follow_up_run(
    _, __, mock_latest, mock_wait_new, mock_wait_follow_up, mock_monitor
):
    mock_latest.return_value = 111
    mock_wait_new.return_value = 112
    mock_wait_follow_up.return_value = 502

    trigger_workflow_and_monitor(
        workflow_name="publish-docs-to-s3.yml",
        repo="apache/airflow",
        follow_up_workflow="publish-artifacts-to-s3.yml",
        ref="3.4.1",
    )

    mock_wait_follow_up.assert_called_once_with(
        workflow_name="publish-artifacts-to-s3.yml", repo="apache/airflow", triggering_run_id=112
    )
    assert [call.kwargs["run_id"] for call in mock_monitor.call_args_list] == ["112", "502"]


@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command")
def test_get_staging_only_commits_formats_sha_date_and_subject(mock_run_gh_command):
    mock_run_gh_command.return_value = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=json.dumps(
            {
                "commits": [
                    {
                        "sha": "abc1234567890",
                        "commit": {
                            "message": "Add staged docs\n\nLonger body",
                            "committer": {"date": "2026-09-30T10:11:12Z"},
                        },
                    }
                ]
            }
        ),
        stderr="",
    )

    assert get_staging_only_commits("apache/airflow-site") == ["abc1234 2026-09-30 Add staged docs"]
    assert mock_run_gh_command.call_args.args[0] == [
        "gh",
        "api",
        "repos/apache/airflow-site/compare/main...staging",
    ]


@pytest.mark.parametrize(
    ("returncode", "stdout", "allowed"),
    [
        pytest.param(0, "true\n", True, id="write-access"),
        pytest.param(0, "false\n", False, id="read-only"),
        pytest.param(1, "", False, id="not-logged-in"),
    ],
)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command", autospec=True)
def test_check_can_dispatch_workflows_needs_write_access(
    mock_run_gh_command, monkeypatch, returncode, stdout, allowed
):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    mock_run_gh_command.return_value = subprocess.CompletedProcess(
        args=[], returncode=returncode, stdout=stdout, stderr=""
    )

    with contextlib.nullcontext() if allowed else pytest.raises(SystemExit):
        check_can_dispatch_workflows("apache/airflow", hint="")


@mock.patch("airflow_breeze.utils.gh_workflow_utils.run_gh_command", autospec=True)
def test_check_can_dispatch_workflows_trusts_the_job_permissions_in_github_actions(
    mock_run_gh_command, monkeypatch
):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    check_can_dispatch_workflows("apache/airflow", hint="")

    mock_run_gh_command.assert_not_called()


@mock.patch("airflow_breeze.utils.gh_workflow_utils.trigger_workflow_and_monitor", autospec=True)
@mock.patch("airflow_breeze.utils.gh_workflow_utils.check_can_dispatch_workflows", autospec=True)
def test_mirror_hardened_base_images_runs_the_mirror_on_main_after_the_check(mock_check, mock_trigger):
    calls = mock.Mock()
    calls.attach_mock(mock_check, "check")
    calls.attach_mock(mock_trigger, "trigger")

    mirror_hardened_base_images(
        "apache/airflow", hint="hint", trigger_upgrade_check=False, build_os_deps_images=False
    )

    assert calls.mock_calls == [
        mock.call.check("apache/airflow", "hint"),
        mock.call.trigger(
            workflow_name="mirror-hardened-base-images.yml",
            repo="apache/airflow",
            branch="main",
            **{"trigger-upgrade-check": False, "build-os-deps-images": False},
        ),
    ]
