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
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
CI_WORKFLOW = ROOT / ".github/workflows/ci-amd.yml"
EARLIER = "2026-01-01T00:00:00Z"
LATER = "2026-01-02T00:00:00Z"
# `gh api --jq` filters the response itself, so the fake passes the canned response through jq.
FAKE_GH = r"""#!/usr/bin/env bash
while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--jq" ]]; then
        exec jq -r "$2" "${CHECK_RUNS_RESPONSE}"
    fi
    shift
done
exit 1
"""


def check_run(conclusion: str | None, started_at: str) -> dict[str, str | None]:
    return {
        "conclusion": conclusion,
        "started_at": started_at,
        "html_url": f"https://example.com/{started_at}",
    }


@pytest.mark.skipif(shutil.which("jq") is None, reason="the fake gh filters the response with jq")
@pytest.mark.parametrize(
    ("check_runs", "run_needed"),
    [
        pytest.param(
            [check_run("failure", LATER), check_run("success", EARLIER)], "true", id="failed-after-passing"
        ),
        pytest.param(
            [check_run(None, LATER), check_run("success", EARLIER)], "true", id="running-after-passing"
        ),
        pytest.param(
            [check_run("success", LATER), check_run("failure", EARLIER)], "false", id="passed-after-failing"
        ),
    ],
)
def test_ready_for_review_run_is_needed_unless_latest_ci_passed_succeeded(tmp_path, check_runs, run_needed):
    steps = yaml.safe_load(CI_WORKFLOW.read_text())["jobs"]["check-run-needed"]["steps"]
    step = next(step for step in steps if step.get("id") == "ready")
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "gh").write_text(FAKE_GH)
    (tools / "gh").chmod(0o755)
    response = tmp_path / "check-runs.json"
    response.write_text(json.dumps({"check_runs": check_runs}))
    output = tmp_path / "output"

    result = subprocess.run(
        ["bash", "--noprofile", "--norc", "-c", step["run"]],
        env={
            **os.environ,
            "PATH": f"{tools}:{os.environ['PATH']}",
            "REPOSITORY": "apache/airflow",
            "HEAD_SHA": "0" * 40,
            "CHECK_RUNS_RESPONSE": str(response),
            "GITHUB_OUTPUT": str(output),
            "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
        },
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert output.read_text() == f"run-needed={run_needed}\n"
