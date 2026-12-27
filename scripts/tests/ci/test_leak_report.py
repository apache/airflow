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

import importlib.util
import json
import sys
from datetime import date
from pathlib import Path

import pytest

MODULE_PATH = Path(__file__).resolve().parents[3] / "scripts" / "ci" / "leak_report.py"
RECORD_PATH = Path(__file__).resolve().parents[3] / "dev" / "test-health" / "leak-report.json"
RUN_URL = "https://github.com/apache/airflow/actions/runs/123456"


@pytest.fixture
def leak_report():
    module_name = "test_leak_report_module"
    sys.modules.pop(module_name, None)
    spec = importlib.util.spec_from_file_location(module_name, MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _record(**overrides):
    values = {"date": "2026-12-01", "run_url": RUN_URL, "verdict": "clean", "fix_prs": []}
    values.update(overrides)
    return values


def test_the_committed_record_is_valid(leak_report):
    leak_report.load_report(RECORD_PATH)


@pytest.mark.parametrize(
    ("record", "today", "expected_action"),
    [
        pytest.param(_record(), date(2026, 12, 29), None, id="clean-four-weeks-old"),
        pytest.param(_record(), date(2026, 12, 30), "due", id="clean-older-than-four-weeks"),
        pytest.param(_record(verdict="leaks-fixed", fix_prs=[1]), date(2026, 12, 2), None, id="fixed-recent"),
        pytest.param(_record(verdict="leaks-found", fix_prs=[1]), date(2026, 12, 2), "unfixed", id="found"),
        pytest.param(_record(verdict="leaks-found"), date(2026, 12, 2), "unfixed", id="found-no-fix-yet"),
    ],
)
def test_get_reminder(leak_report, record, today, expected_action):
    message = leak_report.get_reminder(leak_report.LeakReport.from_dict(record), today)

    if expected_action is None:
        assert message is None
    elif expected_action == "due":
        assert "diagnosis is due" in message
        assert f"<{RUN_URL}|2026-12-01>" in message
    else:
        assert "are not recorded as fixed" in message


def test_reminder_says_how_to_run_and_record_the_diagnosis(leak_report):
    message = leak_report.get_reminder(leak_report.LeakReport.from_dict(_record()), date(2027, 2, 1))

    assert "`diagnose test stalls`" in message
    assert "python3 scripts/ci/leak_report.py record" in message
    assert leak_report.DOCS_URL in message
    assert '"' not in message


@pytest.mark.parametrize(
    "record",
    [
        pytest.param(_record(date="yesterday"), id="bad-date"),
        pytest.param(_record(run_url="https://example.com/actions/runs/1"), id="foreign-run-url"),
        pytest.param(_record(run_url=f"{RUN_URL}|<!channel>"), id="run-url-with-slack-markup"),
        pytest.param(_record(verdict="fine"), id="unknown-verdict"),
        pytest.param(_record(fix_prs=["#1"]), id="pr-not-a-number"),
        pytest.param(_record(fix_prs=[True]), id="pr-is-a-bool"),
        pytest.param(_record(verdict="leaks-fixed"), id="fixed-without-prs"),
        pytest.param({**_record(), "note": "free text"}, id="extra-key"),
    ],
)
def test_invalid_records_are_refused(leak_report, record):
    with pytest.raises(leak_report.InvalidRecordError):
        leak_report.LeakReport.from_dict(record)


def test_check_writes_the_workflow_outputs(leak_report, tmp_path, monkeypatch):
    record = tmp_path / "leak-report.json"
    record.write_text(json.dumps(_record()))
    output = tmp_path / "github-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    assert leak_report.main(["--record", str(record), "check", "--today", "2027-01-15"]) == 0

    lines = output.read_text().splitlines()
    assert lines[0] == "action=remind"
    assert lines[1].startswith("message=:test_tube: Test stall and leak diagnosis is due")


def test_check_fails_on_an_invalid_record(leak_report, tmp_path):
    record = tmp_path / "leak-report.json"
    record.write_text(json.dumps(_record(verdict="fine")))

    assert leak_report.main(["--record", str(record), "check"]) == 1


def test_record_writes_a_record_that_check_accepts(leak_report, tmp_path):
    record = tmp_path / "leak-report.json"

    leak_report.main(
        [
            "--record",
            str(record),
            "record",
            "--verdict",
            "leaks-fixed",
            "--run-url",
            RUN_URL,
            "--fix-pr",
            "78932",
            "--date",
            "2026-12-20",
        ]
    )

    assert json.loads(record.read_text()) == {
        "date": "2026-12-20",
        "run_url": RUN_URL,
        "verdict": "leaks-fixed",
        "fix_prs": [78932],
    }
    assert leak_report.get_reminder(leak_report.load_report(record), date(2026, 12, 21)) is None
