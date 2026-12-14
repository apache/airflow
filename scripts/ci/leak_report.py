#!/usr/bin/env python3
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
"""
Record when the test suite was last diagnosed for stalls and leaks, and decide whether to remind.

``record`` writes ``dev/test-health/leak-report.json`` after a diagnosis run. ``check`` is run daily by
``.github/workflows/test-leak-report-reminder.yml``: it asks for a reminder while the last diagnosis is
older than four weeks or found leaks that are not fixed yet. The reminder text is built from validated
fields only, because the workflow posts it to Slack.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

RECORD_PATH = Path(__file__).resolve().parents[2] / "dev" / "test-health" / "leak-report.json"
MAX_AGE_DAYS = 28
VERDICTS = ("clean", "leaks-found", "leaks-fixed")
RUN_URL = re.compile(r"https://github\.com/apache/airflow/actions/runs/\d+")
DOCS_URL = (
    "https://github.com/apache/airflow/blob/main/contributing-docs/testing/unit_tests.rst"
    "#diagnosing-test-stalls-and-leaks"
)
# The message lands in a double-quoted YAML string in the workflow, so it must not carry quotes or
# backslashes; "\n" is written as the two characters YAML turns into a line break.
_SAFE_MESSAGE = re.compile(r"[\w .,:;!?()<>|/#*`'+=@&%-]+")


class InvalidRecordError(ValueError):
    """The leak report record does not have the expected shape."""


@dataclass(frozen=True)
class LeakReport:
    date: date
    run_url: str | None
    verdict: str
    fix_prs: tuple[int, ...]

    @classmethod
    def from_dict(cls, data: object) -> LeakReport:
        if not isinstance(data, dict) or set(data) != {"date", "run_url", "verdict", "fix_prs"}:
            raise InvalidRecordError("expected exactly the keys date, run_url, verdict and fix_prs")
        try:
            run_date = date.fromisoformat(data["date"])
        except (TypeError, ValueError) as error:
            raise InvalidRecordError(f"date is not an ISO date: {data['date']!r}") from error
        run_url = data["run_url"]
        if run_url is not None and not (isinstance(run_url, str) and RUN_URL.fullmatch(run_url)):
            raise InvalidRecordError(f"run_url is not an apache/airflow Actions run: {run_url!r}")
        verdict = data["verdict"]
        if verdict not in VERDICTS:
            raise InvalidRecordError(f"verdict must be one of {', '.join(VERDICTS)}: {verdict!r}")
        fix_prs = data["fix_prs"]
        if not isinstance(fix_prs, list) or not all(
            isinstance(pr, int) and not isinstance(pr, bool) and pr > 0 for pr in fix_prs
        ):
            raise InvalidRecordError(f"fix_prs must be a list of PR numbers: {fix_prs!r}")
        if verdict == "leaks-fixed" and not fix_prs:
            raise InvalidRecordError("a leaks-fixed verdict needs the PRs that fixed the leaks")
        return cls(date=run_date, run_url=run_url, verdict=verdict, fix_prs=tuple(fix_prs))

    def to_dict(self) -> dict[str, object]:
        return {
            "date": self.date.isoformat(),
            "run_url": self.run_url,
            "verdict": self.verdict,
            "fix_prs": list(self.fix_prs),
        }


def load_report(path: Path) -> LeakReport:
    return LeakReport.from_dict(json.loads(path.read_text()))


def get_reminder(report: LeakReport, today: date, max_age_days: int = MAX_AGE_DAYS) -> str | None:
    """Return the reminder to post, or None when the last diagnosis is recent and left nothing unfixed."""
    age_days = (today - report.date).days
    ago = f"{age_days} day{'' if age_days == 1 else 's'} ago"
    how = (
        "Add the `diagnose test stalls` and `full tests needed` labels to a PR, read the `test-stalls-*` "
        "artifacts, fix what leaks, then record the run with `python3 scripts/ci/leak_report.py record`."
        f"\\n<{DOCS_URL}|How to run the diagnosis and read the report>"
    )
    last_run = f"<{report.run_url}|{report.date.isoformat()}>" if report.run_url else report.date.isoformat()
    if report.verdict == "leaks-found":
        prs = ", ".join(f"#{pr}" for pr in report.fix_prs) or "none yet"
        message = (
            f":test_tube: The test leaks found on {last_run} ({ago}) are not recorded as fixed "
            f"(fix PRs: {prs}). Once the fixes are merged, run the diagnosis again and record the result."
            f"\\n{how}"
        )
    elif age_days > max_age_days:
        message = (
            f":test_tube: Test stall and leak diagnosis is due: the last run was on {last_run}, "
            f"{ago} (verdict: {report.verdict}).\\n{how}"
        )
    else:
        return None
    if not _SAFE_MESSAGE.fullmatch(message.replace("\\n", " ")):
        raise InvalidRecordError("the reminder would contain characters that are not safe to post")
    return message


def _check(args: argparse.Namespace) -> int:
    report = load_report(args.record)
    today = date.fromisoformat(args.today) if args.today else datetime.now(UTC).date()
    message = get_reminder(report, today)
    outputs = {"action": "remind" if message else "none", "message": message or ""}
    if output_file := os.environ.get("GITHUB_OUTPUT"):
        with open(output_file, "a") as output:
            output.writelines(f"{key}={value}\n" for key, value in outputs.items())
    print(json.dumps(outputs, indent=2))
    return 0


def _record(args: argparse.Namespace) -> int:
    report = LeakReport.from_dict(
        {
            "date": args.date or datetime.now(UTC).date().isoformat(),
            "run_url": args.run_url,
            "verdict": args.verdict,
            "fix_prs": args.fix_pr or [],
        }
    )
    args.record.write_text(json.dumps(report.to_dict(), indent=2) + "\n")
    print(f"Recorded {report.verdict} diagnosis of {report.date.isoformat()} in {args.record}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--record", type=Path, default=RECORD_PATH, help="the leak report file")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="decide whether to remind; writes action and message")
    check.add_argument("--today", help="the date to check against (ISO), defaults to today in UTC")
    check.set_defaults(func=_check)
    record = commands.add_parser("record", help="record a diagnosis run")
    record.add_argument("--verdict", required=True, choices=VERDICTS)
    record.add_argument("--run-url", help="the CI run that ran the diagnosis; leave out for a local run")
    record.add_argument("--fix-pr", type=int, action="append", help="a PR that fixes a leak; repeatable")
    record.add_argument("--date", help="the date of the run (ISO), defaults to today in UTC")
    record.set_defaults(func=_record)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except InvalidRecordError as error:
        print(f"Invalid leak report: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
