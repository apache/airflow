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
# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "playwright>=1.49",
#     "pyyaml",
#     "rich",
# ]
# ///
"""
Add the GitHub trusted publisher of the provider PyPI publish workflow to every provider project on PyPI.

PyPI has no API to manage the trusted publishers of an existing project, so this script fills in the
"Publishing" form of each project in a browser window, logged in as you. You log in yourself, with your
second factor; the script never sees your password. You must be an owner of each project.

The publisher it adds is the one ``.github/workflows/publish-providers-to-pypi.yml`` publishes as:
repository ``apache/airflow``, that workflow file, and the ``providers-pypi`` environment.

Run it from the repository root:

    uv run dev/configure_pypi_trusted_publishers.py --dry-run
    uv run dev/configure_pypi_trusted_publishers.py --only apache-airflow-providers-amazon
    uv run dev/configure_pypi_trusted_publishers.py

``--dry-run`` lists what it would change and needs no browser. Projects that already have the publisher
are skipped, so the script can be re-run after a failure. Projects are handled in alphabetical order;
``--start-from`` resumes at a given one. Providers in ``deprecated-providers/`` are handled only when
``--only`` names them. It uses Google Chrome; pass ``--channel chromium`` after
``uv run --with playwright playwright install chromium`` to use Playwright's browser.

PyPI limits how many trusted publishers one account may add in a period and answers further attempts with
HTTP 429 and a ``Retry-After`` header. The script then waits and retries the same project, unless PyPI
asks it to wait longer than ``--max-wait``; the limit can reset only once a day. When it gives up, after
``--max-rate-limit-retries`` waits or a too-long one, it stops and prints the command that resumes
where it stopped, with the same selection of projects.
"""

from __future__ import annotations

import argparse
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from rich.console import Console

console = Console()

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPI = "https://pypi.org"

OWNER = "apache"
REPOSITORY = "airflow"
WORKFLOW = "publish-providers-to-pypi.yml"
ENVIRONMENT = "providers-pypi"

REAUTHENTICATION_FORM = "form[action='/account/reauthenticate/']"


@dataclass
class Report:
    added: list[str] = field(default_factory=list)
    present: list[str] = field(default_factory=list)
    not_on_pypi: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)


class RateLimited(Exception):
    """PyPI refused the change because the account added too many trusted publishers recently."""

    def __init__(self, retry_after: float | None):
        super().__init__("PyPI rate limit: too many trusted publisher registrations")
        self.retry_after = retry_after


def find_distributions(only: list[str], start_from: str | None) -> list[str]:
    """
    Return, sorted by name, the distribution names of the providers that are released to PyPI.

    Deprecated providers are included only when ``only`` names them.
    """
    names = []
    for folder in ("providers", "deprecated-providers"):
        for provider_yaml in (REPO_ROOT / folder).rglob("provider.yaml"):
            if "node_modules" in provider_yaml.parts:
                continue
            data = yaml.safe_load(provider_yaml.read_text())
            name = data["package-name"]
            if data.get("state") == "ready" and (folder == "providers" or name in only):
                names.append(name)
    names.sort()
    if start_from:
        if start_from not in names:
            raise SystemExit(f"Not a released provider distribution: {start_from}")
        names = [name for name in names if name >= start_from]
    if only:
        unknown = sorted(set(only) - set(names))
        if unknown:
            raise SystemExit(f"Not a released provider distribution: {', '.join(unknown)}")
        names = [name for name in names if name in only]
    return names


def is_on_pypi(name: str) -> bool:
    try:
        with urllib.request.urlopen(f"{PYPI}/pypi/{name}/json", timeout=30):
            return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def publishing_url(name: str) -> str:
    return f"{PYPI}/manage/project/{name}/settings/publishing/"


def is_authentication_needed(page) -> bool:
    """
    Whether PyPI shows its login page or its password prompt.

    The prompt, due 30 minutes after the last password entry, replaces the page without changing its URL.
    """
    return "/account/login" in page.url or page.locator(REAUTHENTICATION_FORM).count() > 0


def open_authenticated(page, url: str):
    """Open the page, letting the user log in or confirm the password first; return its response."""
    response = page.goto(url)
    while is_authentication_needed(page):
        console.input(
            "[yellow]PyPI asks you to log in or confirm your password in the browser. "
            "Do it there, then press Enter here.[/]"
        )
        response = page.goto(url)
    return response


def parse_retry_after(value: str | None) -> float | None:
    """Seconds from a ``Retry-After`` header given in seconds; None if absent or given as a date."""
    try:
        return max(float(value), 0.0) if value else None
    except ValueError:
        return None


def is_rate_limited(page, status: int | None) -> bool:
    if status == 429:
        return True
    return "too many" in page.locator("body").inner_text().lower()


def is_publisher_listed(publishers: list[str]) -> bool:
    """
    Whether one of the publishers, given as PyPI's ``Label: value`` lines, is this workflow's.

    The case of repository and environment names is ignored, as PyPI does.
    """
    for publisher in publishers:
        details = {
            label.strip(): value.strip()
            for label, _, value in (line.partition(":") for line in publisher.splitlines())
        }
        if (
            details.get("Repository", "").lower() == f"{OWNER}/{REPOSITORY}"
            and details.get("Workflow") == WORKFLOW
            and details.get("Environment name", "").lower() == ENVIRONMENT
        ):
            return True
    return False


def has_publisher(page) -> bool:
    """Whether the project's publisher list shows this workflow's GitHub publisher."""
    return is_publisher_listed(page.locator("table.table--publisher-list tbody td small").all_inner_texts())


def submit_publisher(page) -> None:
    form = page.locator("form").filter(has=page.locator("input[name='workflow_filename']")).first
    form.locator("input[name='owner']").fill(OWNER)
    form.locator("input[name='repository']").fill(REPOSITORY)
    form.locator("input[name='workflow_filename']").fill(WORKFLOW)
    form.locator("input[name='environment']").fill(ENVIRONMENT)
    with page.expect_response(lambda r: r.request.method == "POST") as response_info:
        form.locator("[type='submit']").first.click()
    response = response_info.value
    page.wait_for_load_state("load")
    if is_rate_limited(page, response.status):
        raise RateLimited(parse_retry_after(response.headers.get("retry-after")))


def add_publisher(page, name: str) -> None:
    submit_publisher(page)
    while is_authentication_needed(page):
        # PyPI drops the form that it answers with a password prompt.
        open_authenticated(page, publishing_url(name))
        submit_publisher(page)
    if not has_publisher(page):
        errors = page.locator(".notification-bar--danger, .form-errors, .form-error").all_inner_texts()
        raise RuntimeError("; ".join(e.strip() for e in errors if e.strip()) or "the publisher is not listed")


def configure(page, name: str, report: Report) -> None:
    url = publishing_url(name)
    response = open_authenticated(page, url)
    if response is not None and response.status == 429:
        raise RateLimited(parse_retry_after(response.headers.get("retry-after")))
    if response is not None and response.status in (403, 404):
        report.failed[name] = f"HTTP {response.status}: are you an owner of the project?"
        return
    if has_publisher(page):
        report.present.append(name)
        console.print(f"[green]present[/] {name}")
        return
    add_publisher(page, name)
    report.added.append(name)
    console.print(f"[green]added[/]   {name}")


def print_report(report: Report) -> None:
    console.print(
        f"\nAdded: {len(report.added)}, already present: {len(report.present)}, "
        f"not on PyPI: {len(report.not_on_pypi)}, failed: {len(report.failed)}"
    )
    for name in report.not_on_pypi:
        console.print(f"  [yellow]not on PyPI[/] {name}: add a pending publisher before its first release")
    for name, reason in report.failed.items():
        console.print(f"  [red]failed[/] {name}: {reason}")


def build_resume_options(names: list[str], stopped_at: str, only: list[str]) -> str:
    """Return the options that select the projects left to configure, and no others."""
    if only:
        return f"--only {' '.join(names[names.index(stopped_at) :])}"
    return f"--start-from {stopped_at}"


def process(page, names: list[str], report: Report, args: argparse.Namespace) -> str | None:
    """Configure each project in turn; return the project it stopped at, if it did not finish."""
    for name in names:
        wait = args.rate_limit_wait
        for attempt in range(args.max_rate_limit_retries + 1):
            try:
                configure(page, name, report)
            except RateLimited as e:
                if attempt == args.max_rate_limit_retries:
                    console.print(f"[red]rate limited[/] {name}: giving up after {attempt} waits")
                    return name
                delay = e.retry_after if e.retry_after is not None else wait
                wait *= 2
                if delay > args.max_wait:
                    console.print(
                        f"[red]rate limited[/] {name}: PyPI asks to wait {delay / 3600:.1f} h, "
                        f"longer than --max-wait ({args.max_wait / 60:.0f} min)"
                    )
                    return name
                console.print(
                    f"[yellow]rate limited[/] {name}: PyPI asks to try again later; "
                    f"waiting {delay / 60:.1f} min (Ctrl-C stops)"
                )
                try:
                    time.sleep(delay)
                except KeyboardInterrupt:
                    return name
                continue
            except KeyboardInterrupt:
                return name
            except Exception as e:
                report.failed[name] = str(e).splitlines()[0]
                console.print(f"[red]failed[/]  {name}: {report.failed[name]}")
            break
        time.sleep(args.delay)
    return None


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--only",
        nargs="+",
        default=[],
        metavar="DISTRIBUTION",
        help="configure only these distributions, e.g. apache-airflow-providers-amazon",
    )
    parser.add_argument("--dry-run", action="store_true", help="list the projects without opening a browser")
    parser.add_argument("--channel", default="chrome", help="Playwright browser channel (default: chrome)")
    parser.add_argument(
        "--profile-dir",
        type=Path,
        default=Path.home() / ".cache" / "airflow-pypi-trusted-publishers",
        help="browser profile, which keeps your PyPI login between runs",
    )
    parser.add_argument(
        "--start-from",
        metavar="DISTRIBUTION",
        help="skip the distributions that sort before this one, e.g. apache-airflow-providers-google",
    )
    parser.add_argument("--delay", type=float, default=1.0, help="seconds to wait between projects")
    parser.add_argument(
        "--rate-limit-wait",
        type=float,
        default=600.0,
        help="seconds to wait after HTTP 429 when PyPI sends no Retry-After; doubles on each retry",
    )
    parser.add_argument(
        "--max-rate-limit-retries",
        type=int,
        default=3,
        help="rate-limit waits for one project before the script stops (default: 3)",
    )
    parser.add_argument(
        "--max-wait",
        type=float,
        default=3600.0,
        help="stop instead of waiting when PyPI asks to wait longer than this many seconds (default: 3600)",
    )
    args = parser.parse_args()

    names = find_distributions(args.only, args.start_from)
    report = Report()
    on_pypi = []
    for name in names:
        if is_on_pypi(name):
            on_pypi.append(name)
        else:
            report.not_on_pypi.append(name)
    console.print(
        f"{len(names)} provider distributions, {len(on_pypi)} on PyPI. Publisher to add: "
        f"{OWNER}/{REPOSITORY}, workflow {WORKFLOW}, environment {ENVIRONMENT}."
    )

    if args.dry_run:
        for name in on_pypi:
            console.print(f"  would configure {publishing_url(name)}")
        print_report(report)
        return 0

    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        context = playwright.chromium.launch_persistent_context(
            str(args.profile_dir), channel=args.channel, headless=False
        )
        page = context.pages[0] if context.pages else context.new_page()
        open_authenticated(page, f"{PYPI}/manage/projects/")
        stopped_at = process(page, on_pypi, report, args)
        context.close()

    print_report(report)
    if stopped_at:
        console.print(
            f"\n[yellow]Stopped at {stopped_at}.[/] Resume with:\n"
            f"  uv run dev/configure_pypi_trusted_publishers.py "
            f"{build_resume_options(on_pypi, stopped_at, args.only)}",
            soft_wrap=True,
        )
        return 1
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main())
