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
# requires-python = ">=3.11"
# ///
"""
Watch CI job durations on ``main`` and warn when they creep above the recent trend.

Motivation: CI run times can drift upwards slowly (new tests, slower runners,
queue pressure) and nobody notices until a job starts timing out. This script
fetches the recent completed runs of the main CI workflow, computes the wall-clock
duration of each run and of each individual job, and compares the latest run(s)
against a robust baseline built from the preceding runs. When the latest duration
is meaningfully above that baseline it emits a warning so regressions are caught
early rather than at the timeout cliff.

The baseline is the *median* of the preceding window (robust to the odd slow run),
and a regression is only flagged when the latest median exceeds the baseline by
both a relative margin (``REL_THRESHOLD``) and an absolute floor
(``MIN_ABS_INCREASE_MINUTES`` / ``JOB_MIN_ABS_INCREASE_MINUTES``) so short jobs
with noisy timings do not trigger spurious alerts.

Per-job alerts have a third gate, because a median over the latest window still
reports a job that had two slow nights and then recovered. With
``JOB_REQUIRE_SUSTAINED`` (the default) *every* run in the latest window must clear
the relative threshold on its own, not just their median, so a blip that has already
passed is not announced as a regression (:func:`is_sustained`).

Steps that build, pull or push images (``IMAGE_WORK_STEP_PREFIXES`` — preparing the
CI/PROD image in a test job, and the build+push of the image-cache jobs) occasionally
balloon on a one-off cache miss, so their time is *excluded* from the run and per-job
durations used for the trend above. That same image time is instead watched on its own
and only reported when it has stayed slow for longer than ``IMAGE_BUILD_PERSISTENCE_DAYS``
(so a single slow night never alerts).

Environment variables (required):
  GITHUB_REPOSITORY  - Owner/repo (e.g. apache/airflow)
  GITHUB_TOKEN       - GitHub token for API access (used by ``gh``)

Environment variables (optional):
  WORKFLOW_NAME             - Workflow file to query (default: ci-amd.yml)
  BRANCH                    - Branch to filter runs (default: main)
  EVENT                     - Trigger event to restrict runs to, e.g. "schedule"; the main
                              post-merge canaries. Empty string = all events (default: schedule)
  MAX_RUNS                  - Window of completed runs to analyze (default: 25)
  LATEST_RUNS               - Most-recent runs compared against the baseline (default: 1)
  MIN_BASELINE_RUNS         - Minimum baseline runs needed to compute a trend (default: 5)
  REL_THRESHOLD             - Relative increase over baseline to flag, e.g. 0.25 = 25% (default: 0.25)
  MIN_ABS_INCREASE_MINUTES  - Absolute floor for the overall-run alert (default: 5)
  JOB_MIN_ABS_INCREASE_MINUTES - Absolute floor for per-job alerts (default: 3)
  JOB_REQUIRE_SUSTAINED     - Require every run in the latest window to be above the
                              relative threshold, not just their median ("true"/"false",
                              default: true)
  IMAGE_BUILD_PERSISTENCE_DAYS - Only report a slow image build once it has stayed
                              elevated for at least this many days (default: 2)
  MAX_LATEST_RUN_AGE_DAYS   - Skip the analysis when the newest usable run is older than
                              this many days (default: 3)
  ANALYZE_JOBS              - Whether to fetch per-job durations ("true"/"false", default: true)
  ONLY_SUCCESSFUL           - Only consider runs that concluded "success" (default: true)
  SLACK_CHANNEL             - Slack channel for the message payload (default: internal-airflow-ci-cd)
  OUTPUT_FILE               - Path for the Slack message output (default: slack-message.json)
  GITHUB_OUTPUT             - Path to GitHub Actions output file
  GITHUB_STEP_SUMMARY       - Path to GitHub Actions step summary file
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

ISO_SUFFIX_Z = "Z"
# Steps that build, pull or push a Docker image rather than doing test/work. A change to
# an early image layer (an apt package, a Dockerfile line) invalidates every layer after
# it, so on the first run after such a merge these steps take multiples of their usual
# time - a one-off that must not read as a work-time regression. Their names come from
# .github/workflows/push-image-cache.yml and .github/actions/prepare_breeze_and_image.
IMAGE_WORK_STEP_PREFIXES = (
    "Prepare breeze & CI image",
    "Prepare breeze & PROD image",
    "Push CI ",
    "Push PROD ",
)
IMAGE_WORK_LABEL = "Image build, pull & push"


class JobDuration(TypedDict):
    duration: float
    image_work_duration: float | None


def env_float(name: str, default: float) -> float:
    """Read a float environment variable, falling back to ``default`` when unset/invalid."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        print(f"Invalid float for {name}={raw!r}; using default {default}", file=sys.stderr)
        return default


def env_int(name: str, default: int) -> int:
    """Read an int environment variable, falling back to ``default`` when unset/invalid."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        print(f"Invalid int for {name}={raw!r}; using default {default}", file=sys.stderr)
        return default


def env_bool(name: str, default: bool) -> bool:
    """Read a boolean environment variable ("true"/"false")."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def escape_slack_mrkdwn(text: str) -> str:
    """Escape special characters for Slack mrkdwn format."""
    text = text.replace("&", "&amp;")
    text = text.replace("<", "&lt;")
    text = text.replace(">", "&gt;")
    return text


def gh_api(endpoint: str, **kwargs: str) -> str | None:
    """Call GitHub API via gh CLI.

    Forces ``--method GET``: ``gh api`` defaults to POST whenever ``-f``
    parameters are present, which makes read-only endpoints (such as the
    workflow runs list) return 404.
    """
    cmd = ["gh", "api", "--method", "GET", endpoint]
    for key, value in kwargs.items():
        cmd.extend(["-f", f"{key}={value}"])
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        print(f"gh api error for {endpoint}: {result.stderr}", file=sys.stderr)
        return None
    return result.stdout.strip()


def parse_iso(timestamp: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp (with trailing ``Z``) to an aware datetime."""
    if not timestamp:
        return None
    try:
        # ``datetime.fromisoformat`` only learned to parse the ``Z`` suffix in 3.11.
        if timestamp.endswith(ISO_SUFFIX_Z):
            timestamp = timestamp[:-1] + "+00:00"
        return datetime.fromisoformat(timestamp)
    except ValueError:
        return None


def compute_run_age_days(run: dict, now: datetime) -> float | None:
    """Return how many days before *now* the run was created, or None if unparsable."""
    created = parse_iso(run.get("created_at"))
    if created is None:
        return None
    return (now - created).total_seconds() / 86400


def duration_seconds(start: str | None, end: str | None) -> float | None:
    """Return the number of seconds between two ISO timestamps, or None if unparsable."""
    start_dt = parse_iso(start)
    end_dt = parse_iso(end)
    if start_dt is None or end_dt is None:
        return None
    seconds = (end_dt - start_dt).total_seconds()
    if seconds < 0:
        return None
    return seconds


def median(values: list[float]) -> float:
    """Return the median of a non-empty list of values."""
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    if n % 2 == 1:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2


# How many recent runs the report shows per flagged job, and in its recent-runs list.
# Enough to see the swing a job normally has; more turns the Slack message into a table.
RECENT_VALUES_SHOWN = 8


def usual_range(values: list[float]) -> tuple[float, float]:
    """Return the middle half (25th-75th percentile, nearest rank) of ``values``.

    Reported as the band a job usually lands in. The middle half rather than min-max
    because a window that happens to contain one cache-cold 58-minute night would
    otherwise claim that night as "usual" and make the alert unreadable.
    """
    ordered = sorted(values)
    last = len(ordered) - 1
    return ordered[min(int(0.25 * len(ordered)), last)], ordered[min(int(0.75 * len(ordered)), last)]


def is_sustained(latest_values: list[float], baseline: float, rel_threshold: float) -> bool:
    """Whether *every* run in the latest window is itself above the relative threshold.

    The median of the latest window is not enough on its own. A job that ran 25m, 33m,
    34m has a latest median of 33m against a 25m baseline — but its most recent run was
    back at baseline, so the two slow nights were a blip, not a trend. Requiring each run
    in the window to clear the threshold is what separates that from a real regression,
    where every run after the change is slow (verified against 17 canary runs of
    2026-09-12..21: it keeps the constraints-check regressions and drops the DB-test and
    image-build blips).
    """
    return all(value >= baseline * (1 + rel_threshold) for value in latest_values)


def format_duration(seconds: float) -> str:
    """Format a duration in seconds as e.g. ``29m 41s``."""
    total = int(round(seconds))
    minutes, secs = divmod(total, 60)
    if minutes == 0:
        return f"{secs}s"
    return f"{minutes}m {secs:02d}s"


def format_duration_compact(seconds: float) -> str:
    """Format a duration for a series of many values, e.g. ``33m``.

    Whole minutes: a reader scanning a job's last runs is judging a swing of minutes,
    and the seconds turn the series into a wall of digits.
    """
    if seconds < 60:
        return f"{int(round(seconds))}s"
    return f"{int(round(seconds / 60))}m"


def format_duration_series(values: list[float]) -> str:
    """Render newest-first durations as ``33m · 31m · 42m``."""
    return " · ".join(format_duration_compact(value) for value in values)


def format_usual_range(band: tuple[float, float] | None) -> str:
    """Render a baseline band as ``, usually 16m 00s–23m 00s``, or nothing when absent."""
    if not band:
        return ""
    low, high = band
    return f", usually {format_duration(low)}–{format_duration(high)}"


def format_run_timestamp(created_at: str | None) -> str:
    """Format a run's start as ``Sep 21 13:58`` (UTC), or empty when unparsable."""
    started = parse_iso(created_at)
    return started.strftime("%b %d %H:%M") if started else ""


def adjusted_run_duration(run: dict) -> float:
    """A run's wall-clock with its image-build time removed, as the trend measures it.

    Runs carry the adjusted value once :func:`main` has their jobs; falling back to the
    raw wall-clock keeps the report readable when jobs were not fetched at all
    (``ANALYZE_JOBS=false``).
    """
    return run.get("adjusted_duration", run["duration"])


def format_duration_delta(seconds: float) -> str:
    """Format a duration delta with an explicit sign."""
    if seconds < 0:
        return f"-{format_duration(abs(seconds))}"
    return f"+{format_duration(seconds)}"


# Wall-clock shorter than this almost always means a run that was cancelled,
# skipped by selective checks, or never really executed the test matrix — not a
# representative "main build". Such runs would corrupt the duration baseline.
MIN_VALID_RUN_SECONDS = 120


def get_recent_runs(
    repo: str, workflow: str, branch: str, max_runs: int, only_successful: bool, event: str
) -> list[dict]:
    """Get recent completed workflow runs (newest first) with timing metadata.

    ``event`` (e.g. ``schedule``) restricts the result to a single trigger type so
    that PR runs targeting ``main`` are not mixed in with the post-merge canary
    runs. Pass an empty string to include every event.
    """
    # Over-fetch when filtering to success so we still end up with ~max_runs usable runs.
    per_page = max_runs * 2 if only_successful else max_runs
    per_page = min(per_page, 100)
    params = {
        "branch": branch,
        "per_page": str(per_page),
        "status": "completed",
    }
    if event:
        params["event"] = event
    output = gh_api(f"repos/{repo}/actions/workflows/{workflow}/runs", **params)
    if not output:
        return []
    try:
        data = json.loads(output)
    except json.JSONDecodeError:
        return []

    runs: list[dict] = []
    for run in data.get("workflow_runs", []):
        if only_successful and run.get("conclusion") != "success":
            continue
        seconds = duration_seconds(run.get("run_started_at"), run.get("updated_at"))
        if seconds is None or seconds < MIN_VALID_RUN_SECONDS:
            continue
        runs.append(
            {
                "id": run["id"],
                "run_number": run.get("run_number", "?"),
                "created_at": run.get("created_at", ""),
                "conclusion": run.get("conclusion", "unknown"),
                "event": run.get("event", "unknown"),
                "html_url": run.get("html_url", ""),
                "duration": seconds,
            }
        )
        if len(runs) >= max_runs:
            break
    return runs


def get_image_work_seconds(job: dict) -> float | None:
    """Return the total time a job spent building, pulling or pushing images.

    Summed rather than first-match: the cache-push jobs both build an image and push
    it in separate steps, and a test job can prepare a CI and a PROD image.
    """
    total: float | None = None
    for step in job.get("steps", []):
        if not step.get("name", "").startswith(IMAGE_WORK_STEP_PREFIXES):
            continue
        seconds = duration_seconds(step.get("started_at"), step.get("completed_at"))
        if seconds is not None:
            total = seconds if total is None else total + seconds
    return total


def calculate_work_duration(job_data: JobDuration) -> float:
    """Return a job's wall-clock with the image build/pull/push steps removed.

    Image work occasionally balloons — an invalidated early layer forces a full rebuild
    and a full re-push (minutes → tens of minutes) — which would otherwise inflate the
    job's total and flag a job that did not actually get slower. The duration trend
    should track the actual test/work time, so image work is discounted from it and
    watched separately by :func:`detect_image_build_regression`.
    """
    image_work = job_data["image_work_duration"] or 0.0
    return max(job_data["duration"] - image_work, 0.0)


def calculate_image_build_seconds(jobs: dict[str, JobDuration]) -> float | None:
    """Return a representative image-work duration for a run.

    Nearly every job prepares the same image, so the median image-work duration
    across the run's jobs is a robust single figure for that run (ignoring jobs
    that did no image work). The handful of cache-push jobs, which build and push
    rather than pull, sit far above that median and so do not move it. None when
    no job recorded any image work.
    """
    values = [job["image_work_duration"] for job in jobs.values() if job["image_work_duration"] is not None]
    if not values:
        return None
    return median(values)


# GitHub answers HTTP 502 for the jobs of a large run (ci-amd has ~250 jobs, each with its
# steps) when they are asked for 100 at a time; 30 per page loads reliably.
JOBS_PER_PAGE = 30
JOBS_FETCH_ATTEMPTS = 3
JOBS_FETCH_RETRY_DELAY_SECONDS = 10


def fetch_run_jobs(repo: str, run_id: int) -> list[dict] | None:
    """Return every job of a run from the REST API, or None when they could not be read."""
    cmd = [
        "gh",
        "api",
        "--method",
        "GET",
        "--paginate",
        "--slurp",
        f"repos/{repo}/actions/runs/{run_id}/jobs?per_page={JOBS_PER_PAGE}",
    ]
    for attempt in range(1, JOBS_FETCH_ATTEMPTS + 1):
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if result.returncode == 0:
            try:
                pages = json.loads(result.stdout)
            except json.JSONDecodeError:
                pages = None
            if isinstance(pages, list):
                return [job for page in pages for job in page.get("jobs", [])]
        print(
            f"Could not fetch jobs for run {run_id} (attempt {attempt}/{JOBS_FETCH_ATTEMPTS}): "
            f"{result.stderr.strip()}",
            file=sys.stderr,
        )
        if attempt < JOBS_FETCH_ATTEMPTS:
            time.sleep(JOBS_FETCH_RETRY_DELAY_SECONDS)
    return None


def get_run_jobs(repo: str, run_id: int) -> dict[str, JobDuration] | None:
    """Return a mapping of job name -> duration details for a single run.

    Only jobs that completed successfully are included, so that a job which was
    cancelled or skipped on a particular run does not pollute its duration trend.
    None when the run's jobs could not be read, which callers must not mistake for a
    run without jobs.
    """
    jobs = fetch_run_jobs(repo, run_id)
    if jobs is None:
        return None

    durations: dict[str, JobDuration] = {}
    for job in jobs:
        if job.get("conclusion") != "success":
            continue
        seconds = duration_seconds(job.get("started_at"), job.get("completed_at"))
        if seconds is None:
            continue
        name = job.get("name", "unknown")
        # A matrix can surface the same job name more than once per run; keep the longest.
        existing = durations.get(name)
        if existing is None or seconds > existing["duration"]:
            durations[name] = {
                "duration": seconds,
                "image_work_duration": get_image_work_seconds(job),
            }
    return durations


def detect_regression(
    latest_values: list[float],
    baseline_values: list[float],
    rel_threshold: float,
    min_abs_increase_seconds: float,
    require_sustained: bool = False,
) -> dict | None:
    """Compare latest durations against a baseline window.

    Returns a dict describing the regression when the latest median is above the
    baseline median by the relative threshold and the absolute floor — and, when
    ``require_sustained`` is set, when every run in the latest window clears the
    relative threshold too — else None.
    """
    if not latest_values or not baseline_values:
        return None
    latest = median(latest_values)
    baseline = median(baseline_values)
    increase = latest - baseline
    rel_increase = increase / baseline if baseline > 0 else 0.0
    if (
        increase >= min_abs_increase_seconds
        and rel_increase >= rel_threshold
        and (not require_sustained or is_sustained(latest_values, baseline, rel_threshold))
    ):
        return {
            "latest": latest,
            "baseline": baseline,
            "increase": increase,
            "rel_increase": rel_increase,
            "usual_range": usual_range(baseline_values),
        }
    return None


def fetch_run_jobs_map(repo: str, runs: list[dict]) -> dict[int, dict[str, JobDuration]]:
    """Fetch per-job durations once for every run, keyed by run id.

    Shared by the per-job trend, the overall-run image-build discount, and the
    image-build persistence check so the jobs of each run are fetched only once.
    A run whose jobs could not be read is left out of the map.
    """
    jobs_by_run_id: dict[int, dict[str, JobDuration]] = {}
    for run in runs:
        jobs = get_run_jobs(repo, run["id"])
        if jobs is None:
            print(f"Leaving run {run['id']} out of the job trends: its jobs could not be read.")
            continue
        jobs_by_run_id[run["id"]] = jobs
    return jobs_by_run_id


def analyze_jobs(
    jobs_by_run_id: dict[int, dict[str, JobDuration]],
    latest_runs: list[dict],
    baseline_runs: list[dict],
    min_baseline_runs: int,
    rel_threshold: float,
    min_abs_increase_seconds: float,
    require_sustained: bool,
) -> list[dict]:
    """Return the jobs whose latest duration regressed, image-build time excluded.

    The comparison uses :func:`calculate_work_duration` (wall-clock minus the image-build
    step) on both sides, so an occasional image rebuild spike does not flag a job
    that did not actually get slower. Each job must additionally have been slow on every
    run of the latest window (:func:`is_sustained`), so a job that has already recovered
    does not fill the report.
    """
    latest_job_durations: dict[str, list[float]] = {}
    for run in latest_runs:
        for name, job_data in jobs_by_run_id.get(run["id"], {}).items():
            latest_job_durations.setdefault(name, []).append(calculate_work_duration(job_data))

    baseline_job_durations: dict[str, list[float]] = {}
    for run in baseline_runs:
        for name, job_data in jobs_by_run_id.get(run["id"], {}).items():
            baseline_job_durations.setdefault(name, []).append(calculate_work_duration(job_data))

    regressions: list[dict] = []
    for name, latest_values in latest_job_durations.items():
        baseline_values = baseline_job_durations.get(name, [])
        if len(baseline_values) < min_baseline_runs:
            continue
        # "Slow on every run of the latest window" needs a value from every one of them: a run
        # whose jobs could not be read, or that did not run the job, would otherwise shrink
        # the window and let a single slow run pass as sustained.
        if require_sustained and len(latest_values) < len(latest_runs):
            continue
        regression = detect_regression(
            latest_values, baseline_values, rel_threshold, min_abs_increase_seconds, require_sustained
        )
        if regression:
            regression["job"] = name
            # Newest first, latest window then baseline: the reader sees the step the alert
            # is about with the run-to-run swing it stands out from underneath it.
            regression["recent_values"] = (latest_values + baseline_values)[:RECENT_VALUES_SHOWN]
            regressions.append(regression)

    regressions.sort(key=lambda r: r["rel_increase"], reverse=True)
    return regressions


def detect_image_build_regression(
    runs: list[dict],
    jobs_by_run_id: dict[int, dict[str, JobDuration]],
    latest_runs_count: int,
    min_baseline_runs: int,
    rel_threshold: float,
    min_abs_increase_seconds: float,
    persistence_days: float,
) -> dict | None:
    """Flag the image build only when it has been slow for longer than ``persistence_days``.

    Image-build time is discounted from every other trend precisely because it
    spikes on a one-off cache miss. A genuinely slow image (a bad base image, a
    heavier install) shows up as an elevation that *persists* across runs. So we
    compare each run's representative image-build time (:func:`calculate_image_build_seconds`)
    against a baseline drawn from the oldest runs in the window, then require an
    unbroken streak of elevated runs — starting at the most recent — that spans
    more than ``persistence_days``. A single slow night never alerts.
    """
    per_run: list[tuple[dict, float]] = []
    for run in runs:
        seconds = calculate_image_build_seconds(jobs_by_run_id.get(run["id"], {}))
        if seconds is not None:
            per_run.append((run, seconds))
    if len(per_run) < latest_runs_count + min_baseline_runs:
        return None

    # Baseline from the oldest runs in the window: a recent multi-day spike must not
    # contaminate the baseline it is being measured against.
    baseline = median([seconds for _, seconds in per_run[-min_baseline_runs:]])
    threshold = baseline * (1 + rel_threshold)

    streak: list[tuple[dict, float]] = []
    for run, seconds in per_run:  # newest first
        if seconds > threshold and (seconds - baseline) >= min_abs_increase_seconds:
            streak.append((run, seconds))
        else:
            break
    if not streak:
        return None

    newest_dt = parse_iso(streak[0][0].get("created_at"))
    oldest_dt = parse_iso(streak[-1][0].get("created_at"))
    if newest_dt is None or oldest_dt is None:
        return None
    span_seconds = (newest_dt - oldest_dt).total_seconds()
    if span_seconds < persistence_days * 86400:
        return None

    latest = median([seconds for _, seconds in streak])
    return {
        "latest": latest,
        "baseline": baseline,
        "increase": latest - baseline,
        "rel_increase": (latest - baseline) / baseline if baseline > 0 else 0.0,
        "elevated_runs": len(streak),
        "span_days": span_seconds / 86400,
    }


def format_slack_message(
    repo: str,
    workflow: str,
    branch: str,
    overall_regression: dict | None,
    job_regressions: list[dict],
    image_build_regression: dict | None,
    recent_runs: list[dict],
    rel_threshold: float,
    channel: str,
) -> dict:
    """Format the regression report as a Slack Block Kit message."""
    blocks: list[dict] = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": "⏱️ CI Duration Trend Alert"},
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"CI run times on *{escape_slack_mrkdwn(branch)}* "
                    f"(`{escape_slack_mrkdwn(workflow)}`) have risen above the recent trend "
                    f"(baseline = median of the preceding runs; threshold = "
                    f"+{int(rel_threshold * 100)}%). Image-build time is excluded from these "
                    f"durations and reported separately."
                ),
            },
        },
        {"type": "divider"},
    ]

    if image_build_regression:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        f"🐳 *CI image build slow for {image_build_regression['span_days']:.1f} days* "
                        f"(across {image_build_regression['elevated_runs']} runs) — not a one-off "
                        f"cache miss:\n"
                        f"• {IMAGE_WORK_LABEL}: "
                        f"{format_duration(image_build_regression['baseline'])} → "
                        f"*{format_duration(image_build_regression['latest'])}* "
                        f"(+{round(image_build_regression['rel_increase'] * 100, 1)}%)"
                    ),
                },
            }
        )

    if overall_regression:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        "*Overall run wall-clock regressed:*\n"
                        f"• Latest: *{format_duration(overall_regression['latest'])}*\n"
                        f"• Baseline: {format_duration(overall_regression['baseline'])}\n"
                        f"• Increase: *+{format_duration(overall_regression['increase'])}* "
                        f"(+{round(overall_regression['rel_increase'] * 100, 1)}%)"
                    ),
                },
            }
        )

    if job_regressions:
        lines = ["*Jobs that got slower (image build excluded, slow on every recent run):*"]
        for reg in job_regressions[:15]:
            lines.append(
                f"• *{escape_slack_mrkdwn(reg['job'])}* — "
                f"{format_duration(reg['baseline'])} → *{format_duration(reg['latest'])}* "
                f"(+{round(reg['rel_increase'] * 100, 1)}%"
                f"{format_usual_range(reg.get('usual_range'))})"
            )
            if reg.get("recent_values"):
                lines.append(
                    f"    _last runs (newest first): {format_duration_series(reg['recent_values'])}_"
                )
        text = "\n".join(lines)
        if len(text) > 2900:
            text = text[:2900] + "\n_...truncated_"
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": text}})
        if len(job_regressions) > 15:
            blocks.append(
                {
                    "type": "context",
                    "elements": [
                        {
                            "type": "mrkdwn",
                            "text": f"_...and {len(job_regressions) - 15} more slower jobs_",
                        }
                    ],
                }
            )

    if recent_runs:
        run_values = [adjusted_run_duration(run) for run in recent_runs]
        run_lines = [
            f"*Last {min(len(recent_runs), RECENT_VALUES_SHOWN)} runs "
            f"(image build excluded; median {format_duration(median(run_values))}"
            f"{format_usual_range(usual_range(run_values))}):*"
        ]
        for run in recent_runs[:RECENT_VALUES_SHOWN]:
            run_lines.append(
                f"• <{run['html_url']}|#{run['run_number']}> "
                f"{format_run_timestamp(run.get('created_at'))} — "
                f"{format_duration(adjusted_run_duration(run))} "
                f"(wall-clock {format_duration(run['duration'])})"
            )
        latest_run = recent_runs[0]
        blocks.append({"type": "divider"})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(run_lines)}})
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": (
                            f"<https://github.com/{repo}/actions/workflows/{workflow}"
                            f"?query=branch%3A{branch}|View {escape_slack_mrkdwn(workflow)} runs> | "
                            f"Latest: <{latest_run['html_url']}|Run #{latest_run['run_number']}> "
                            f"({format_duration(latest_run['duration'])})"
                        ),
                    }
                ],
            }
        )

    fallback_parts = []
    if overall_regression:
        fallback_parts.append(f"overall +{round(overall_regression['rel_increase'] * 100, 1)}%")
    if job_regressions:
        fallback_parts.append(f"{len(job_regressions)} slower job(s)")
    if image_build_regression:
        fallback_parts.append(f"image build slow {image_build_regression['span_days']:.1f}d")
    fallback = f"CI Duration Trend Alert on {branch}: " + ", ".join(fallback_parts)

    return {
        "channel": channel,
        "unfurl_links": False,
        "unfurl_media": False,
        "text": fallback,
        "blocks": blocks,
    }


def write_step_summary(
    workflow: str,
    branch: str,
    overall_regression: dict | None,
    job_regressions: list[dict],
    image_build_regression: dict | None,
    recent_runs: list[dict],
    baseline_count: int,
) -> None:
    """Write a GitHub Actions step summary in markdown."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return

    lines = [
        "## ⏱️ CI Duration Trend",
        "",
        f"Workflow `{workflow}` on `{branch}` — baseline from {baseline_count} preceding runs. "
        "Image-build time is excluded from run/job durations and tracked separately. "
        "A job is only listed when every run in the latest window was slow, not just their median.",
        "",
    ]

    if image_build_regression:
        lines += [
            f"### 🐳 CI image build slow for {image_build_regression['span_days']:.1f} days",
            "",
            f"- {IMAGE_WORK_LABEL}: "
            f"**{format_duration(image_build_regression['latest'])}** "
            f"(baseline {format_duration(image_build_regression['baseline'])}, "
            f"+{round(image_build_regression['rel_increase'] * 100, 1)}%) "
            f"across {image_build_regression['elevated_runs']} runs",
            "",
        ]

    if overall_regression:
        lines += [
            "### ⚠️ Overall run regressed",
            "",
            f"- Latest: **{format_duration(overall_regression['latest'])}**",
            f"- Baseline: {format_duration(overall_regression['baseline'])}",
            f"- Increase: **+{format_duration(overall_regression['increase'])}** "
            f"(+{round(overall_regression['rel_increase'] * 100, 1)}%)",
            "",
        ]
    else:
        lines += ["### ✅ Overall run within trend", ""]

    if job_regressions:
        lines += [
            "### ⚠️ Slower jobs",
            "",
            "| Job | Baseline | Latest | Increase | Usually | Last runs (newest first) |",
            "|-----|----------|--------|----------|---------|--------------------------|",
        ]
        for reg in job_regressions[:25]:
            low, high = reg.get("usual_range") or (0.0, 0.0)
            lines.append(
                f"| {reg['job']} | {format_duration(reg['baseline'])} | "
                f"{format_duration(reg['latest'])} | +{round(reg['rel_increase'] * 100, 1)}% | "
                f"{format_duration(low)}–{format_duration(high)} | "
                f"{format_duration_series(reg.get('recent_values', []))} |"
            )
        lines.append("")
    else:
        lines += ["### ✅ No individual job regressed", ""]

    if recent_runs:
        lines += [
            "### Recent run durations",
            "",
            "| Run | Started (UTC) | Image build excluded | Wall-clock |",
            "|-----|---------------|----------------------|------------|",
        ]
        for run in recent_runs[:15]:
            lines.append(
                f"| [#{run['run_number']}]({run['html_url']}) | "
                f"{format_run_timestamp(run.get('created_at'))} | "
                f"{format_duration(adjusted_run_duration(run))} | "
                f"{format_duration(run['duration'])} |"
            )
        lines.append("")

    with open(summary_path, "a") as f:
        f.write("\n".join(lines))


def main() -> None:
    repo = os.environ.get("GITHUB_REPOSITORY", "apache/airflow")
    workflow = os.environ.get("WORKFLOW_NAME", "ci-amd.yml")
    branch = os.environ.get("BRANCH", "main")
    event = os.environ.get("EVENT", "schedule")
    max_runs = env_int("MAX_RUNS", 25)
    latest_runs_count = env_int("LATEST_RUNS", 1)
    min_baseline_runs = env_int("MIN_BASELINE_RUNS", 5)
    rel_threshold = env_float("REL_THRESHOLD", 0.25)
    min_abs_increase_seconds = env_float("MIN_ABS_INCREASE_MINUTES", 5.0) * 60
    job_min_abs_increase_seconds = env_float("JOB_MIN_ABS_INCREASE_MINUTES", 3.0) * 60
    job_require_sustained = env_bool("JOB_REQUIRE_SUSTAINED", True)
    image_build_persistence_days = env_float("IMAGE_BUILD_PERSISTENCE_DAYS", 2.0)
    max_latest_run_age_days = env_float("MAX_LATEST_RUN_AGE_DAYS", 3.0)
    do_analyze_jobs = env_bool("ANALYZE_JOBS", True)
    only_successful = env_bool("ONLY_SUCCESSFUL", True)
    channel = os.environ.get("SLACK_CHANNEL", "internal-airflow-ci-cd")
    output_file = Path(os.environ.get("OUTPUT_FILE", "slack-message.json"))

    event_label = event or "all events"
    print(f"Analyzing CI durations for {repo} ({workflow} on {branch}, event={event_label})")
    print(f"Window: up to {max_runs} completed runs; latest {latest_runs_count} vs baseline.")

    runs = get_recent_runs(repo, workflow, branch, max_runs, only_successful, event)
    # A degraded Actions API can return an old page of runs, and without this check its
    # weeks-old durations were reported as "latest" and raised a false alert.
    newest_age_days = compute_run_age_days(runs[0], datetime.now(UTC)) if runs else None
    if newest_age_days is not None and newest_age_days > max_latest_run_age_days:
        print(
            f"::warning::The newest usable run (#{runs[0]['run_number']}) is "
            f"{newest_age_days:.1f} days old, over MAX_LATEST_RUN_AGE_DAYS={max_latest_run_age_days:g}: "
            f"the run listing is stale or {branch} has had no usable run since. Skipping."
        )
        _write_outputs(False, False, 0, False)
        sys.exit(0)
    if len(runs) < latest_runs_count + min_baseline_runs:
        print(
            f"Not enough runs to establish a trend "
            f"(found {len(runs)}, need {latest_runs_count + min_baseline_runs}). Skipping."
        )
        _write_outputs(False, False, 0, False)
        sys.exit(0)

    latest_runs = runs[:latest_runs_count]
    baseline_runs = runs[latest_runs_count:]
    print(f"Latest runs: {len(latest_runs)}; baseline runs: {len(baseline_runs)}.")

    # Fetch each run's jobs once: they feed the image-build discount below, the
    # per-job trend, and the image-build persistence check.
    jobs_by_run_id = fetch_run_jobs_map(repo, runs) if do_analyze_jobs else {}

    def calculate_adjusted_run_duration(run: dict) -> float:
        """Run wall-clock with the image-build component of its critical path removed."""
        image_build = calculate_image_build_seconds(jobs_by_run_id.get(run["id"], {})) or 0.0
        return max(run["duration"] - image_build, 0.0)

    # Stored on the run so the report can show the same figure the trend is measured on.
    for run in runs:
        run["adjusted_duration"] = calculate_adjusted_run_duration(run)

    overall_regression = detect_regression(
        [adjusted_run_duration(r) for r in latest_runs],
        [adjusted_run_duration(r) for r in baseline_runs],
        rel_threshold,
        min_abs_increase_seconds,
    )
    if overall_regression:
        print(
            f"Overall regression (image build excluded): "
            f"{format_duration(overall_regression['baseline'])} -> "
            f"{format_duration(overall_regression['latest'])} "
            f"(+{round(overall_regression['rel_increase'] * 100, 1)}%)"
        )
    else:
        print("Overall run duration is within the recent trend.")

    job_regressions: list[dict] = []
    image_build_regression: dict | None = None
    if do_analyze_jobs:
        job_regressions = analyze_jobs(
            jobs_by_run_id,
            latest_runs,
            baseline_runs,
            min_baseline_runs,
            rel_threshold,
            job_min_abs_increase_seconds,
            job_require_sustained,
        )
        print(f"Jobs that regressed: {len(job_regressions)}")

        image_build_regression = detect_image_build_regression(
            runs,
            jobs_by_run_id,
            latest_runs_count,
            min_baseline_runs,
            rel_threshold,
            job_min_abs_increase_seconds,
            image_build_persistence_days,
        )
        if image_build_regression:
            print(
                f"Image build slow for {image_build_regression['span_days']:.1f} days: "
                f"{format_duration(image_build_regression['baseline'])} -> "
                f"{format_duration(image_build_regression['latest'])}"
            )
        else:
            print("Image build within trend (or not slow long enough to report).")

    has_regression = bool(overall_regression) or bool(job_regressions) or bool(image_build_regression)

    if has_regression:
        slack_message = format_slack_message(
            repo,
            workflow,
            branch,
            overall_regression,
            job_regressions,
            image_build_regression,
            runs,
            rel_threshold,
            channel,
        )
        output_file.write_text(json.dumps(slack_message, indent=2))
        print(f"Slack message written to: {output_file}")
    else:
        print("No regression detected; no Slack message written.")

    write_step_summary(
        workflow,
        branch,
        overall_regression,
        job_regressions,
        image_build_regression,
        runs,
        len(baseline_runs),
    )
    _write_outputs(
        has_regression, bool(overall_regression), len(job_regressions), bool(image_build_regression)
    )


def _write_outputs(
    has_regression: bool, overall_regression: bool, regressed_jobs: int, image_build_regression: bool
) -> None:
    """Write GitHub Actions outputs used to gate the Slack-notify step."""
    github_output = os.environ.get("GITHUB_OUTPUT")
    if not github_output:
        return
    with open(github_output, "a") as f:
        f.write(f"has-regression={str(has_regression).lower()}\n")
        f.write(f"overall-regression={str(overall_regression).lower()}\n")
        f.write(f"regressed-jobs={regressed_jobs}\n")
        f.write(f"image-build-regression={str(image_build_regression).lower()}\n")


if __name__ == "__main__":
    main()
