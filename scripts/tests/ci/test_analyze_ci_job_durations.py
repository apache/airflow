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
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

MODULE_PATH = Path(__file__).resolve().parents[3] / "scripts" / "ci" / "analyze_ci_job_durations.py"


@pytest.fixture
def durations_module():
    module_name = "test_analyze_ci_job_durations_module"
    sys.modules.pop(module_name, None)
    spec = importlib.util.spec_from_file_location(module_name, MODULE_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestGhApi:
    def test_forces_get_method(self, durations_module):
        """`gh api` defaults to POST when -f is passed; we must force GET to avoid 404."""
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout="{}", stderr="")
        with patch.object(subprocess, "run", autospec=True, return_value=completed) as mock_run:
            durations_module.gh_api("repos/apache/airflow/actions/workflows/x/runs", branch="main")
        args = mock_run.call_args[0][0]
        assert "--method" in args
        assert args[args.index("--method") + 1] == "GET"


class TestParseIso:
    def test_parses_z_suffix(self, durations_module):
        dt = durations_module.parse_iso("2026-06-10T13:01:53Z")
        assert dt is not None
        assert dt.year == 2026 and dt.hour == 13

    def test_parses_offset(self, durations_module):
        dt = durations_module.parse_iso("2026-06-10T13:01:53+00:00")
        assert dt is not None

    def test_none_for_empty(self, durations_module):
        assert durations_module.parse_iso("") is None
        assert durations_module.parse_iso(None) is None

    def test_none_for_garbage(self, durations_module):
        assert durations_module.parse_iso("not-a-date") is None


class TestDurationSeconds:
    def test_computes_positive_duration(self, durations_module):
        seconds = durations_module.duration_seconds("2026-06-10T13:00:00Z", "2026-06-10T13:29:00Z")
        assert seconds == 29 * 60

    def test_none_when_unparsable(self, durations_module):
        assert durations_module.duration_seconds("bad", "2026-06-10T13:29:00Z") is None

    def test_none_when_negative(self, durations_module):
        """A clock skew / out-of-order pair must not produce a negative duration."""
        assert durations_module.duration_seconds("2026-06-10T13:29:00Z", "2026-06-10T13:00:00Z") is None


class TestMedian:
    def test_odd(self, durations_module):
        assert durations_module.median([3, 1, 2]) == 2

    def test_even(self, durations_module):
        assert durations_module.median([1, 2, 3, 4]) == 2.5


class TestFormatDuration:
    def test_minutes_and_seconds(self, durations_module):
        assert durations_module.format_duration(29 * 60 + 41) == "29m 41s"

    def test_seconds_only(self, durations_module):
        assert durations_module.format_duration(45) == "45s"

    def test_zero_pads_seconds(self, durations_module):
        assert durations_module.format_duration(60 + 5) == "1m 05s"


class TestFormatDurationDelta:
    def test_positive(self, durations_module):
        assert durations_module.format_duration_delta(60 + 5) == "+1m 05s"

    def test_negative(self, durations_module):
        assert durations_module.format_duration_delta(-(60 + 5)) == "-1m 05s"


class TestDetectRegression:
    def test_flags_regression_above_both_thresholds(self, durations_module):
        # baseline median ~1800s (30m), latest 2700s (45m) -> +50%, +15m
        regression = durations_module.detect_regression(
            latest_values=[2700],
            baseline_values=[1800, 1810, 1790, 1805, 1795],
            rel_threshold=0.25,
            min_abs_increase_seconds=300,
        )
        assert regression is not None
        assert regression["latest"] == 2700
        assert round(regression["rel_increase"], 2) == 0.5

    def test_no_regression_below_relative_threshold(self, durations_module):
        # +5% only — under the 25% relative threshold even though absolute is large
        regression = durations_module.detect_regression(
            latest_values=[6300],
            baseline_values=[6000, 6000, 6000, 6000, 6000],
            rel_threshold=0.25,
            min_abs_increase_seconds=300,
        )
        assert regression is None

    def test_no_regression_below_absolute_floor(self, durations_module):
        # +50% relative but only +60s absolute — under the 300s floor (noisy short job)
        regression = durations_module.detect_regression(
            latest_values=[180],
            baseline_values=[120, 120, 120, 120, 120],
            rel_threshold=0.25,
            min_abs_increase_seconds=300,
        )
        assert regression is None

    def test_robust_to_single_baseline_outlier(self, durations_module):
        # One slow baseline run should not move the median enough to mask a real regression.
        regression = durations_module.detect_regression(
            latest_values=[2700],
            baseline_values=[1800, 1800, 1800, 1800, 5000],
            rel_threshold=0.25,
            min_abs_increase_seconds=300,
        )
        assert regression is not None

    def test_empty_inputs(self, durations_module):
        assert durations_module.detect_regression([], [1, 2], 0.25, 300) is None
        assert durations_module.detect_regression([1], [], 0.25, 300) is None

    def test_a_recovered_blip_is_not_flagged(self, durations_module):
        """The 2026-09-22 MySQL 8.4:3.13 alert: 25m, 33m, 34m over a 25m baseline.

        The latest median is 33m, but the most recent run was already back at baseline —
        two slow nights, not a regression.
        """
        regression = durations_module.detect_regression(
            latest_values=[1500, 1980, 2040],
            baseline_values=[1440, 1500, 1560, 1440, 1500, 1500, 1620],
            rel_threshold=0.25,
            min_abs_increase_seconds=360,
            require_sustained=True,
        )
        assert regression is None

    def test_a_sustained_climb_is_flagged(self, durations_module):
        """The same window's Deps 3.10 alert: 31m, 33m, 27m over an 18m baseline."""
        regression = durations_module.detect_regression(
            latest_values=[1860, 1980, 1620],
            baseline_values=[960, 1020, 1080, 1080, 1380, 1020, 960],
            rel_threshold=0.25,
            min_abs_increase_seconds=360,
            require_sustained=True,
        )
        assert regression is not None
        assert regression["latest"] == 1860

    def test_the_same_blip_is_flagged_without_the_sustained_gate(self, durations_module):
        """Guards the gate itself: the blip clears the margin and the floor on its own."""
        regression = durations_module.detect_regression(
            latest_values=[1500, 1980, 2040],
            baseline_values=[1440, 1500, 1560, 1440, 1500, 1500, 1620],
            rel_threshold=0.25,
            min_abs_increase_seconds=360,
        )
        assert regression is not None

    def test_reports_the_usual_range(self, durations_module):
        regression = durations_module.detect_regression(
            latest_values=[2700],
            baseline_values=[1500, 1700, 1800, 1900, 2000],
            rel_threshold=0.25,
            min_abs_increase_seconds=300,
        )
        assert regression is not None
        assert regression["usual_range"] == (1700, 1900)


class TestUsualRange:
    def test_middle_half_of_the_values(self, durations_module):
        assert durations_module.usual_range([10, 20, 30, 40]) == (20, 40)

    def test_excludes_a_single_extreme(self, durations_module):
        """A cache-cold 58-minute night must not be reported as part of the usual band."""
        low, high = durations_module.usual_range([16, 17, 18, 18, 17, 16, 58])
        assert (low, high) == (16, 18)

    def test_single_value(self, durations_module):
        assert durations_module.usual_range([42]) == (42, 42)


class TestIsSustained:
    def test_true_when_every_run_is_above_the_threshold(self, durations_module):
        assert durations_module.is_sustained([1860, 1980, 1620], 1080, 0.25) is True

    def test_false_when_one_run_is_back_at_baseline(self, durations_module):
        assert durations_module.is_sustained([1500, 1980, 2040], 1500, 0.25) is False

    def test_true_for_a_single_latest_run(self, durations_module):
        assert durations_module.is_sustained([2000], 1000, 0.25) is True


class TestGetRecentRuns:
    def _runs_payload(self):
        return json.dumps(
            {
                "workflow_runs": [
                    {
                        "id": 2,
                        "run_number": 102,
                        "conclusion": "success",
                        "event": "schedule",
                        "html_url": "https://example/2",
                        "run_started_at": "2026-06-10T13:00:00Z",
                        "updated_at": "2026-06-10T13:45:00Z",
                    },
                    {
                        "id": 1,
                        "run_number": 101,
                        "conclusion": "failure",
                        "event": "schedule",
                        "html_url": "https://example/1",
                        "run_started_at": "2026-06-09T13:00:00Z",
                        "updated_at": "2026-06-09T13:30:00Z",
                    },
                    {
                        # A cancelled/skipped run with a near-zero wall-clock must be dropped
                        # so it cannot drag the baseline down.
                        "id": 3,
                        "run_number": 103,
                        "conclusion": "success",
                        "event": "schedule",
                        "html_url": "https://example/3",
                        "run_started_at": "2026-06-10T14:00:00Z",
                        "updated_at": "2026-06-10T14:00:30Z",
                    },
                ]
            }
        )

    def test_filters_to_successful_and_computes_duration(self, durations_module):
        with patch.object(durations_module, "gh_api", autospec=True, return_value=self._runs_payload()):
            runs = durations_module.get_recent_runs(
                "apache/airflow", "ci-amd.yml", "main", max_runs=25, only_successful=True, event="schedule"
            )
        # Only the 45-minute successful run survives: the failure and the 30s run are dropped.
        assert len(runs) == 1
        assert runs[0]["id"] == 2
        assert runs[0]["duration"] == 45 * 60

    def test_includes_failures_when_not_filtering(self, durations_module):
        with patch.object(durations_module, "gh_api", autospec=True, return_value=self._runs_payload()):
            runs = durations_module.get_recent_runs(
                "apache/airflow", "ci-amd.yml", "main", max_runs=25, only_successful=False, event="schedule"
            )
        # The failure is kept, but the 30s run is still dropped as non-representative.
        assert len(runs) == 2
        assert {r["id"] for r in runs} == {1, 2}

    def test_passes_event_to_api(self, durations_module):
        with patch.object(
            durations_module, "gh_api", autospec=True, return_value=self._runs_payload()
        ) as mock_api:
            durations_module.get_recent_runs(
                "apache/airflow", "ci-amd.yml", "main", max_runs=25, only_successful=True, event="schedule"
            )
        assert mock_api.call_args.kwargs.get("event") == "schedule"

    def test_omits_event_when_empty(self, durations_module):
        with patch.object(
            durations_module, "gh_api", autospec=True, return_value=self._runs_payload()
        ) as mock_api:
            durations_module.get_recent_runs(
                "apache/airflow", "ci-amd.yml", "main", max_runs=25, only_successful=True, event=""
            )
        assert "event" not in mock_api.call_args.kwargs

    def test_empty_on_api_failure(self, durations_module):
        with patch.object(durations_module, "gh_api", autospec=True, return_value=None):
            runs = durations_module.get_recent_runs(
                "apache/airflow", "ci-amd.yml", "main", max_runs=25, only_successful=True, event="schedule"
            )
        assert runs == []


class TestGetRunJobs:
    def test_parses_successful_jobs(self, durations_module):
        payload = json.dumps(
            [
                {
                    "jobs": [
                        {
                            "name": "Tests",
                            "conclusion": "success",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:20:00Z",
                            "steps": [
                                {
                                    "name": "Prepare breeze & CI image: 3.11",
                                    "started_at": "2026-06-10T13:00:00Z",
                                    "completed_at": "2026-06-10T13:05:00Z",
                                }
                            ],
                        },
                        {
                            "name": "Skipped job",
                            "conclusion": "skipped",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:00:00Z",
                        },
                    ]
                }
            ]
        )
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=payload, stderr="")
        with patch.object(subprocess, "run", autospec=True, return_value=completed):
            jobs = durations_module.get_run_jobs("apache/airflow", 2)
        assert jobs == {"Tests": {"duration": 20 * 60, "image_work_duration": 5 * 60}}

    def test_omits_image_work_duration_when_no_image_step(self, durations_module):
        payload = json.dumps(
            [
                {
                    "jobs": [
                        {
                            "name": "Tests",
                            "conclusion": "success",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:20:00Z",
                            "steps": [],
                        }
                    ]
                }
            ]
        )
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=payload, stderr="")
        with patch.object(subprocess, "run", autospec=True, return_value=completed):
            jobs = durations_module.get_run_jobs("apache/airflow", 2)
        assert jobs == {"Tests": {"duration": 20 * 60, "image_work_duration": None}}

    def test_keeps_longest_duplicate_job_name(self, durations_module):
        payload = json.dumps(
            [
                {
                    "jobs": [
                        {
                            "name": "Tests",
                            "conclusion": "success",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:10:00Z",
                            "steps": [],
                        },
                        {
                            "name": "Tests",
                            "conclusion": "success",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:20:00Z",
                            "steps": [
                                {
                                    "name": "Prepare breeze & CI image: 3.11",
                                    "started_at": "2026-06-10T13:00:00Z",
                                    "completed_at": "2026-06-10T13:05:00Z",
                                }
                            ],
                        },
                    ]
                }
            ]
        )
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=payload, stderr="")
        with patch.object(subprocess, "run", autospec=True, return_value=completed):
            jobs = durations_module.get_run_jobs("apache/airflow", 2)
        assert jobs == {"Tests": {"duration": 20 * 60, "image_work_duration": 5 * 60}}

    def test_none_when_every_attempt_fails(self, durations_module):
        completed = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="HTTP 502")
        with (
            patch.object(subprocess, "run", autospec=True, return_value=completed) as mock_run,
            patch.object(durations_module.time, "sleep", autospec=True),
        ):
            assert durations_module.get_run_jobs("apache/airflow", 2) is None
        assert mock_run.call_count == durations_module.JOBS_FETCH_ATTEMPTS

    def test_retries_after_a_server_error(self, durations_module):
        payload = json.dumps(
            [
                {
                    "jobs": [
                        {
                            "name": "Tests",
                            "conclusion": "success",
                            "started_at": "2026-06-10T13:00:00Z",
                            "completed_at": "2026-06-10T13:20:00Z",
                            "steps": [],
                        }
                    ]
                }
            ]
        )
        failed = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="HTTP 502")
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=payload, stderr="")
        with (
            patch.object(subprocess, "run", autospec=True, side_effect=[failed, completed]),
            patch.object(durations_module.time, "sleep", autospec=True) as mock_sleep,
        ):
            jobs = durations_module.get_run_jobs("apache/airflow", 2)
        assert jobs == {"Tests": {"duration": 20 * 60, "image_work_duration": None}}
        mock_sleep.assert_called_once()

    def test_reads_every_page_in_small_pages(self, durations_module):
        pages = [
            {
                "jobs": [
                    {
                        "name": f"Job {i}",
                        "conclusion": "success",
                        "started_at": "2026-06-10T13:00:00Z",
                        "completed_at": "2026-06-10T13:10:00Z",
                        "steps": [],
                    }
                ]
            }
            for i in range(2)
        ]
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=json.dumps(pages), stderr="")
        with patch.object(subprocess, "run", autospec=True, return_value=completed) as mock_run:
            jobs = durations_module.get_run_jobs("apache/airflow", 2)
        assert set(jobs) == {"Job 0", "Job 1"}
        args = mock_run.call_args[0][0]
        assert "--paginate" in args
        assert "--slurp" in args
        assert "repos/apache/airflow/actions/runs/2/jobs?per_page=30" in args


class TestFetchRunJobsMap:
    def test_leaves_out_runs_whose_jobs_could_not_be_read(self, durations_module):
        jobs = {"Tests": {"duration": 600, "image_work_duration": None}}
        with patch.object(durations_module, "get_run_jobs", autospec=True, side_effect=[jobs, None]):
            jobs_by_run_id = durations_module.fetch_run_jobs_map("apache/airflow", [{"id": 1}, {"id": 2}])
        assert jobs_by_run_id == {1: jobs}


class TestGetImageWorkSeconds:
    def _job(self, *steps):
        return {"steps": [{"name": n, "started_at": s, "completed_at": c} for n, s, c in steps]}

    def test_sums_every_image_step_of_a_cache_push_job(self, durations_module):
        # The real shape of "Push CI Regular AMD:3.12 image cache": the build+push step and
        # the cache push step both belong to the image, and neither is a "Prepare breeze" step.
        job = self._job(
            ("Install Breeze", "2026-08-13T04:47:45Z", "2026-08-13T04:48:05Z"),
            (
                "Push CI latest images: 3.12 (linux/amd64 only)",
                "2026-08-13T04:48:05Z",
                "2026-08-13T05:17:43Z",
            ),
            ("Push CI Regular AMD cache:3.12:linux/amd64", "2026-08-13T05:17:43Z", "2026-08-13T05:17:56Z"),
        )
        assert durations_module.get_image_work_seconds(job) == 29 * 60 + 38 + 13

    def test_covers_prod_prepare_and_push_steps(self, durations_module):
        job = self._job(
            ("Prepare breeze & PROD image: 3.11", "2026-08-13T04:00:00Z", "2026-08-13T04:05:00Z"),
            (
                "Push PROD latest image: 3.11 (linux/amd64 ONLY)",
                "2026-08-13T04:05:00Z",
                "2026-08-13T04:15:00Z",
            ),
        )
        assert durations_module.get_image_work_seconds(job) == 15 * 60

    def test_none_when_the_job_touches_no_image(self, durations_module):
        job = self._job(("Run unit tests", "2026-08-13T04:00:00Z", "2026-08-13T04:30:00Z"))
        assert durations_module.get_image_work_seconds(job) is None

    def test_ignores_steps_with_unusable_timestamps(self, durations_module):
        job = self._job(
            ("Prepare breeze & CI image: 3.11", "2026-08-13T04:00:00Z", "2026-08-13T04:05:00Z"),
            ("Push CI latest images: 3.11 (linux/amd64 only)", "", ""),
        )
        assert durations_module.get_image_work_seconds(job) == 5 * 60


class TestWorkDuration:
    def test_subtracts_image_work(self, durations_module):
        assert durations_module.calculate_work_duration({"duration": 1200, "image_work_duration": 300}) == 900

    def test_subtracts_image_work_beyond_the_prepare_step(self, durations_module):
        # A cache-push job: nothing was "prepared", but 25 of its 26 minutes were image work.
        assert durations_module.calculate_work_duration({"duration": 1560, "image_work_duration": 1500}) == 60

    def test_full_duration_when_no_image_step(self, durations_module):
        assert (
            durations_module.calculate_work_duration({"duration": 1200, "image_work_duration": None}) == 1200
        )

    def test_never_negative(self, durations_module):
        assert durations_module.calculate_work_duration({"duration": 100, "image_work_duration": 300}) == 0


class TestRunImageBuildSeconds:
    def test_median_across_jobs(self, durations_module):
        jobs = {
            "a": {"duration": 0, "image_work_duration": 300},
            "b": {"duration": 0, "image_work_duration": 500},
            "c": {"duration": 0, "image_work_duration": 400},
        }
        assert durations_module.calculate_image_build_seconds(jobs) == 400

    def test_ignores_jobs_that_did_no_image_work(self, durations_module):
        jobs = {
            "a": {"duration": 0, "image_work_duration": None},
            "b": {"duration": 0, "image_work_duration": 500},
        }
        assert durations_module.calculate_image_build_seconds(jobs) == 500

    def test_none_when_no_job_did_image_work(self, durations_module):
        jobs = {"a": {"duration": 0, "image_work_duration": None}}
        assert durations_module.calculate_image_build_seconds(jobs) is None


class TestAnalyzeJobs:
    def test_reports_only_regressed_jobs_with_enough_baseline(self, durations_module):
        latest_runs = [{"id": 100}]
        baseline_runs = [{"id": i} for i in range(5)]
        # slow-job work time (image build excluded): latest 2400 vs baseline 1500 -> +60%.
        jobs_by_run_id = {
            100: {
                "slow-job": {"duration": 2700, "image_work_duration": 300},
                "stable-job": {"duration": 600, "image_work_duration": None},
                "new-job": {"duration": 999, "image_work_duration": 300},
            }
        }
        for i in range(5):
            jobs_by_run_id[i] = {
                "slow-job": {"duration": 1800, "image_work_duration": 300},
                "stable-job": {"duration": 590, "image_work_duration": None},
            }

        regressions = durations_module.analyze_jobs(
            jobs_by_run_id,
            latest_runs,
            baseline_runs,
            min_baseline_runs=5,
            rel_threshold=0.25,
            min_abs_increase_seconds=180,
            require_sustained=True,
        )
        names = [r["job"] for r in regressions]
        # slow-job regressed; stable-job did not; new-job lacks baseline samples
        assert names == ["slow-job"]
        # Job regressions no longer carry image-work detail; that is reported separately.
        assert "image_work" not in regressions[0]

    @pytest.mark.parametrize("require_sustained", [True, False])
    def test_a_job_missing_from_a_latest_run_is_not_called_sustained(
        self, durations_module, require_sustained
    ):
        """One slow run must not pass as "slow on every run" when the others have no value."""
        latest_runs = [{"id": 100}, {"id": 101}, {"id": 102}]
        baseline_runs = [{"id": i} for i in range(5)]
        # Run 101's jobs could not be read and run 102 did not run the job.
        jobs_by_run_id = {
            100: {"job": {"duration": 2400, "image_work_duration": None}},
            102: {},
        }
        for i in range(5):
            jobs_by_run_id[i] = {"job": {"duration": 1500, "image_work_duration": None}}

        regressions = durations_module.analyze_jobs(
            jobs_by_run_id,
            latest_runs,
            baseline_runs,
            min_baseline_runs=5,
            rel_threshold=0.25,
            min_abs_increase_seconds=180,
            require_sustained=require_sustained,
        )
        assert [r["job"] for r in regressions] == ([] if require_sustained else ["job"])

    def test_image_build_spike_alone_does_not_flag_a_job(self, durations_module):
        """A job whose total ballooned only because the image build spiked is not flagged."""
        latest_runs = [{"id": 100}]
        baseline_runs = [{"id": i} for i in range(5)]
        # latest total 1500 = +150% vs baseline 600, but work time (300) is unchanged.
        jobs_by_run_id = {100: {"job": {"duration": 1500, "image_work_duration": 1200}}}
        for i in range(5):
            jobs_by_run_id[i] = {"job": {"duration": 600, "image_work_duration": 300}}

        regressions = durations_module.analyze_jobs(
            jobs_by_run_id,
            latest_runs,
            baseline_runs,
            min_baseline_runs=5,
            rel_threshold=0.25,
            min_abs_increase_seconds=60,
            require_sustained=True,
        )
        assert regressions == []

    def test_cache_push_job_is_not_flagged_when_only_the_image_rebuild_grew(self, durations_module):
        """The image-cache push jobs have no prepare-breeze step - their build+push is the image.

        Modelled on the 2026-08-13 canary: an apt package added to an early image layer
        invalidated every layer after it, so the build+push step went 11m -> 30m while the
        job did no more work than usual.
        """
        latest_runs = [{"id": 100}]
        baseline_runs = [{"id": i} for i in range(5)]
        jobs_by_run_id = {
            100: {
                "Push CI Regular AMD:3.12 image cache": {
                    "duration": 1860,
                    "image_work_duration": 1791,
                }
            }
        }
        for i in range(5):
            jobs_by_run_id[i] = {
                "Push CI Regular AMD:3.12 image cache": {
                    "duration": 690,
                    "image_work_duration": 621,
                }
            }

        regressions = durations_module.analyze_jobs(
            jobs_by_run_id,
            latest_runs,
            baseline_runs,
            min_baseline_runs=5,
            rel_threshold=0.25,
            min_abs_increase_seconds=360,
            require_sustained=True,
        )
        assert regressions == []


class TestDetectImageBuildRegression:
    @staticmethod
    def _runs_and_jobs(specs):
        """Build (runs, jobs_by_run_id) from newest-first (run_id, created_at, image_seconds)."""
        runs = []
        jobs_by_run_id = {}
        for run_id, created_at, image_seconds in specs:
            runs.append({"id": run_id, "created_at": created_at})
            jobs_by_run_id[run_id] = {
                "job": {
                    "duration": image_seconds,
                    "image_work_duration": image_seconds,
                }
            }
        return runs, jobs_by_run_id

    def _call(self, durations_module, specs, persistence_days=2.0, min_abs=180.0):
        runs, jobs_by_run_id = self._runs_and_jobs(specs)
        return durations_module.detect_image_build_regression(
            runs,
            jobs_by_run_id,
            latest_runs_count=1,
            min_baseline_runs=3,
            rel_threshold=0.25,
            min_abs_increase_seconds=min_abs,
            persistence_days=persistence_days,
        )

    def test_flags_when_slow_for_more_than_persistence_window(self, durations_module):
        # Newest 4 runs (06-18..06-15, a 3-day span) elevated; older 4 at baseline.
        specs = [
            (18, "2026-06-18T03:00:00Z", 1200),
            (17, "2026-06-17T03:00:00Z", 1200),
            (16, "2026-06-16T03:00:00Z", 1200),
            (15, "2026-06-15T03:00:00Z", 1200),
            (14, "2026-06-14T03:00:00Z", 300),
            (13, "2026-06-13T03:00:00Z", 300),
            (12, "2026-06-12T03:00:00Z", 300),
            (11, "2026-06-11T03:00:00Z", 300),
        ]
        regression = self._call(durations_module, specs)
        assert regression is not None
        assert regression["baseline"] == 300
        assert regression["latest"] == 1200
        assert regression["elevated_runs"] == 4
        assert round(regression["span_days"]) == 3

    def test_ignores_one_off_spike(self, durations_module):
        # Only the newest run is slow -> span 0 days -> below the 2-day window.
        specs = [
            (18, "2026-06-18T03:00:00Z", 1200),
            (17, "2026-06-17T03:00:00Z", 300),
            (16, "2026-06-16T03:00:00Z", 300),
            (15, "2026-06-15T03:00:00Z", 300),
            (14, "2026-06-14T03:00:00Z", 300),
        ]
        assert self._call(durations_module, specs) is None

    def test_non_consecutive_elevation_does_not_count(self, durations_module):
        # A gap right after the newest run breaks the streak, so the span is 0.
        specs = [
            (18, "2026-06-18T03:00:00Z", 1200),
            (17, "2026-06-17T03:00:00Z", 300),
            (16, "2026-06-16T03:00:00Z", 1200),
            (15, "2026-06-15T03:00:00Z", 1200),
            (14, "2026-06-14T03:00:00Z", 300),
            (13, "2026-06-13T03:00:00Z", 300),
        ]
        assert self._call(durations_module, specs) is None

    def test_no_alert_when_current_run_not_elevated(self, durations_module):
        # Older runs were slow but the latest recovered -> no ongoing problem.
        specs = [
            (18, "2026-06-18T03:00:00Z", 300),
            (17, "2026-06-17T03:00:00Z", 1200),
            (16, "2026-06-16T03:00:00Z", 1200),
            (15, "2026-06-15T03:00:00Z", 1200),
            (14, "2026-06-14T03:00:00Z", 300),
            (13, "2026-06-13T03:00:00Z", 300),
        ]
        assert self._call(durations_module, specs) is None

    def test_respects_absolute_floor(self, durations_module):
        # Sustained but tiny elevation (300 -> 380) stays under the absolute floor.
        specs = [
            (18, "2026-06-18T03:00:00Z", 380),
            (17, "2026-06-17T03:00:00Z", 380),
            (16, "2026-06-16T03:00:00Z", 380),
            (15, "2026-06-15T03:00:00Z", 300),
            (14, "2026-06-14T03:00:00Z", 300),
            (13, "2026-06-13T03:00:00Z", 300),
        ]
        assert self._call(durations_module, specs, min_abs=180.0) is None

    def test_none_when_not_enough_runs_with_image_data(self, durations_module):
        specs = [
            (18, "2026-06-18T03:00:00Z", 1200),
            (17, "2026-06-17T03:00:00Z", 1200),
        ]
        assert self._call(durations_module, specs) is None


class TestFormatSlackMessage:
    def test_includes_channel_and_blocks(self, durations_module):
        msg = durations_module.format_slack_message(
            repo="apache/airflow",
            workflow="ci-amd.yml",
            branch="main",
            overall_regression={
                "latest": 2700,
                "baseline": 1800,
                "increase": 900,
                "rel_increase": 0.5,
            },
            job_regressions=[
                {"job": "Tests", "latest": 1500, "baseline": 1000, "increase": 500, "rel_increase": 0.5}
            ],
            image_build_regression=None,
            recent_runs=[{"run_number": 102, "html_url": "https://example/2", "duration": 2700}],
            rel_threshold=0.25,
            channel="internal-airflow-ci-cd",
        )
        assert msg["channel"] == "internal-airflow-ci-cd"
        assert msg["unfurl_links"] is False
        assert msg["unfurl_media"] is False
        assert any(b["type"] == "header" for b in msg["blocks"])
        text_blob = json.dumps(msg)
        assert "Tests" in text_blob
        assert "main" in msg["text"]

    def test_includes_image_build_section_when_present(self, durations_module):
        msg = durations_module.format_slack_message(
            repo="apache/airflow",
            workflow="ci-amd.yml",
            branch="main",
            overall_regression=None,
            job_regressions=[],
            image_build_regression={
                "latest": 1080,
                "baseline": 300,
                "increase": 780,
                "rel_increase": 2.6,
                "elevated_runs": 5,
                "span_days": 3.0,
            },
            recent_runs=[{"run_number": 102, "html_url": "https://example/2", "duration": 2700}],
            rel_threshold=0.25,
            channel="internal-airflow-ci-cd",
        )
        text_blob = json.dumps(msg).lower()
        # Present even though no job/overall regression: the image build alone triggers it.
        assert "image build slow for 3.0 days" in text_blob
        assert "18m 00s" in json.dumps(msg)  # 1080s latest
        assert "image build slow" in msg["text"].lower()

    def test_reports_the_last_runs_and_the_spread(self, durations_module):
        """The alert has to carry the evidence: what the job did on each recent run."""
        msg = durations_module.format_slack_message(
            repo="apache/airflow",
            workflow="ci-amd.yml",
            branch="main",
            overall_regression=None,
            job_regressions=[
                {
                    "job": "Tests",
                    "latest": 1500,
                    "baseline": 1000,
                    "increase": 500,
                    "rel_increase": 0.5,
                    "usual_range": (960, 1080),
                    "recent_values": [1500, 1020, 960, 1080],
                }
            ],
            image_build_regression=None,
            recent_runs=[
                {
                    "run_number": 102,
                    "html_url": "https://example/2",
                    "duration": 2700,
                    "adjusted_duration": 2400,
                    "created_at": "2026-09-21T13:58:37Z",
                },
                {
                    "run_number": 101,
                    "html_url": "https://example/1",
                    "duration": 2500,
                    "adjusted_duration": 2200,
                    "created_at": "2026-09-21T01:58:37Z",
                },
            ],
            rel_threshold=0.25,
            channel="internal-airflow-ci-cd",
        )
        # Read the block text directly: json.dumps escapes the non-ASCII separators away.
        blob = "\n".join(
            block["text"]["text"] for block in msg["blocks"] if block.get("text", {}).get("text")
        )
        assert "usually 16m 00s–18m 00s" in blob
        assert "last runs (newest first): 25m · 17m · 16m · 18m" in blob
        assert "Last 2 runs" in blob
        assert "median 38m 20s, usually 36m 40s–40m 00s" in blob
        # Both the figure the trend is measured on and the raw wall-clock, per run.
        assert "Sep 21 13:58 — 40m 00s (wall-clock 45m 00s)" in blob
        assert "Sep 21 01:58 — 36m 40s (wall-clock 41m 40s)" in blob

    def test_omits_image_build_section_when_none(self, durations_module):
        msg = durations_module.format_slack_message(
            repo="apache/airflow",
            workflow="ci-amd.yml",
            branch="main",
            overall_regression=None,
            job_regressions=[
                {"job": "Tests", "latest": 1500, "baseline": 1000, "increase": 500, "rel_increase": 0.5}
            ],
            image_build_regression=None,
            recent_runs=[{"run_number": 102, "html_url": "https://example/2", "duration": 2700}],
            rel_threshold=0.25,
            channel="internal-airflow-ci-cd",
        )
        assert "image build slow" not in json.dumps(msg).lower()


class TestComputeRunAgeDays:
    @pytest.mark.parametrize(
        ("created_at", "expected"),
        [
            pytest.param("2026-09-28T09:00:00Z", 0.0, id="same-moment"),
            pytest.param("2026-09-26T21:00:00Z", 1.5, id="fractional-days"),
            pytest.param("2026-08-21T09:00:00Z", 38.0, id="weeks-old"),
            pytest.param("", None, id="missing"),
            pytest.param("not-a-date", None, id="unparsable"),
        ],
    )
    def test_age(self, durations_module, created_at, expected):
        now = durations_module.parse_iso("2026-09-28T09:00:00Z")
        assert durations_module.compute_run_age_days({"created_at": created_at}, now) == expected


class TestMainSkipsStaleRuns:
    def test_skips_analysis_when_newest_run_is_stale(self, durations_module, tmp_path, monkeypatch):
        stale_runs = [
            {
                "id": run_id,
                "run_number": run_id,
                "created_at": "2020-01-01T02:00:00Z",
                "conclusion": "success",
                "event": "schedule",
                "html_url": f"https://example/{run_id}",
                "duration": 6000,
            }
            for run_id in range(10, 4, -1)
        ]
        github_output = tmp_path / "github_output"
        output_file = tmp_path / "slack-message.json"
        monkeypatch.setenv("GITHUB_OUTPUT", str(github_output))
        monkeypatch.setenv("OUTPUT_FILE", str(output_file))
        with (
            patch.object(durations_module, "get_recent_runs", autospec=True, return_value=stale_runs),
            patch.object(durations_module, "fetch_run_jobs_map", autospec=True) as mock_fetch_jobs,
            pytest.raises(SystemExit) as exc_info,
        ):
            durations_module.main()
        assert exc_info.value.code == 0
        mock_fetch_jobs.assert_not_called()
        assert not output_file.exists()
        assert "has-regression=false" in github_output.read_text()
