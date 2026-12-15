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
Runs whose process ended before they did: found by the next run in the project, or by its UI server.

The first class tests the recovery on a database of the test suite. The second ends a real run's process.
"""

from __future__ import annotations

import fcntl
import sqlite3
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import timedelta
from pathlib import Path

import psutil
import pytest

from airflow._shared.timezones import timezone
from airflow.jobs.job import Job, JobState
from airflow.local_run import runner
from airflow.local_run.ownership import LOCAL_RUN_JOB_TYPE
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.definitions.local_run import run_dag_file
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.db import clear_db_dags, clear_db_jobs, clear_db_runs

DEFAULT_DATE = timezone.datetime(2026, 1, 1)


@pytest.mark.db_test
class TestFailAbandonedRuns:
    @pytest.fixture(autouse=True)
    def clean_db(self):
        clear_db_runs()
        clear_db_dags()
        clear_db_jobs()
        yield
        clear_db_runs()
        clear_db_dags()
        clear_db_jobs()

    @pytest.fixture
    def make_run(self, dag_maker, session):
        """Create a running run of a Dag with one running task, driven by a job of the given type and state."""
        with dag_maker("local", session=session):
            EmptyOperator(task_id="task")
        created = 0

        def make(job_type: str | None, job_state: str, *, run_state=DagRunState.RUNNING):
            nonlocal created
            created += 1
            dag_run = dag_maker.create_dagrun(
                run_id=f"run_{created}",
                logical_date=DEFAULT_DATE + timedelta(days=created),
                state=run_state,
                session=session,
            )
            dag_run.get_task_instance("task", session=session).state = (
                TaskInstanceState.RUNNING if run_state == DagRunState.RUNNING else TaskInstanceState.SUCCESS
            )
            job = Job(job_type=job_type, state=job_state) if job_type is not None else None
            if job is not None:
                session.add(job)
                session.flush()
                dag_run.creating_job_id = job.id
            session.flush()
            return dag_run, job

        return make

    @staticmethod
    @contextmanager
    def hold_lock(home: Path, dag_run) -> Iterator[None]:
        """Hold the run's lock as the process that drives the run does."""
        path = runner.get_run_lock_path(home, dag_run.id)
        path.parent.mkdir(exist_ok=True)
        with path.open("w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    @staticmethod
    def leave_lock_file(home: Path, dag_run) -> Path:
        """Leave the lock file of a process that has ended: the operating system released its lock."""
        path = runner.get_run_lock_path(home, dag_run.id)
        path.parent.mkdir(exist_ok=True)
        path.touch()
        return path

    def test_run_whose_process_ended_is_failed_with_its_tries_and_job(self, make_run, session, tmp_path):
        dag_run, job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)
        self.leave_lock_file(tmp_path, dag_run)

        abandoned = runner.fail_abandoned_runs(tmp_path, session=session)

        assert abandoned == [dag_run]
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.FAILED
        assert dag_run.get_task_instance("task", session=session).state == TaskInstanceState.FAILED
        assert job.state == JobState.FAILED
        assert job.end_date is not None

    def test_run_whose_process_holds_its_lock_is_left_alone(self, make_run, session, tmp_path):
        dag_run, job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)

        with self.hold_lock(tmp_path, dag_run):
            abandoned = runner.fail_abandoned_runs(tmp_path, session=session)

        assert abandoned == []
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.RUNNING
        assert job.state == JobState.RUNNING

    def test_run_that_never_had_a_lock_file_has_no_process(self, make_run, session, tmp_path):
        dag_run, job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)

        assert runner.fail_abandoned_runs(tmp_path, session=session) == [dag_run]
        assert job.state == JobState.FAILED

    def test_finished_run_whose_job_never_ended_loses_only_its_job(self, make_run, session, tmp_path):
        dag_run, job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING, run_state=DagRunState.SUCCESS)
        lock_path = self.leave_lock_file(tmp_path, dag_run)

        abandoned = runner.fail_abandoned_runs(tmp_path, session=session)

        assert abandoned == []
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.SUCCESS
        assert job.state == JobState.FAILED
        assert not lock_path.exists()

    @pytest.mark.parametrize(
        ("job_type", "job_state"),
        [
            pytest.param("SchedulerJob", JobState.RUNNING, id="scheduler"),
            pytest.param(LOCAL_RUN_JOB_TYPE, JobState.SUCCESS, id="ended-local-run"),
            pytest.param(None, JobState.RUNNING, id="no-job"),
        ],
    )
    def test_runs_that_no_local_run_process_drives_are_left_alone(
        self, make_run, session, tmp_path, job_type, job_state
    ):
        dag_run, job = make_run(job_type, job_state)
        self.leave_lock_file(tmp_path, dag_run)

        abandoned = runner.fail_abandoned_runs(tmp_path, session=session)

        assert abandoned == []
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.RUNNING
        assert job is None or job.state == job_state

    def test_each_run_is_judged_by_its_own_lock(self, make_run, session, tmp_path):
        live, live_job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)
        ended, ended_job = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)

        with self.hold_lock(tmp_path, live):
            abandoned = runner.fail_abandoned_runs(tmp_path, session=session)

        assert abandoned == [ended]
        assert (live.state, live_job.state) == (DagRunState.RUNNING, JobState.RUNNING)
        assert (ended.state, ended_job.state) == (DagRunState.FAILED, JobState.FAILED)

    def test_lock_files_of_the_runs_whose_process_ended_are_removed(self, make_run, session, tmp_path):
        unfinished, _ = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)
        lock_path = self.leave_lock_file(tmp_path, unfinished)

        assert runner.fail_abandoned_runs(tmp_path, session=session) == [unfinished]

        assert not lock_path.exists()

    def test_run_recorded_as_failed_that_a_rerun_took_is_left_alone_by_the_next_check(
        self, make_run, session, tmp_path
    ):
        dag_run, _ = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)
        self.leave_lock_file(tmp_path, dag_run)
        abandoned = runner.fail_abandoned_runs(tmp_path, session=session)
        # The start that recorded the run reruns it: a new job takes the run, and the start takes its lock.
        rerun_job = Job(job_type=LOCAL_RUN_JOB_TYPE, state=JobState.RUNNING)
        session.add(rerun_job)
        session.flush()
        dag_run.creating_job_id = rerun_job.id
        dag_run.state = DagRunState.RUNNING

        with self.hold_lock(tmp_path, dag_run):
            runner.report_abandoned_runs(abandoned)
            assert runner.fail_abandoned_runs(tmp_path, session=session) == []

        assert (dag_run.state, rerun_job.state) == (DagRunState.RUNNING, JobState.RUNNING)

    def test_report_says_which_runs_were_recorded(self, make_run, tmp_path, capsys):
        dag_run, _ = make_run(LOCAL_RUN_JOB_TYPE, JobState.RUNNING)

        runner.report_abandoned_runs([dag_run])

        assert capsys.readouterr().err == (
            "Recorded run run_1 of Dag 'local' as failed: its process ended before the run finished\n"
        )


SLOW_PIPELINE = """
import time
from pathlib import Path

from airflow.sdk import dag, task


@task
def hang():
    Path({started!r}).write_text("started")
    deadline = time.monotonic() + 120
    while not Path({release!r}).exists() and time.monotonic() < deadline:
        time.sleep(0.2)
    return "released"


@task
def after(value):
    return value


@dag(schedule=None)
def slow():
    after(hang())


workflow = slow()
"""

QUICK_PIPELINE = """
from airflow.sdk import dag, task


@task
def quick():
    return "done"


@dag(schedule=None)
def quick_dag():
    quick()


workflow = quick_dag()
"""

LAUNCHER = """
import sys
from airflow.sdk.definitions.local_run import run_dag_file

task_ids = sys.argv[2:] or None
run_dag_file(sys.argv[1], task_ids=task_ids)
"""


@pytest.fixture
def project(tmp_path) -> Path:
    root = tmp_path / "project"
    root.mkdir()
    (root / "pyproject.toml").write_text('[project]\nname = "demo"\nversion = "0"\n')
    return root


def write_source(project: Path, name: str, source: str) -> Path:
    path = project / name
    path.write_text(textwrap.dedent(source))
    return path


def query(project: Path, sql: str) -> list[tuple]:
    with sqlite3.connect(project / ".airflow" / "airflow.db") as conn:
        return conn.execute(sql).fetchall()


class SlowRun:
    """A run in a process of its own, as a script starts it, whose first task waits to be released."""

    def __init__(self, project: Path, name: str) -> None:
        self.project = project
        self.started = project / f"{name}.started"
        self.release = project / f"{name}.release"
        self.source = write_source(
            project,
            f"{name}.py",
            SLOW_PIPELINE.format(started=str(self.started), release=str(self.release)),
        )
        # Outside the project, so that nothing parses the launcher as a Dag file.
        launcher_dir = project.parent / "launchers"
        launcher_dir.mkdir(exist_ok=True)
        self.launcher_script = write_source(launcher_dir, f"{name}.py", LAUNCHER)
        self.launcher: subprocess.Popen
        self.start()

    def start(self, *task_ids: str) -> None:
        """Start a process that runs the file, or the given tasks of its run, until its task is released."""
        self.started.unlink(missing_ok=True)
        self.launcher = subprocess.Popen(
            [sys.executable, str(self.launcher_script), str(self.source), *task_ids],
            cwd=self.project,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 120
        while not self.started.exists():
            assert self.launcher.poll() is None, "the run's launcher exited before the task started"
            assert time.monotonic() < deadline, "the task did not start"
            time.sleep(0.2)

    def get_driver(self) -> psutil.Process:
        """Return the process that drives the run: the one the launcher started to run it."""
        (driver,) = [
            child
            for child in psutil.Process(self.launcher.pid).children()
            if "airflow.local_run" in " ".join(child.cmdline())
        ]
        return driver

    def end_the_process_abruptly(self) -> None:
        """End the run's process, and the processes it started, as a kill does: with no chance to record anything."""
        driver = self.get_driver()
        started = driver.children(recursive=True)
        driver.kill()
        for process in started:
            with suppress(psutil.NoSuchProcess):
                process.kill()
        # The launcher finds its child gone without a result.
        self.launcher.wait(timeout=60)

    def finish(self) -> None:
        self.release.touch()
        self.launcher.wait(timeout=120)

    def stop(self) -> None:
        """Stop what is still running, whatever the test did."""
        if self.launcher.poll() is None:
            self.release.touch()
            try:
                self.launcher.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.launcher.kill()
                self.launcher.wait()


@pytest.fixture
def slow_runs() -> Iterator[list[SlowRun]]:
    runs: list[SlowRun] = []
    yield runs
    for run in runs:
        run.stop()


def get_run_states(project: Path, dag_id: str) -> list[tuple[str, str]]:
    return query(
        project,
        f"SELECT dag_run.state, job.state FROM dag_run JOIN job ON job.id = dag_run.creating_job_id "
        f"WHERE dag_run.dag_id = '{dag_id}'",
    )


class TestRunsWhoseProcessEnded:
    def test_the_next_run_records_a_run_whose_process_was_killed_as_failed(self, project, slow_runs, capfd):
        killed = SlowRun(project, "slow")
        slow_runs.append(killed)
        killed.end_the_process_abruptly()
        # Until something looks, the run is still running, as its job says.
        assert get_run_states(project, "slow") == [("running", "running")]

        result = run_dag_file(write_source(project, "quick.py", QUICK_PIPELINE))

        assert result.state == "success"
        assert get_run_states(project, "slow") == [("failed", "failed")]
        assert query(
            project, "SELECT state FROM task_instance WHERE dag_id = 'slow' AND task_id = 'hang'"
        ) == [(TaskInstanceState.FAILED,)]
        err = capfd.readouterr().err
        assert "as failed: its process ended before the run finished" in err
        assert not list((project / ".airflow" / "runs").glob("*.lock"))

    def test_a_rerun_records_a_run_whose_process_was_killed_as_failed(self, project, slow_runs, capfd):
        source = write_source(project, "quick.py", QUICK_PIPELINE)
        run_dag_file(source)
        killed = SlowRun(project, "slow")
        slow_runs.append(killed)
        killed.end_the_process_abruptly()
        capfd.readouterr()

        run_dag_file(source, task_ids=["quick"])

        assert get_run_states(project, "slow") == [("failed", "failed")]
        assert "as failed: its process ended before the run finished" in capfd.readouterr().err

    def test_a_run_whose_process_is_alive_is_left_alone_by_the_next_run(self, project, slow_runs, capfd):
        live = SlowRun(project, "slow")
        slow_runs.append(live)

        result = run_dag_file(write_source(project, "quick.py", QUICK_PIPELINE))

        assert result.state == "success"
        assert get_run_states(project, "slow") == [("running", "running")]
        assert "as failed" not in capfd.readouterr().err
        live.finish()
        assert get_run_states(project, "slow") == [("success", "success")]

    def test_a_rerun_of_a_run_recorded_as_failed_is_left_alone_by_the_next_run(
        self, project, slow_runs, capfd
    ):
        killed = SlowRun(project, "slow")
        slow_runs.append(killed)
        killed.end_the_process_abruptly()
        killed.start("hang")
        capfd.readouterr()

        result = run_dag_file(write_source(project, "quick.py", QUICK_PIPELINE))

        assert result.state == "success"
        assert get_run_states(project, "slow") == [("running", "running")]
        assert "as failed" not in capfd.readouterr().err
        killed.finish()
        assert get_run_states(project, "slow") == [("success", "success")]

    def test_a_run_recorded_as_failed_can_be_rerun_in(self, project, slow_runs):
        killed = SlowRun(project, "slow")
        slow_runs.append(killed)
        killed.end_the_process_abruptly()
        killed.release.touch()

        result = run_dag_file(killed.source, task_ids=["hang"])

        assert result.task_states["hang", -1] == "success"
        assert get_run_states(project, "slow") == [("success", "success")]
