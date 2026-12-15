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

import hashlib
import inspect
import io
import textwrap
import tokenize
from datetime import timedelta
from unittest import mock

import pytest
import time_machine

from airflow._shared.timezones import timezone
from airflow.jobs.job import Job, JobState
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.local_run.ownership import LOCAL_RUN_JOB_TYPE
from airflow.local_run.scheduler import LocalSchedulerJobRunner
from airflow.models.dag import DagModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.sqlalchemy import prohibit_commit
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.db import clear_db_dags, clear_db_jobs, clear_db_runs

pytestmark = pytest.mark.db_test

DEFAULT_DATE = timezone.datetime(2026, 1, 1)
NOW = timezone.datetime(2026, 2, 1)

# A run driven by a local run's process that is still running, one whose process has ended, and one that no
# local run's process drives.
JOB_STATES = (JobState.RUNNING, JobState.SUCCESS, None)


@pytest.fixture(autouse=True)
def clean_db():
    clear_db_runs()
    clear_db_dags()
    clear_db_jobs()
    yield
    clear_db_runs()
    clear_db_dags()
    clear_db_jobs()


@pytest.fixture
def scheduler() -> LocalSchedulerJobRunner:
    return LocalSchedulerJobRunner(job=Job())


def add_driving_job(dag_run, job_state, *, session):
    """Make a local run's job, in ``job_state``, the one that created ``dag_run``; with no state, make none."""
    if job_state is None:
        return
    job = Job(job_type=LOCAL_RUN_JOB_TYPE, state=job_state)
    session.add(job)
    session.flush()
    dag_run.creating_job_id = job.id


@pytest.fixture
def dag_runs(dag_maker, session):
    """Create a running run of Dag ``local`` for each of ``JOB_STATES``, with the job driving it in that state."""
    with dag_maker("local", session=session, max_active_tasks=16):
        EmptyOperator(task_id="task")
    runs = []
    for index, job_state in enumerate(JOB_STATES):
        dag_run = dag_maker.create_dagrun(
            run_id=f"run_{index}",
            logical_date=DEFAULT_DATE + timedelta(days=index),
            state=DagRunState.RUNNING,
            session=session,
        )
        add_driving_job(dag_run, job_state, session=session)
        runs.append(dag_run)
    session.flush()
    return runs


@time_machine.travel(NOW, tick=False)
@mock.patch.object(LocalSchedulerJobRunner, "_schedule_dag_run", autospec=True, return_value=None)
def test_runs_a_local_process_drives_are_not_scheduled(schedule_dag_run, scheduler, dag_runs, session):
    driven, ended, other = dag_runs

    with prohibit_commit(session) as guard:
        scheduler._schedule_all_dag_runs(guard, dag_runs, session)

    assert [call.args[1] for call in schedule_dag_run.call_args_list] == [ended, other]
    # So that the run sorts behind the ones examined before it, as if it had been examined.
    assert driven.last_scheduling_decision == NOW


def test_tries_of_runs_a_local_process_drives_are_not_queued(scheduler, dag_runs, session):
    for dag_run in dag_runs:
        dag_run.get_task_instance("task", session=session).state = TaskInstanceState.SCHEDULED
    session.flush()

    query = scheduler._build_schedulable_tis_query(set(), set(), set(), set(), 32)

    assert sorted(ti.run_id for ti in session.scalars(query)) == ["run_1", "run_2"]


def test_tries_of_runs_a_local_process_drives_take_no_place_of_the_schedulers(dag_maker, scheduler, session):
    with dag_maker("local", session=session, max_active_tasks=16):
        EmptyOperator(task_id="first")
        EmptyOperator(task_id="second")
    # The two runs the scripts drive come first by date, and their four tries are as many as the scheduler
    # keeps as candidates when it has a place for one.
    for index, job_state in enumerate((JobState.RUNNING, JobState.RUNNING, None)):
        dag_run = dag_maker.create_dagrun(
            run_id=f"run_{index}",
            logical_date=DEFAULT_DATE + timedelta(days=index),
            state=DagRunState.RUNNING,
            session=session,
        )
        add_driving_job(dag_run, job_state, session=session)
        for ti in dag_run.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
    session.flush()

    query = scheduler._build_schedulable_tis_query(set(), set(), set(), set(), 1)

    assert [ti.run_id for ti in session.scalars(query)] == ["run_2"]


def test_paused_dag_pass_leaves_runs_a_local_process_drives(scheduler, dag_runs, session):
    for dag_run in dag_runs:
        dag_run.last_scheduling_decision = timezone.utcnow() - timedelta(minutes=1)
        dag_run.get_task_instance("task", session=session).set_state(
            TaskInstanceState.SUCCESS, session=session
        )
    DagModel.get_dagmodel("local", session=session).is_paused = True
    session.flush()

    scheduler._update_dag_run_state_for_paused_dags(session=session)

    for dag_run in dag_runs:
        session.refresh(dag_run)
    assert [dag_run.state for dag_run in dag_runs] == [
        DagRunState.RUNNING,
        DagRunState.SUCCESS,
        DagRunState.SUCCESS,
    ]


def test_trigger_timeouts_leave_tries_a_local_process_drives(scheduler, dag_runs, session):
    tis = [dag_run.get_task_instance("task", session=session) for dag_run in dag_runs]
    for ti in tis:
        ti.state = TaskInstanceState.DEFERRED
        ti.trigger_timeout = timezone.utcnow() - timedelta(minutes=1)
    session.flush()

    scheduler.check_trigger_timeouts(session=session)

    for ti in tis:
        session.refresh(ti)
    assert [ti.state for ti in tis] == [
        TaskInstanceState.DEFERRED,
        TaskInstanceState.SCHEDULED,
        TaskInstanceState.SCHEDULED,
    ]


# The scheduler methods that LocalSchedulerJobRunner copies with one more condition, each with a digest of the
# scheduler's source that it was copied from.
REPEATED_METHODS = {
    "_update_dag_run_state_for_paused_dags": "5e7370027ba16446",
    "check_trigger_timeouts": "7a22ffbc63945925",
}
TOKENS_WITHOUT_MEANING = {
    tokenize.COMMENT,
    tokenize.NL,
    tokenize.NEWLINE,
    tokenize.INDENT,
    tokenize.DEDENT,
    tokenize.ENCODING,
    tokenize.ENDMARKER,
}


def digest_source(method) -> str:
    """Digest the tokens of ``method``, so that comments and layout do not change it."""
    source = textwrap.dedent(inspect.getsource(method))
    tokens = [
        token.string
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type not in TOKENS_WITHOUT_MEANING
    ]
    return hashlib.sha256(" ".join(tokens).encode()).hexdigest()[:16]


def test_wrapped_method_takes_what_the_scheduler_gives_it():
    def list_parameters(method):
        return [(name, p.kind, p.default) for name, p in inspect.signature(method).parameters.items()]

    assert list_parameters(LocalSchedulerJobRunner._schedule_all_dag_runs) == list_parameters(
        SchedulerJobRunner._schedule_all_dag_runs
    ), (
        "SchedulerJobRunner._schedule_all_dag_runs changed its parameters: pass them on from LocalSchedulerJobRunner"
    )


@pytest.mark.parametrize(("name", "expected"), REPEATED_METHODS.items())
def test_repeated_methods_follow_the_schedulers(name, expected):
    assert digest_source(getattr(SchedulerJobRunner, name)) == expected, (
        f"SchedulerJobRunner.{name} changed: make the same change to LocalSchedulerJobRunner.{name}, which "
        "repeats it with one more condition, then put the new digest of the scheduler's here"
    )
