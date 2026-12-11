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

from datetime import timedelta

import pendulum
import pytest

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, CronTriggerTimetable
from airflow.timetables.base import DagRunInfo, DataInterval

from tests_common.test_utils.dag import create_scheduler_dag

DEFAULT_DATE = pendulum.datetime(2016, 1, 1, tz="UTC")


def test_summarize_skipped_intervals_between_returns_gap_summary():
    dag = DAG(
        dag_id="test_summarize_skipped_intervals",
        schedule=timedelta(days=1),
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    prev_end = DEFAULT_DATE + timedelta(days=1)
    new_start = DEFAULT_DATE + timedelta(days=4)
    prev_info = DagRunInfo.interval(DEFAULT_DATE, prev_end)
    new_info = DagRunInfo.interval(new_start, new_start + timedelta(days=1))

    summary = scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info)

    assert summary is not None
    assert summary.skipped_range == DataInterval(start=prev_end, end=new_start - timedelta(microseconds=1))


def test_summarize_skipped_intervals_between_returns_none_without_gap():
    dag = DAG(
        dag_id="test_summarize_skipped_intervals_no_gap",
        schedule=timedelta(days=1),
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    boundary = DEFAULT_DATE + timedelta(days=1)
    prev_info = DagRunInfo.interval(DEFAULT_DATE, boundary)
    new_info = DagRunInfo.interval(boundary, boundary + timedelta(days=1))
    assert scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info) is None


def test_summarize_skipped_intervals_between_returns_none_for_consecutive_trigger_runs():
    """Zero-width consecutive CronTriggerTimetable runs must not look like a skip."""
    dag = DAG(
        dag_id="test_summarize_consecutive_trigger",
        schedule=CronTriggerTimetable("@daily", timezone="UTC"),
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    prev_info = DagRunInfo.exact(DEFAULT_DATE)
    new_info = DagRunInfo.exact(DEFAULT_DATE + timedelta(days=1))
    assert scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info) is None


def test_summarize_skipped_intervals_between_returns_gap_for_skipped_trigger_runs():
    """A real multi-period jump on CronTriggerTimetable must still report a skip."""
    dag = DAG(
        dag_id="test_summarize_skipped_trigger",
        schedule=CronTriggerTimetable("@daily", timezone="UTC"),
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    prev_info = DagRunInfo.exact(DEFAULT_DATE)
    new_start = DEFAULT_DATE + timedelta(days=3)
    new_info = DagRunInfo.exact(new_start)

    summary = scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info)

    assert summary is not None
    assert summary.skipped_range == DataInterval(
        start=DEFAULT_DATE + timedelta(days=1), end=new_start - timedelta(microseconds=1)
    )


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param("@daily", id="daily"),
        pytest.param(CronDataIntervalTimetable("@daily", timezone="UTC"), id="cron-data-interval"),
        pytest.param(CronTriggerTimetable("@daily", timezone="UTC"), id="cron-trigger"),
        pytest.param(
            CronTriggerTimetable("@daily", timezone="UTC", interval=timedelta(days=1)),
            id="cron-trigger-interval-1d",
        ),
    ],
)
def test_iter_dagrun_infos_between_skipped_range_yields_exactly_skipped_runs(schedule):
    """The documented expansion recipe must yield the skipped runs and neither endpoint run."""
    dag = DAG(
        dag_id="test_expand_skipped_range",
        schedule=schedule,
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    runs = list(scheduler_dag.iter_dagrun_infos_between(DEFAULT_DATE, DEFAULT_DATE + timedelta(days=6)))
    prev_info, skipped, new_info = runs[0], runs[1:4], runs[4]

    summary = scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info)
    assert summary is not None

    expanded = list(
        scheduler_dag.iter_dagrun_infos_between(summary.skipped_range.start, summary.skipped_range.end)
    )

    assert [info.logical_date for info in expanded] == [info.logical_date for info in skipped]
    assert [info.data_interval for info in expanded] == [info.data_interval for info in skipped]


def test_summarize_skipped_intervals_between_reports_gap_for_overlapping_trigger_intervals():
    """A trigger timetable whose interval exceeds its cadence still reports skipped runs.

    With ``@daily`` and ``interval=timedelta(days=2)``, consecutive scheduled runs have
    overlapping data intervals (``prev.end == new.start``). The early end/start guard
    must not hide a real logical-date gap.
    """
    dag = DAG(
        dag_id="test_summarize_overlapping_trigger",
        schedule=CronTriggerTimetable("@daily", timezone="UTC", interval=timedelta(days=2)),
        start_date=DEFAULT_DATE,
        catchup=False,
    )
    EmptyOperator(task_id="dummy", dag=dag)
    scheduler_dag = create_scheduler_dag(dag)

    runs = list(scheduler_dag.iter_dagrun_infos_between(DEFAULT_DATE, DEFAULT_DATE + timedelta(days=6)))
    prev_info, skipped, new_info = runs[0], runs[1:2], runs[2]
    assert prev_info.data_interval is not None
    assert new_info.data_interval is not None
    assert prev_info.data_interval.end == new_info.data_interval.start

    summary = scheduler_dag.summarize_skipped_intervals_between(prev_info, new_info)
    assert summary is not None

    expanded = list(
        scheduler_dag.iter_dagrun_infos_between(summary.skipped_range.start, summary.skipped_range.end)
    )
    assert [info.logical_date for info in expanded] == [info.logical_date for info in skipped]
