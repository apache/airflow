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

import pendulum
import pytest
import time_machine

from airflow.dag_processing.dagbag import DagBag
from airflow.example_dags.plugins.maintenance import MaintenanceTimetable
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction

from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

FEBRUARY = pendulum.datetime(2026, 2, 12, 6, tz="UTC")
MAY = pendulum.datetime(2026, 5, 7, 6, tz="UTC")
OCTOBER = pendulum.datetime(2026, 10, 21, 6, tz="UTC")


@pytest.mark.db_test
def test_maintenance_example():
    path = AIRFLOW_ROOT_PATH / "airflow-core/src/airflow/example_dags/tailwind/maintenance_timetable.py"
    dag = DagBag(dag_folder=path).dags["example_maintenance_timetable"]
    assert {"example", "basic", "timetable"} <= dag.tags
    assert dag.doc_md
    assert dag.get_task("notify_crew").doc_md
    timetable = decode_timetable(encode_timetable(dag.timetable))
    assert timetable.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(OCTOBER),
        restriction=TimeRestriction(earliest=FEBRUARY, latest=None, catchup=True),
    ) == DagRunInfo.exact(FEBRUARY.add(years=1))


@pytest.mark.parametrize(
    ("earliest", "latest", "last", "expected"),
    [
        pytest.param(None, None, None, None, id="no-start-date"),
        pytest.param(FEBRUARY, FEBRUARY, None, FEBRUARY, id="inclusive-bounds"),
        pytest.param(FEBRUARY, None, FEBRUARY, MAY, id="skip-previous-notice"),
        pytest.param(MAY.add(days=1), OCTOBER, FEBRUARY, OCTOBER, id="later-start-date"),
        pytest.param(FEBRUARY, OCTOBER, OCTOBER, None, id="past-end-date"),
        pytest.param(None, None, OCTOBER, FEBRUARY.add(years=1), id="next-year"),
    ],
)
def test_maintenance_dates(earliest, latest, last, expected):
    info = MaintenanceTimetable().next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(last) if last else None,
        restriction=TimeRestriction(earliest=earliest, latest=latest, catchup=True),
    )
    assert info == (DagRunInfo.exact(expected) if expected else None)


@time_machine.travel("2026-05-07T06:01:00Z", tick=False)
def test_missed_notices_are_skipped():
    info = MaintenanceTimetable().next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=FEBRUARY, latest=None, catchup=False),
    )
    assert info == DagRunInfo.exact(OCTOBER)


def test_manual_preview_between_inspections():
    preview = MAY.add(days=1)
    assert MaintenanceTimetable().infer_manual_data_interval(run_after=preview) == DataInterval.exact(preview)
