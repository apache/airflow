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

import datetime

from airflow.sdk.definitions.timetables.interval import (
    CronDataIntervalTimetable,
    DeltaDataIntervalTimetable,
)

SAMPLE_TZ = "UTC"


def test_cron_data_interval_timetable_accepts_run_immediately():
    """Regression test: CronDataIntervalTimetable previously had no
    run_immediately field at all in the SDK definitions, so authoring a
    Dag with it raised a TypeError before this fix."""
    timetable = CronDataIntervalTimetable("0 21 * * *", timezone=SAMPLE_TZ, run_immediately=False)
    assert timetable.run_immediately is False


def test_cron_data_interval_timetable_run_immediately_defaults_true():
    """Default must be True, preserving the pre-existing behavior for every
    Dag already using this timetable without run_immediately."""
    timetable = CronDataIntervalTimetable("0 21 * * *", timezone=SAMPLE_TZ)
    assert timetable.run_immediately is True


def test_cron_data_interval_timetable_accepts_run_immediately_timedelta():
    timetable = CronDataIntervalTimetable(
        "0 21 * * *", timezone=SAMPLE_TZ, run_immediately=datetime.timedelta(minutes=10)
    )
    assert timetable.run_immediately == datetime.timedelta(minutes=10)


def test_delta_data_interval_timetable_accepts_run_immediately():
    """Regression test: same gap as the cron timetable above, for
    DeltaDataIntervalTimetable."""
    timetable = DeltaDataIntervalTimetable(datetime.timedelta(hours=1), run_immediately=False)
    assert timetable.run_immediately is False


def test_delta_data_interval_timetable_run_immediately_defaults_true():
    timetable = DeltaDataIntervalTimetable(datetime.timedelta(hours=1))
    assert timetable.run_immediately is True


def test_delta_data_interval_timetable_accepts_run_immediately_timedelta():
    timetable = DeltaDataIntervalTimetable(
        datetime.timedelta(hours=1), run_immediately=datetime.timedelta(minutes=10)
    )
    assert timetable.run_immediately == datetime.timedelta(minutes=10)
