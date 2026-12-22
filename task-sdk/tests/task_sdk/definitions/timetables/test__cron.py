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

from importlib.metadata import version
from unittest import mock

import pytest
from packaging.version import Version

from airflow.sdk import DAG
from airflow.sdk.definitions.timetables._cron import CronMixin
from airflow.sdk.definitions.timetables.interval import CronDataIntervalTimetable
from airflow.sdk.exceptions import AirflowTimetableInvalid

SAMPLE_TZ = "UTC"

# Static table so a typo in CRON_PRESETS is caught by the test.
PRESET_CASES = [
    ("@hourly", "0 * * * *"),
    ("@daily", "0 0 * * *"),
    ("@weekly", "0 0 * * 0"),
    ("@monthly", "0 0 1 * *"),
    ("@quarterly", "0 0 1 */3 *"),
    ("@yearly", "0 0 1 1 *"),
]


@pytest.mark.parametrize(("preset", "expected"), PRESET_CASES)
def test_cron_preset_resolved(preset, expected):
    cm = CronMixin(expression=preset, timezone=SAMPLE_TZ)
    assert cm.expression == expected


def test_cron_preset_validate_does_not_raise():
    cm = CronMixin(expression="@quarterly", timezone=SAMPLE_TZ)
    cm.validate()


def test_invalid_cron_expression_raises():
    cm = CronMixin(expression="invalid", timezone=SAMPLE_TZ)
    with pytest.raises(AirflowTimetableInvalid):
        cm.validate()


def test_valid_cron_expression_does_not_raise():
    cm = CronMixin(expression="0 0 * * *", timezone=SAMPLE_TZ)
    cm.validate()


def test_cron_data_interval_timetable_quarterly_preset():
    """Regression test for #66101: CronDataIntervalTimetable must accept @quarterly."""
    timetable = CronDataIntervalTimetable(expression="@quarterly", timezone=SAMPLE_TZ)
    assert timetable.expression == "0 0 1 */3 *"
    timetable.validate()


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param("0 0 30 2 *", id="feb-30"),
        pytest.param("0 0 31 2 *", id="feb-31"),
        pytest.param("0 0 31 4 *", id="apr-31"),
        pytest.param("0 0 31 4,6,9,11 *", id="31st-of-30-day-months"),
        pytest.param("0 0 29 2 * 0 2025", id="feb-29-in-a-non-leap-year"),
        pytest.param("R R 31 2 *", id="random-time-of-day"),
        pytest.param("0 0 31 2 * R", id="random-second"),
    ],
)
def test_cron_expression_that_never_fires_raises(expression):
    cm = CronMixin(expression=expression, timezone=SAMPLE_TZ)
    with pytest.raises(AirflowTimetableInvalid, match="never matches a date"):
        cm.validate()


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param("0 0 29 2 *", id="leap-day"),
        pytest.param("0 0 31 * *", id="31st-of-months-that-have-one"),
        pytest.param(
            "0 0 31 2 1",
            id="day-of-month-or-day-of-week",
            marks=pytest.mark.skipif(
                Version(version("croniter")) < Version("7.0.0"),
                reason="croniter before 7.0.0 cannot run a schedule whose day of month never matches",
            ),
        ),
        pytest.param("0 0 29 2 1#5", id="leap-day-on-a-fifth-monday"),
    ],
)
def test_cron_expression_that_rarely_fires_does_not_raise(expression):
    CronMixin(expression=expression, timezone=SAMPLE_TZ).validate()


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param("0 0 R(28-31) 2 *", id="random-day-of-month"),
        pytest.param("0 0 r(28-31)/4 2 *", id="random-day-of-month-step"),
        pytest.param("0 0 31 R(1-2) *", id="random-month"),
        pytest.param("0 0 31 2 R", id="random-day-of-week"),
        pytest.param("0 0 29 2 * 0 R(2024-2025)", id="random-year"),
    ],
)
def test_cron_expression_with_a_random_date_field_survives_a_bad_draw(expression):
    # Every R field draws the top of its range, which for most of these matches no date.
    with mock.patch("random.randint", autospec=True, return_value=0xFFFFFFFF):
        CronMixin(expression=expression, timezone=SAMPLE_TZ).validate()


def test_dag_with_cron_schedule_that_never_fires_fails_validation():
    dag = DAG("never_fires", schedule="0 0 31 2 *")
    with pytest.raises(AirflowTimetableInvalid, match="never scheduled; use schedule=None"):
        dag.validate()
