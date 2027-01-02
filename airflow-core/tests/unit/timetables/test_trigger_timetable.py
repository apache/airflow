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
import typing

import dateutil.relativedelta
import pendulum
import pytest
import time_machine
from sqlalchemy import select

from airflow._shared.timezones.timezone import utc
from airflow.exceptions import AirflowTimetableInvalid
from airflow.models import DagModel
from airflow.sdk import CronPartitionTimetable
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from airflow.timetables.trigger import (
    CronPartitionTimetable as CoreCronPartitionTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.utils.types import DagRunType

START_DATE = pendulum.DateTime(2021, 9, 4, tzinfo=utc)

PREV_DATA_INTERVAL_END = START_DATE + datetime.timedelta(days=1)
PREV_DATA_INTERVAL_EXACT = DataInterval.exact(PREV_DATA_INTERVAL_END)

CURRENT_TIME = pendulum.DateTime(2021, 9, 7, tzinfo=utc)
YESTERDAY = CURRENT_TIME - datetime.timedelta(days=1)

HOURLY_CRON_TRIGGER_TIMETABLE = CronTriggerTimetable("@hourly", timezone=utc, run_immediately=True)

HOURLY_TIMEDELTA_TIMETABLE = DeltaTriggerTimetable(datetime.timedelta(hours=1))
HOURLY_RELATIVEDELTA_TIMETABLE = DeltaTriggerTimetable(dateutil.relativedelta.relativedelta(hours=1))

DELTA_FROM_MIDNIGHT = datetime.timedelta(minutes=30, hours=16)


@pytest.mark.parametrize(
    ("last_automated_data_interval", "next_start_time"),
    [
        pytest.param(
            None,
            YESTERDAY + DELTA_FROM_MIDNIGHT,
            id="first-run",
        ),
        pytest.param(
            DataInterval.exact(YESTERDAY + DELTA_FROM_MIDNIGHT),
            CURRENT_TIME + DELTA_FROM_MIDNIGHT,
            id="before-now",
        ),
        pytest.param(
            DataInterval.exact(CURRENT_TIME + DELTA_FROM_MIDNIGHT),
            CURRENT_TIME + datetime.timedelta(days=1) + DELTA_FROM_MIDNIGHT,
            id="after-now",
        ),
    ],
)
@time_machine.travel(CURRENT_TIME)
def test_daily_cron_trigger_no_catchup_first_starts_at_next_schedule(
    last_automated_data_interval: DataInterval | None,
    next_start_time: pendulum.DateTime,
) -> None:
    """If ``catchup=False`` and start_date is a day before"""
    timetable = CronTriggerTimetable(
        "30 16 * * *",
        timezone=utc,
        run_immediately=False,  # Should have no effect since earliest is not None
    )
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=YESTERDAY, latest=None, catchup=False),
    )
    assert next_info == DagRunInfo.exact(next_start_time)


@pytest.mark.parametrize(
    ("last_automated_data_interval", "next_start_time"),
    [
        pytest.param(
            None,
            CURRENT_TIME,
            id="first-run",
        ),
        pytest.param(
            DataInterval.exact(YESTERDAY + DELTA_FROM_MIDNIGHT),
            CURRENT_TIME + DELTA_FROM_MIDNIGHT,
            id="before-now",
        ),
        pytest.param(
            DataInterval.exact(CURRENT_TIME + DELTA_FROM_MIDNIGHT),
            CURRENT_TIME + datetime.timedelta(days=1) + DELTA_FROM_MIDNIGHT,
            id="after-now",
        ),
    ],
)
@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(DeltaTriggerTimetable(datetime.timedelta(days=1)), id="timedelta"),
        pytest.param(DeltaTriggerTimetable(dateutil.relativedelta.relativedelta(days=1)), id="relativedelta"),
    ],
)
@time_machine.travel(CURRENT_TIME)
def test_daily_delta_trigger_no_catchup_first_starts_at_next_schedule(
    last_automated_data_interval: DataInterval | None,
    next_start_time: pendulum.DateTime,
    timetable: Timetable,
) -> None:
    """If ``catchup=False`` and start_date is a day before"""
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=YESTERDAY, latest=None, catchup=False),
    )
    assert next_info == DagRunInfo.exact(next_start_time)


@pytest.mark.parametrize(
    ("current_time", "earliest", "expected"),
    [
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            id="current_time_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            id="current_time_not_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="current_time_miss_one_interval_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 1, 30, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="current_time_miss_one_interval_not_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            pendulum.DateTime(2199, 12, 31, 22, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2199, 12, 31, 23, 0, 0, tzinfo=utc)),
            id="future_start_date",
        ),
    ],
)
def test_hourly_cron_trigger_no_catchup_next_info(
    current_time: pendulum.DateTime,
    earliest: pendulum.DateTime,
    expected: DagRunInfo,
) -> None:
    with time_machine.travel(current_time):
        next_info = HOURLY_CRON_TRIGGER_TIMETABLE.next_dagrun_info(
            last_automated_data_interval=PREV_DATA_INTERVAL_EXACT,
            restriction=TimeRestriction(earliest=earliest, latest=None, catchup=False),
        )
    assert next_info == expected


@pytest.mark.parametrize(
    ("current_time", "earliest", "expected"),
    [
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            id="current_time_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc)),
            id="current_time_not_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="current_time_miss_one_interval_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 1, 30, 0, tzinfo=utc),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 30, 0, tzinfo=utc)),
            id="current_time_miss_one_interval_not_on_boundary",
        ),
        pytest.param(
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            pendulum.DateTime(2199, 12, 31, 22, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2199, 12, 31, 22, 30, 0, tzinfo=utc)),
            id="future_start_date",
        ),
    ],
)
@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_hourly_delta_trigger_no_catchup_next_info(
    current_time: pendulum.DateTime,
    earliest: pendulum.DateTime,
    expected: DagRunInfo,
    timetable: Timetable,
) -> None:
    with time_machine.travel(current_time):
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=PREV_DATA_INTERVAL_EXACT,
            restriction=TimeRestriction(earliest=earliest, latest=None, catchup=False),
        )
    assert next_info == expected


@pytest.mark.parametrize(
    ("last_automated_data_interval", "earliest", "expected"),
    [
        pytest.param(
            DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="last_automated_on_boundary",
        ),
        pytest.param(
            DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc)),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="last_automated_not_on_boundary",
        ),
        pytest.param(
            None,
            pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            id="no_last_automated_with_earliest_on_boundary",
        ),
        pytest.param(
            None,
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="no_last_automated_with_earliest_not_on_boundary",
        ),
    ],
)
def test_hourly_cron_trigger_catchup_next_info(
    last_automated_data_interval: DataInterval | None,
    earliest: pendulum.DateTime | None,
    expected: DagRunInfo | None,
) -> None:
    next_info = HOURLY_CRON_TRIGGER_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=True),
    )
    assert next_info == expected


@pytest.mark.parametrize(
    ("last_automated_data_interval", "earliest", "expected"),
    [
        pytest.param(
            DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="last_automated_on_boundary",
        ),
        pytest.param(
            DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc)),
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 30, 0, tzinfo=utc)),
            id="last_automated_not_on_boundary",
        ),
        pytest.param(
            None,
            pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
            id="no_last_automated_with_earliest_on_boundary",
        ),
        pytest.param(
            None,
            pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 0, 30, 0, tzinfo=utc)),
            id="no_last_automated_with_earliest_not_on_boundary",
        ),
    ],
)
@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_hourly_delta_trigger_catchup_next_info(
    last_automated_data_interval: DataInterval | None,
    earliest: pendulum.DateTime | None,
    expected: DagRunInfo | None,
    timetable: Timetable,
) -> None:
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=True),
    )
    assert next_info == expected


@pytest.mark.parametrize(
    ("earliest", "expected"),
    [
        pytest.param(
            pendulum.DateTime(2022, 8, 1, 0, 0, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 8, 1, 0, 0, 0, tzinfo=utc)),
            id="start_date_moved_after_last_run",
        ),
        pytest.param(
            pendulum.DateTime(2022, 8, 1, 0, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 8, 1, 0, 30, 0, tzinfo=utc)),
            id="start_date_moved_after_last_run_not_on_boundary",
        ),
        pytest.param(
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="start_date_before_last_run",
        ),
    ],
)
@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_hourly_delta_trigger_catchup_honors_start_date_after_last_run(
    earliest: pendulum.DateTime,
    expected: DagRunInfo,
    timetable: Timetable,
) -> None:
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=True),
    )
    assert next_info == expected


@pytest.mark.parametrize(
    ("earliest", "expected"),
    [
        pytest.param(
            pendulum.DateTime(2022, 8, 1, 0, 0, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 8, 1, 0, 0, 0, tzinfo=utc)),
            id="start_date_moved_after_last_run",
        ),
        pytest.param(
            pendulum.DateTime(2022, 8, 1, 0, 30, 0, tzinfo=utc),
            DagRunInfo.exact(pendulum.DateTime(2022, 8, 1, 1, 0, 0, tzinfo=utc)),
            id="start_date_moved_after_last_run_not_on_boundary",
        ),
        pytest.param(
            START_DATE,
            DagRunInfo.exact(pendulum.DateTime(2022, 7, 27, 1, 0, 0, tzinfo=utc)),
            id="start_date_before_last_run",
        ),
    ],
)
def test_hourly_cron_trigger_catchup_honors_start_date_after_last_run(
    earliest: pendulum.DateTime,
    expected: DagRunInfo,
) -> None:
    next_info = HOURLY_CRON_TRIGGER_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(pendulum.DateTime(2022, 7, 27, 0, 0, 0, tzinfo=utc)),
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=True),
    )
    assert next_info == expected


@pytest.mark.db_test
@pytest.mark.need_serialized_dag
def test_delta_trigger_catchup_start_date_moved_after_last_run(dag_maker, session):
    """Re-parsing a Dag with a later start_date must move ``next_dagrun`` to the new start_date."""
    old_start_date = pendulum.DateTime(2022, 7, 26, tzinfo=utc)
    new_start_date = pendulum.DateTime(2022, 8, 1, tzinfo=utc)
    schedule = DeltaTriggerTimetable(datetime.timedelta(days=1))

    with dag_maker("test_start_date_moved", start_date=old_start_date, catchup=True, schedule=schedule):
        pass
    dag_maker.sync_dagbag_to_db()
    last_run_after = pendulum.DateTime(2022, 7, 27, tzinfo=utc)
    dag_maker.create_dagrun(
        run_id="scheduled_1",
        logical_date=last_run_after,
        data_interval=DataInterval.exact(last_run_after),
        run_type=DagRunType.SCHEDULED,
        run_after=last_run_after,
        session=session,
    )
    session.commit()

    with dag_maker("test_start_date_moved", start_date=new_start_date, catchup=True, schedule=schedule):
        pass
    dag_maker.sync_dagbag_to_db()
    session.commit()

    dm = session.scalar(select(DagModel).where(DagModel.dag_id == "test_start_date_moved"))
    assert dm.next_dagrun == new_start_date
    assert dm.next_dagrun_create_after == new_start_date


def test_cron_trigger_next_info_with_interval():
    # Runs every Monday on 16:30, covering the day before the run.
    timetable = CronTriggerTimetable(
        "30 16 * * MON",
        timezone=utc,
        interval=datetime.timedelta(hours=16, minutes=30),
    )

    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=DataInterval(
            pendulum.DateTime(2022, 8, 1, tzinfo=utc),
            pendulum.DateTime(2022, 8, 1, 16, 30, tzinfo=utc),
        ),
        restriction=TimeRestriction(earliest=START_DATE, latest=None, catchup=True),
    )
    assert next_info == DagRunInfo.interval(
        pendulum.DateTime(2022, 8, 8, tzinfo=utc),
        pendulum.DateTime(2022, 8, 8, 16, 30, tzinfo=utc),
    )


def test_partition_key_uses_timetable_timezone():
    """Regression: partition_key reflects the local partition date, not the UTC instant.

    For an Asia/Taipei daily timetable the 2026-02-15 partition fires at Taipei
    midnight = 2026-02-14T16:00:00Z.  partition_date stays that UTC instant, but
    partition_key must read as the local label "2026-02-15T00:00:00" rather than
    the UTC "2026-02-14T16:00:00".
    """
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei")
    info = timetable.next_dagrun_info_v2(
        last_dagrun_info=None,
        restriction=TimeRestriction(
            earliest=pendulum.datetime(2026, 2, 14, 12, tz="Asia/Taipei"),
            latest=None,
            catchup=True,
        ),
    )
    assert info is not None
    # Key formatted in the timetable timezone (the local calendar label).
    assert info.partition_key == "2026-02-15T00:00:00"
    # partition_date stays the UTC instant of Taipei midnight — only the key formatting changed.
    assert info.partition_date == pendulum.datetime(2026, 2, 14, 16, 0, 0, tz="UTC")


@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_CRON_TRIGGER_TIMETABLE, id="cron"),
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_validate_success(timetable: Timetable) -> None:
    timetable.validate()


@pytest.mark.parametrize(
    ("timetable", "message"),
    [
        pytest.param(
            CronTriggerTimetable("0 0 1 13 0", timezone=utc),
            "[0 0 1 13 0] is not acceptable, out of range",
            id="cron",
        ),
        pytest.param(
            DeltaTriggerTimetable(datetime.timedelta(days=-1)),
            "schedule interval must be positive, not datetime.timedelta(days=-1)",
            id="timedelta",
        ),
        pytest.param(
            DeltaTriggerTimetable(dateutil.relativedelta.relativedelta(days=-1)),
            "schedule interval must be positive, not relativedelta(days=-1)",
            id="relativedelta",
        ),
    ],
)
def test_validate_failure(timetable: Timetable, message: str) -> None:
    with pytest.raises(AirflowTimetableInvalid) as ctx:
        timetable.validate()
    assert str(ctx.value) == message


@pytest.mark.parametrize(
    ("timetable", "data"),
    [
        pytest.param(
            HOURLY_CRON_TRIGGER_TIMETABLE,
            {"expression": "0 * * * *", "run_immediately": True, "timezone": "UTC", "interval": 0.0},
            id="hourly",
        ),
        pytest.param(
            CronTriggerTimetable(
                "0 0 1 12 *", timezone=utc, run_immediately=False, interval=datetime.timedelta(hours=2)
            ),
            {"expression": "0 0 1 12 *", "run_immediately": False, "timezone": "UTC", "interval": 7200.0},
            id="interval",
        ),
        pytest.param(
            CronTriggerTimetable(
                "0 0 1 12 0",
                timezone="Asia/Taipei",
                run_immediately=False,
                interval=dateutil.relativedelta.relativedelta(weekday=dateutil.relativedelta.MO),
            ),
            {
                "expression": "0 0 1 12 0",
                "run_immediately": False,
                "timezone": "Asia/Taipei",
                "interval": {"weekday": [0]},
            },
            id="non-utc-interval",
        ),
    ],
)
def test_cron_trigger_serialization(timetable: CronTriggerTimetable, data: dict[str, typing.Any]) -> None:
    assert timetable.serialize() == data

    tt = CronTriggerTimetable.deserialize(data)
    assert isinstance(tt, CronTriggerTimetable)
    assert tt._expression == timetable._expression
    assert tt._timezone == timetable._timezone
    assert tt._interval == timetable._interval
    assert tt._run_immediately == timetable._run_immediately


@pytest.mark.parametrize(
    ("timetable", "data"),
    [
        pytest.param(
            HOURLY_TIMEDELTA_TIMETABLE,
            {"delta": 3600.0, "interval": 0.0},
            id="timedelta",
        ),
        pytest.param(
            DeltaTriggerTimetable(
                datetime.timedelta(hours=3),
                interval=dateutil.relativedelta.relativedelta(weekday=dateutil.relativedelta.MO),
            ),
            {"delta": 10800.0, "interval": {"weekday": [0]}},
            id="timedelta-interval",
        ),
        pytest.param(
            HOURLY_RELATIVEDELTA_TIMETABLE,
            {"delta": {"hours": 1}, "interval": 0.0},
            id="relativedelta",
        ),
        pytest.param(
            DeltaTriggerTimetable(
                dateutil.relativedelta.relativedelta(weekday=dateutil.relativedelta.MO),
                interval=datetime.timedelta(days=7),
            ),
            {"delta": {"weekday": [0]}, "interval": 604800.0},
            id="relativedelta-interval",
        ),
    ],
)
def test_delta_trigger_serialization(timetable: DeltaTriggerTimetable, data: dict[str, typing.Any]) -> None:
    assert timetable.serialize() == data

    tt = DeltaTriggerTimetable.deserialize(data)
    assert isinstance(tt, DeltaTriggerTimetable)
    assert tt._delta == timetable._delta
    assert tt._interval == timetable._interval


JUST_AFTER = pendulum.datetime(year=2024, month=8, day=15, hour=3, minute=5)
WAY_AFTER = pendulum.datetime(year=2024, month=8, day=15, hour=12, minute=5)
PREVIOUS = DagRunInfo.exact(pendulum.datetime(year=2024, month=8, day=15, hour=3))
NEXT = DagRunInfo.exact(pendulum.datetime(year=2024, month=8, day=16, hour=3))


@pytest.mark.parametrize("catchup", [True, False])
@pytest.mark.parametrize(
    ("run_immediately", "current_time", "correct_interval"),
    [
        (True, WAY_AFTER, PREVIOUS),
        (False, JUST_AFTER, PREVIOUS),
        (False, WAY_AFTER, NEXT),
        (datetime.timedelta(minutes=10), JUST_AFTER, PREVIOUS),
        (datetime.timedelta(minutes=10), WAY_AFTER, NEXT),
    ],
)
def test_run_immediately(catchup, run_immediately, current_time, correct_interval):
    timetable = CronTriggerTimetable(
        "0 3 * * *",
        timezone=utc,
        run_immediately=run_immediately,
    )
    with time_machine.travel(current_time):
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=None, latest=None, catchup=catchup),
        )
        assert next_info == correct_interval


@pytest.mark.parametrize("catchup", [True, False])
def test_run_immediately_fast_dag(catchup):
    timetable = CronTriggerTimetable(
        "*/10 3 * * *",  # Runs every 10 minutes, so falls back to 5 min hardcoded limit on buffer time
        timezone=utc,
        run_immediately=False,
    )
    with time_machine.travel(JUST_AFTER, tick=False):
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=None, latest=None, catchup=catchup),
        )
        assert next_info == PREVIOUS


@pytest.mark.parametrize(
    ("start_date", "expected"),
    [
        (pendulum.datetime(2025, 1, 1), pendulum.datetime(2025, 1, 1)),
        (pendulum.datetime(2025, 1, 1, minute=5), pendulum.datetime(2025, 1, 1, minute=30)),
        (pendulum.datetime(2025, 1, 1, minute=35), pendulum.datetime(2025, 1, 1, hour=1)),
    ],
)
def test_multi_run_first(start_date, expected):
    timetable = MultipleCronTriggerTimetable("@hourly", "30 * * * *", timezone=utc)
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=start_date, latest=None, catchup=True),
    )
    assert next_info == DagRunInfo.exact(expected)


@pytest.mark.parametrize(
    ("last", "expected"),
    [
        (pendulum.datetime(2025, 1, 1), pendulum.datetime(2025, 1, 1, minute=30)),
        (pendulum.datetime(2025, 1, 1, minute=30), pendulum.datetime(2025, 1, 1, hour=1)),
    ],
)
def test_multi_run_next_catchup(last, expected):
    timetable = MultipleCronTriggerTimetable("@hourly", "30 * * * *", timezone=utc)
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(last),
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
    )
    assert next_info == DagRunInfo.exact(expected)


@pytest.mark.parametrize(
    ("last", "current_time", "expected"),
    [
        pytest.param(
            pendulum.datetime(2025, 2, 1),
            pendulum.datetime(2025, 2, 1, minute=30),
            pendulum.datetime(2025, 2, 1, minute=30),
            id="exact",
        ),
        pytest.param(
            pendulum.datetime(2025, 2, 1),
            pendulum.datetime(2025, 2, 1, hour=1, minute=59),
            pendulum.datetime(2025, 2, 1, hour=1, minute=30),
            id="choose-closest-past",
        ),
        pytest.param(
            pendulum.datetime(2025, 2, 1),
            pendulum.datetime(2025, 2, 1, minute=29),
            pendulum.datetime(2025, 2, 1, minute=30),
            id="no-past-choose-closest-future",
        ),
    ],
)
def test_multi_run_next_no_catchup(last, current_time, expected):
    timetable = MultipleCronTriggerTimetable("@hourly", "30 * * * *", timezone=utc)
    with time_machine.travel(current_time):
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=DataInterval.exact(last),
            restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
        )
    assert next_info == DagRunInfo.exact(expected)


def test_multi_serialization():
    timetable = MultipleCronTriggerTimetable(
        "@every 30s",
        "*/2 * * * *",
        timezone="UTC",
        interval=datetime.timedelta(minutes=10),
    )
    data = timetable.serialize()
    assert data == {
        "expressions": ["@every 30s", "*/2 * * * *"],
        "timezone": "UTC",
        "interval": 600.0,
        "run_immediately": False,
    }

    tt = MultipleCronTriggerTimetable.deserialize(data)
    assert isinstance(tt, MultipleCronTriggerTimetable)
    assert len(tt._timetables) == 2
    assert tt._timetables[0]._expression == "@every 30s"
    assert tt._timetables[1]._expression == "*/2 * * * *"
    assert tt._timetables[0]._timezone == tt._timetables[1]._timezone == utc
    assert tt._timetables[0]._interval == tt._timetables[1]._interval == datetime.timedelta(minutes=10)
    assert tt._timetables[0]._run_immediately == tt._timetables[1]._run_immediately is False


@pytest.mark.db_test
@pytest.mark.need_serialized_dag
def test_latest_run_no_history(dag_maker, session):
    start_date = pendulum.datetime(2026, 1, 1)
    with dag_maker(
        "test",
        start_date=start_date,
        catchup=True,
        schedule=CronPartitionTimetable(
            "0 * * * *",
            timezone=pendulum.UTC,
        ),
    ):
        pass
    dag_maker.sync_dagbag_to_db()
    session.commit()
    dm = session.scalar(select(DagModel))
    assert dm.next_dagrun is None
    assert dm.next_dagrun_partition_date == start_date
    assert dm.next_dagrun_partition_key == "2026-01-01T00:00:00"


@pytest.mark.db_test
@pytest.mark.need_serialized_dag
def test_latest_run_with_run(dag_maker, session):
    """
    This ensures that the dag processor will figure out the next run correctly
    """
    start_date = pendulum.datetime(2026, 1, 1)
    with dag_maker(
        "test",
        start_date=start_date,
        catchup=True,
        schedule=CronPartitionTimetable(
            "0 0 * * *",
            timezone=pendulum.UTC,
        ),
    ):
        pass
    dag_maker.sync_dagbag_to_db()
    dag_maker.create_dagrun(
        run_id="abc1234",
        logical_date=None,
        data_interval=None,
        run_type="scheduled",
        run_after=start_date + datetime.timedelta(days=3),
        partition_key="anything",
        session=session,
    )
    session.commit()
    dag_maker.sync_dag_to_db()
    session.commit()
    dm = session.scalar(select(DagModel))
    assert dm.next_dagrun is None
    assert dm.next_dagrun_partition_date == start_date + datetime.timedelta(days=4)
    assert dm.next_dagrun_partition_key == "2026-01-05T00:00:00"


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("schedule", "expected"),
    [
        pytest.param(
            CronPartitionTimetable(
                "0 0 * * *",
                timezone=pendulum.UTC,
            ),
            DagRunInfo(
                run_after=START_DATE + datetime.timedelta(days=3),
                data_interval=None,
                partition_date=START_DATE + datetime.timedelta(days=3),
                partition_key="key-1",
            ),
            id="cron-partition",
        ),
        pytest.param(
            "0 0 * * *",
            DagRunInfo(
                run_after=START_DATE + datetime.timedelta(days=3),
                data_interval=DataInterval(
                    start=START_DATE + datetime.timedelta(days=2),
                    end=START_DATE + datetime.timedelta(days=3),
                ),
                partition_date=None,
                partition_key=None,
            ),
            id="cron-trigger",
        ),
    ],
)
def test_run_info_from_dag_run(schedule, expected, dag_maker, session):
    with dag_maker(
        "test",
        start_date=START_DATE,
        catchup=True,
        schedule=schedule,
    ):
        pass
    dag_maker.sync_dagbag_to_db()
    dr = dag_maker.create_dagrun(
        run_id="abc1234",
        logical_date=None,
        data_interval=None,
        run_type="scheduled",
        run_after=START_DATE + datetime.timedelta(days=3),
        partition_key=expected.partition_key,
        partition_date=expected.partition_date,
        session=session,
    )
    info = dag_maker.serialized_dag.timetable.run_info_from_dag_run(dag_run=dr)
    assert info == expected


@pytest.mark.db_test
@pytest.mark.need_serialized_dag
@pytest.mark.parametrize(
    ("schedule", "expected"),
    [
        (
            CronPartitionTimetable(
                "0 0 * * *",
                timezone=pendulum.UTC,
            ),
            DagRunInfo(
                run_after=START_DATE,
                data_interval=None,
                partition_date=START_DATE,
                partition_key="2021-09-04T00:00:00",
            ),
        ),
        (
            "0 0 * * *",
            DagRunInfo(
                run_after=START_DATE + datetime.timedelta(days=1),
                data_interval=DataInterval(
                    start=START_DATE,
                    end=START_DATE + datetime.timedelta(days=1),
                ),
                partition_date=None,
                partition_key=None,
            ),
        ),
    ],
)
def test_next_dagrun_info_v2(schedule, expected, dag_maker, session):
    """
    This ensures that the dag processor will figure out the next run correctly
    """
    with dag_maker(
        "test",
        start_date=START_DATE,
        catchup=True,
        schedule=schedule,
    ):
        pass
    dag_maker.sync_dagbag_to_db()
    serdag = dag_maker.serialized_dag
    timetable = serdag.timetable
    info = timetable.next_dagrun_info_v2(
        last_dagrun_info=None,
        restriction=serdag._time_restriction,
    )
    assert info == expected


NEXT_DAGRUN_NOW = pendulum.DateTime(2021, 9, 7, 12, tzinfo=utc)
SEP_5 = pendulum.DateTime(2021, 9, 5, tzinfo=utc)
SEP_6 = pendulum.DateTime(2021, 9, 6, tzinfo=utc)
SEP_8 = pendulum.DateTime(2021, 9, 8, tzinfo=utc)
SEP_9 = pendulum.DateTime(2021, 9, 9, tzinfo=utc)
SEP_10 = pendulum.DateTime(2021, 9, 10, tzinfo=utc)


@pytest.mark.parametrize(
    ("last_run_after", "earliest", "latest", "catchup", "expected_run_after"),
    [
        pytest.param(SEP_5, None, None, True, SEP_6, id="catchup-advances-from-last-run"),
        pytest.param(SEP_5, SEP_9, None, True, SEP_9, id="catchup-honors-earliest-after-last-run"),
        pytest.param(None, None, None, True, SEP_8, id="catchup-no-last-uses-first-run"),
        pytest.param(SEP_8, None, None, False, SEP_9, id="no-catchup-advances-from-last-run"),
        pytest.param(None, None, None, False, SEP_8, id="no-catchup-no-last-uses-first-run"),
        pytest.param(None, SEP_10, None, False, SEP_10, id="no-catchup-honors-earliest"),
        pytest.param(None, SEP_10, SEP_9, True, None, id="returns-none-past-latest"),
    ],
)
@time_machine.travel(NEXT_DAGRUN_NOW)
def test_cron_partition_next_dagrun_info_v2_branches(
    last_run_after, earliest, latest, catchup, expected_run_after
):
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone=utc)
    # only run_after is read off the previous run; the branch logic decides run_after
    last_dagrun_info = (
        DagRunInfo(run_after=last_run_after, data_interval=None, partition_date=None, partition_key=None)
        if last_run_after is not None
        else None
    )
    info = timetable.next_dagrun_info_v2(
        last_dagrun_info=last_dagrun_info,
        restriction=TimeRestriction(earliest=earliest, latest=latest, catchup=catchup),
    )
    if expected_run_after is None:
        assert info is None
    else:
        assert info is not None
        assert info.run_after == expected_run_after


@pytest.mark.db_test
@pytest.mark.need_serialized_dag
@pytest.mark.parametrize(
    ("schedule", "partition_key", "expected"),
    [
        (
            CronPartitionTimetable(
                "0 0 * * *",
                timezone=pendulum.UTC,
            ),
            "key-1",
            DagRunInfo(
                run_after=START_DATE,
                data_interval=None,
                partition_date=START_DATE,
                partition_key="2021-09-04T00:00:00",
            ),
        ),
        (
            "0 0 * * *",
            None,
            DagRunInfo(
                run_after=START_DATE + datetime.timedelta(days=1),
                data_interval=DataInterval(
                    start=START_DATE,
                    end=START_DATE + datetime.timedelta(days=1),
                ),
                partition_date=None,
                partition_key=None,
            ),
        ),
    ],
)
def test_next_run_info_from_dag_model(schedule, partition_key, expected, dag_maker, session):
    with dag_maker(
        "test",
        start_date=START_DATE,
        catchup=True,
        schedule=schedule,
    ):
        pass
    dag_maker.sync_dagbag_to_db()
    dm = dag_maker.dag_model
    info = dag_maker.serialized_dag.timetable.next_run_info_from_dag_model(dag_model=dm)
    assert info == expected


def test_generate_run_id_without_partition_key() -> None:
    """
    Tests the generate_run_id method of CronPartitionTimetable.

    generate_run_id shouldn't break even if when the run is manually trigger (partition_key might be missing).
    """
    cron_partitioned_timetabe = CoreCronPartitionTimetable(
        "0 * * * *",
        timezone=pendulum.UTC,
    )
    run_id = cron_partitioned_timetabe.generate_run_id(
        run_type=DagRunType.MANUAL,
        run_after=pendulum.DateTime(2025, 6, 7, 8, 9, tzinfo=pendulum.UTC),
        data_interval=None,
    )
    assert run_id.startswith("manual__2025-06-07T08:09:00+00:00__")


def test_dagruninfo_backward_compatibility() -> None:
    start = pendulum.datetime(2025, 1, 1, tz="UTC")
    end = pendulum.datetime(2025, 1, 2, tz="UTC")

    info = DagRunInfo(
        run_after=end,
        data_interval=DataInterval(
            start=start,
            end=end,
        ),
    )

    assert info.partition_date is None
    assert info.partition_key is None


@pytest.mark.parametrize(
    ("run_offset", "earliest", "latest", "expected_triples"),
    [
        pytest.param(
            0,
            # "0 0 * * *" UTC+8 (Asia/Taipei): ticks at 16:00 UTC each day.
            # earliest=2026-02-18 local midnight → 2026-02-17T16:00Z (first tick, inclusive)
            # latest=2026-02-20 local midnight → 2026-02-19T16:00Z (last tick, inclusive)
            pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            pendulum.datetime(2026, 2, 20, tz="Asia/Taipei"),
            [
                (
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    "2026-02-18T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    "2026-02-19T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    "2026-02-20T00:00:00",
                ),
            ],
            id="offset_0_taipei_three_days",
        ),
        pytest.param(
            1,
            # offset=1: run_after = partition_date (same axis in new design)
            # same three days as offset=0.
            pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            pendulum.datetime(2026, 2, 20, tz="Asia/Taipei"),
            [
                (
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    "2026-02-18T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    "2026-02-19T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    "2026-02-20T00:00:00",
                ),
            ],
            id="offset_plus1_run_after_equals_partition_date",
        ),
        pytest.param(
            -1,
            # offset=-1: run_after = partition_date (same axis in new design)
            pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            pendulum.datetime(2026, 2, 20, tz="Asia/Taipei"),
            [
                (
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 17, 16, tz="UTC"),
                    "2026-02-18T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 18, 16, tz="UTC"),
                    "2026-02-19T00:00:00",
                ),
                (
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    pendulum.datetime(2026, 2, 19, 16, tz="UTC"),
                    "2026-02-20T00:00:00",
                ),
            ],
            id="offset_minus1_run_after_equals_partition_date",
        ),
    ],
)
def test_iter_partition_dagrun_infos_full_sequence(run_offset, earliest, latest, expected_triples) -> None:
    """iter_partition_dagrun_infos yields (partition_date, run_after, partition_key) full sequence.

    Key behavioral invariant: run_after == partition_date for all offsets (including non-zero).
    partition_key is formatted in local timezone (Asia/Taipei), so the UTC tick at 16:00Z
    formats as the next calendar day's midnight.
    """
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei", run_offset=run_offset)
    infos = list(timetable.iter_partition_dagrun_infos(earliest=earliest, latest=latest))
    actual = [(info.partition_date, info.run_after, info.partition_key) for info in infos]
    assert actual == expected_triples
    # Invariants for every tick: run_after == partition_date (all offsets) and data_interval is None.
    for info in infos:
        assert info.run_after == info.partition_date, (
            f"run_after {info.run_after!r} != partition_date {info.partition_date!r} "
            f"for run_offset={run_offset}"
        )
        assert info.data_interval is None


def test_iter_partition_dagrun_infos_empty_window() -> None:
    """Empty window (earliest > latest) yields an empty sequence."""
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei", run_offset=0)
    infos = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 2, 20, tz="Asia/Taipei"),
            latest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
        )
    )
    assert infos == []


def test_iter_partition_dagrun_infos_lower_bound_not_on_tick() -> None:
    """A lower bound that is not itself a cron tick is advanced to the next tick.

    "0 6 * * *" Asia/Taipei ticks at 06:00 local = 22:00Z (previous UTC day).
    earliest = Taipei 2026-02-18 local midnight = 2026-02-17T16:00Z, which is NOT a tick.
    _align_to_next(2026-02-17T16:00Z) moves to 2026-02-17T22:00Z (first 06:00 Taipei tick).
    """
    timetable = CoreCronPartitionTimetable("0 6 * * *", timezone="Asia/Taipei", run_offset=0)
    infos = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            latest=pendulum.datetime(2026, 2, 18, 23, 59, 59, tz="Asia/Taipei"),
        )
    )
    # Only one tick in the window: 2026-02-17T22:00Z (Taipei 2026-02-18T06:00).
    assert len(infos) == 1
    assert infos[0].partition_date == pendulum.datetime(2026, 2, 17, 22, tz="UTC")
    assert infos[0].partition_key == "2026-02-18T06:00:00"


def test_iter_partition_dagrun_infos_inclusive_endpoint_pair() -> None:
    """Both endpoints are inclusive.

    latest = the first tick: window covers one tick.
    latest = the next day's tick: window covers two ticks.
    The tick beyond latest is always absent.
    """
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei", run_offset=0)

    infos_one = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            latest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
        )
    )
    assert len(infos_one) == 1
    assert infos_one[0].partition_key == "2026-02-18T00:00:00"

    # Extending latest to the next day's tick adds exactly one more tick.
    infos_two = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            latest=pendulum.datetime(2026, 2, 19, tz="Asia/Taipei"),
        )
    )
    assert len(infos_two) == 2
    assert [i.partition_key for i in infos_two] == ["2026-02-18T00:00:00", "2026-02-19T00:00:00"]

    # The tick for 2026-02-20 (beyond latest) is NOT included.
    assert not any(i.partition_key == "2026-02-20T00:00:00" for i in infos_two)


def test_iter_partition_dagrun_infos_subday_window_does_not_expand_to_whole_day() -> None:
    """A sub-day window of an hourly timetable yields only the ticks inside it — not the whole day.

    Guard: the partition-date backfill range used to round every window up to whole
    calendar days, so backfilling an hourly Dag for a single hour produced ~24 runs (one per
    hourly tick of that day) instead of the partitions actually requested.
    """
    timetable = CoreCronPartitionTimetable("0 * * * *", timezone="UTC", run_offset=0)
    infos = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 6, 18, 8, tz="UTC"),
            latest=pendulum.datetime(2026, 6, 18, 9, tz="UTC"),
        )
    )
    # The 08:00 and 09:00 ticks only (both endpoints inclusive), NOT 00:00..23:00.
    assert [i.partition_key for i in infos] == ["2026-06-18T08:00:00", "2026-06-18T09:00:00"]
    assert [i.partition_date for i in infos] == [
        pendulum.datetime(2026, 6, 18, 8, tz="UTC"),
        pendulum.datetime(2026, 6, 18, 9, tz="UTC"),
    ]


def test_iter_partition_dagrun_infos_taipei_local_midnight_vs_utc_day() -> None:
    """Asia/Taipei midnight partitions are stored as the prior UTC day.

    Taipei (UTC+8) midnight 2026-02-18 00:00 local = 2026-02-17T16:00Z.
    iter_partition_dagrun_infos must yield partition_date=2026-02-17T16:00Z and
    partition_key="2026-02-18T00:00:00" (local label), demonstrating that the UTC
    instant and the local key correctly reflect the timezone relationship.
    """
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei", run_offset=0)
    # Single-partition window for the 2026-02-18 local Taipei midnight tick.
    infos = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
            latest=pendulum.datetime(2026, 2, 18, tz="Asia/Taipei"),
        )
    )
    assert len(infos) == 1
    info = infos[0]
    assert info.partition_date == pendulum.datetime(2026, 2, 17, 16, tz="UTC")
    assert info.run_after == pendulum.datetime(2026, 2, 17, 16, tz="UTC")
    assert info.partition_key == "2026-02-18T00:00:00"


def test_iter_partition_dagrun_infos_dst_america_new_york_spring_forward() -> None:
    """America/New_York spring-forward (2026-03-08): no tick is lost or duplicated.

    Spring-forward 2026: clocks jump at 2026-03-08T02:00 ET (EST=UTC-5 → EDT=UTC-4).
    Midnight ET is unaffected by the spring-forward (it occurs at 02:00), so:
    - 2026-03-07 midnight ET = 2026-03-07T05:00Z
    - 2026-03-08 midnight ET = 2026-03-08T05:00Z (no gap at midnight)
    Both ticks must appear in the iteration; no duplicates.
    """
    timetable = CoreCronPartitionTimetable("0 0 * * *", timezone="America/New_York", run_offset=0)
    infos = list(
        timetable.iter_partition_dagrun_infos(
            earliest=pendulum.datetime(2026, 3, 7, tz="America/New_York"),
            latest=pendulum.datetime(2026, 3, 8, tz="America/New_York"),
        )
    )
    partition_keys = [i.partition_key for i in infos]
    assert partition_keys == ["2026-03-07T00:00:00", "2026-03-08T00:00:00"]
    # No duplicates.
    assert len(partition_keys) == len(set(partition_keys))
    # run_after == partition_date for both ticks.
    for info in infos:
        assert info.run_after == info.partition_date


def _get_cron_trigger_run_immediately_info() -> DagRunInfo | None:
    timetable = CronTriggerTimetable("0 1 * * *", timezone="America/New_York", run_immediately=True)
    return timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
    )


def _get_multi_cron_trigger_run_immediately_info() -> DagRunInfo | None:
    timetable = MultipleCronTriggerTimetable("0 1 * * *", timezone="America/New_York", run_immediately=True)
    return timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
    )


def _get_cron_partition_run_immediately_info() -> DagRunInfo | None:
    timetable = CoreCronPartitionTimetable("0 1 * * *", timezone="America/New_York", run_immediately=True)
    return timetable.next_dagrun_info_v2(
        last_dagrun_info=None,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
    )


@time_machine.travel(pendulum.DateTime(2024, 11, 3, 5, 30, tzinfo=utc), tick=False)
@pytest.mark.parametrize(
    "get_info",
    [
        pytest.param(_get_cron_trigger_run_immediately_info, id="cron-trigger"),
        pytest.param(_get_multi_cron_trigger_run_immediately_info, id="multi-cron-trigger"),
        pytest.param(_get_cron_partition_run_immediately_info, id="cron-partition"),
    ],
)
def test_run_immediately_does_not_pick_future_run(get_info: typing.Callable[[], DagRunInfo | None]) -> None:
    """``run_immediately`` must select a past tick, never one that has not happened yet.

    At 01:30 EDT on the fold day the 1am tick's second occurrence (06:00Z) is still in
    the future, so the previous day's tick is the one to run. Covers ``CronTriggerTimetable``,
    ``MultipleCronTriggerTimetable``, and ``CronPartitionTimetable``, which all share the same
    ``CronMixin._get_prev``.
    """
    info = get_info()
    assert info is not None
    assert info.run_after <= pendulum.DateTime(2024, 11, 3, 5, 30, tzinfo=utc)
    assert info.run_after == pendulum.DateTime(2024, 11, 2, 5, tzinfo=utc)


def test_cron_timetables_are_hashable():
    timetable = CronTriggerTimetable("0 0 * * *", timezone="UTC")
    same = CronTriggerTimetable("0 0 * * *", timezone="UTC")
    assert timetable == same
    assert hash(timetable) == hash(same)
