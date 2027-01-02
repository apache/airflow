#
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

import dateutil.relativedelta
import pendulum
import pytest
import time_machine

from airflow._shared.timezones.timezone import utc
from airflow.exceptions import AirflowTimetableInvalid
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from airflow.timetables.interval import (
    CronDataIntervalTimetable,
    DeltaDataIntervalTimetable,
    _DataIntervalTimetable,
)

START_DATE = pendulum.DateTime(2021, 9, 4, tzinfo=utc)

PREV_DATA_INTERVAL_START = START_DATE
PREV_DATA_INTERVAL_END = START_DATE + datetime.timedelta(days=1)
PREV_DATA_INTERVAL = DataInterval(start=PREV_DATA_INTERVAL_START, end=PREV_DATA_INTERVAL_END)
PREV_DATA_INTERVAL_EXACT = DataInterval.exact(PREV_DATA_INTERVAL_END)

CURRENT_TIME = pendulum.DateTime(2021, 9, 7, tzinfo=utc)
YESTERDAY = CURRENT_TIME - datetime.timedelta(days=1)
OLD_INTERVAL = DataInterval(start=YESTERDAY, end=CURRENT_TIME)

HOURLY_CRON_TIMETABLE = CronDataIntervalTimetable("@hourly", utc)
HOURLY_TIMEDELTA_TIMETABLE = DeltaDataIntervalTimetable(datetime.timedelta(hours=1))
HOURLY_RELATIVEDELTA_TIMETABLE = DeltaDataIntervalTimetable(dateutil.relativedelta.relativedelta(hours=1))
MONTHLY_RELATIVEDELTA_TIMETABLE = DeltaDataIntervalTimetable(dateutil.relativedelta.relativedelta(months=1))
YEARLY_RELATIVEDELTA_TIMETABLE = DeltaDataIntervalTimetable(dateutil.relativedelta.relativedelta(years=1))

CRON_TIMETABLE = CronDataIntervalTimetable("30 16 * * *", utc)
DELTA_FROM_MIDNIGHT = datetime.timedelta(minutes=30, hours=16)


@pytest.mark.parametrize(
    "last_automated_data_interval",
    [pytest.param(None, id="first-run"), pytest.param(PREV_DATA_INTERVAL, id="subsequent")],
)
@time_machine.travel(CURRENT_TIME)
def test_no_catchup_first_starts_at_current_time(
    last_automated_data_interval: DataInterval | None,
) -> None:
    """If ``catchup=False`` and start_date is a day before"""
    next_info = CRON_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=YESTERDAY, latest=None, catchup=False),
    )
    expected_start = YESTERDAY + DELTA_FROM_MIDNIGHT
    assert next_info == DagRunInfo.interval(start=expected_start, end=CURRENT_TIME + DELTA_FROM_MIDNIGHT)


@pytest.mark.parametrize(
    "catchup",
    [pytest.param(True, id="catchup_true"), pytest.param(False, id="catchup_false")],
)
@time_machine.travel(pendulum.DateTime(2021, 9, 7, 15, tzinfo=utc))
def test_zero_length_last_interval_does_not_re_emit_logical_date(catchup: bool) -> None:
    """A zero-length ``data_interval`` (``start == end``) on the previous run must not
    cause ``next_dagrun_info`` to re-emit that run's logical_date. These appear when a
    Dag was scheduled by ``CronTriggerTimetable`` and later switched to
    ``CronDataIntervalTimetable``; without the guard the scheduler loops on "run
    already exists; skipping dagrun creation". The guard's single retry always
    resolves this for ``CronDataIntervalTimetable``.
    """
    timetable = CronDataIntervalTimetable("0 17 * * *", utc)
    last_run_at = pendulum.DateTime(2021, 9, 5, 17, tzinfo=utc)
    last = DataInterval(start=last_run_at, end=last_run_at)
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=catchup),
    )
    expected_start = pendulum.DateTime(2021, 9, 6, 17, tzinfo=utc)
    expected_end = pendulum.DateTime(2021, 9, 7, 17, tzinfo=utc)
    assert next_info == DagRunInfo.interval(start=expected_start, end=expected_end)


@pytest.mark.parametrize(
    "catchup",
    [pytest.param(True, id="catchup_true"), pytest.param(False, id="catchup_false")],
)
@time_machine.travel(pendulum.DateTime(2021, 9, 7, 15, tzinfo=utc))
def test_coarser_schedule_does_not_re_emit_logical_date(catchup: bool) -> None:
    """Switching to a coarser cron must not re-emit the previous run's logical_date.
    An hourly run leaves the interval [00:00, 01:00). Aligning that end to a daily
    schedule lands back on 00:00, the logical_date the run already occupies, which
    would stall the scheduler on "run already exists; skipping dagrun creation" if
    the guard didn't advance past it. The guard's single retry resolves this here
    (see ``test_guard_raises_when_one_retry_is_not_enough`` for a case where it isn't).
    """
    timetable = CronDataIntervalTimetable("0 0 * * *", utc)
    last = DataInterval(
        start=pendulum.DateTime(2021, 9, 6, 0, tzinfo=utc),
        end=pendulum.DateTime(2021, 9, 6, 1, tzinfo=utc),
    )
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=catchup),
    )
    expected_start = pendulum.DateTime(2021, 9, 7, 0, tzinfo=utc)
    expected_end = pendulum.DateTime(2021, 9, 8, 0, tzinfo=utc)
    assert next_info == DagRunInfo.interval(start=expected_start, end=expected_end)


class _FixedStepTimetable(_DataIntervalTimetable):
    """Test double for a custom Timetable whose alignment isn't schedule-quantized.

    The shipped subclasses guarantee (see the guard's comment in ``next_dagrun_info``)
    that a single ``_get_next`` step past the realigned ``start`` clears
    ``last_automated_data_interval.start``, but only because of invariants specific to
    them. This double doesn't uphold those invariants: ``_align_to_prev`` overshoots to
    a fixed point well before the reference interval, and ``_get_next`` only advances by
    a small fixed step, so escaping the collision can need more steps than the guard's
    single retry budgets for -- in which case the guard raises instead of retrying again.

    Only the two methods this scenario reaches are implemented; the rest keep the base
    class's ``NotImplementedError``.
    """

    def __init__(self, align_point: pendulum.DateTime, step: datetime.timedelta) -> None:
        super().__init__()
        self._align_point = align_point
        self._step = step
        self.get_next_call_count = 0

    def _align_to_prev(self, current: pendulum.DateTime) -> pendulum.DateTime:
        return self._align_point

    def _get_next(self, current: pendulum.DateTime) -> pendulum.DateTime:
        self.get_next_call_count += 1
        return current + self._step

    def infer_manual_data_interval(self, *, run_after: pendulum.DateTime) -> DataInterval:
        raise NotImplementedError()


def test_guard_single_retry_resolves_collision() -> None:
    """The collision guard's one retry is enough when a single step clears the
    stale boundary. This uses a test-only Timetable double (not a shipped
    subclass) to exercise the guard's mechanism directly, independent of any
    real cron/timedelta alignment semantics.
    """
    last_start = pendulum.DateTime(2021, 9, 7, 15, tzinfo=utc)
    last = DataInterval(start=last_start, end=last_start + datetime.timedelta(minutes=1))
    align_point = last_start - datetime.timedelta(minutes=1)
    step = datetime.timedelta(minutes=2)

    single_step = align_point + step
    assert single_step > last.start, "test setup must reproduce the single-retry success case"

    timetable = _FixedStepTimetable(align_point=align_point, step=step)
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
    )

    # 1 retry inside the guard, plus 1 more to compute the returned interval's `end`.
    assert timetable.get_next_call_count == 2
    expected_start = last_start + datetime.timedelta(minutes=1)
    expected_end = last_start + datetime.timedelta(minutes=3)
    assert next_info == DagRunInfo.interval(start=expected_start, end=expected_end)


def test_guard_raises_when_one_retry_is_not_enough() -> None:
    """The guard must fail loudly, not hang the scheduler, when its one retry
    doesn't clear the collision. Retrying indefinitely on a ``_get_next`` that
    never advances past the collision would spin an unbounded loop forever, on
    a code path that runs for every Dag in every scheduler loop. Bounding the
    guard to a single retry and raising instead turns that into a clear,
    immediate error rather than a wedged scheduler.
    """
    last_start = pendulum.DateTime(2021, 9, 7, 15, tzinfo=utc)
    last = DataInterval(start=last_start, end=last_start + datetime.timedelta(minutes=1))
    align_point = last_start - datetime.timedelta(minutes=6)
    step = datetime.timedelta(minutes=2)

    timetable = _FixedStepTimetable(align_point=align_point, step=step)
    with pytest.raises(ValueError, match="timetable did not advance past"):
        timetable.next_dagrun_info(
            last_automated_data_interval=last,
            restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
        )


@pytest.mark.parametrize(
    "earliest",
    [pytest.param(None, id="none"), pytest.param(START_DATE, id="start_date")],
)
@pytest.mark.parametrize(
    "catchup",
    [pytest.param(True, id="catchup_true"), pytest.param(False, id="catchup_false")],
)
@time_machine.travel(CURRENT_TIME)
def test_new_schedule_next_info_starts_at_new_time(
    earliest: pendulum.DateTime | None,
    catchup: bool,
) -> None:
    """First run after DAG has new schedule interval."""
    next_info = CRON_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=OLD_INTERVAL,
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=catchup),
    )
    expected_start = YESTERDAY + datetime.timedelta(hours=16, minutes=30)
    expected_end = CURRENT_TIME + datetime.timedelta(hours=16, minutes=30)
    assert next_info == DagRunInfo.interval(start=expected_start, end=expected_end)


@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_CRON_TIMETABLE, id="cron"),
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
@pytest.mark.parametrize(
    "last_automated_data_interval",
    [pytest.param(None, id="first-run"), pytest.param(PREV_DATA_INTERVAL, id="subsequent")],
)
@time_machine.travel(CURRENT_TIME)
def test_no_catchup_next_info_starts_at_current_time(
    timetable: Timetable,
    last_automated_data_interval: DataInterval | None,
) -> None:
    """If ``catchup=False``, the next data interval ends at the current time."""
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=START_DATE, latest=None, catchup=False),
    )
    expected_start = CURRENT_TIME - datetime.timedelta(hours=1)
    assert next_info == DagRunInfo.interval(start=expected_start, end=CURRENT_TIME)


@pytest.mark.parametrize(
    "last_automated_data_interval",
    [
        pytest.param(None, id="first-run"),
        pytest.param(
            DataInterval(
                pendulum.DateTime(2020, 1, 1, tzinfo=utc),
                pendulum.DateTime(2020, 2, 1, tzinfo=utc),
            ),
            id="subsequent",
        ),
    ],
)
@pytest.mark.parametrize(
    ("timetable", "start_date", "expected_start", "expected_end"),
    [
        pytest.param(
            MONTHLY_RELATIVEDELTA_TIMETABLE,
            pendulum.DateTime(2025, 1, 15, tzinfo=utc),
            pendulum.DateTime(2026, 5, 15, tzinfo=utc),
            pendulum.DateTime(2026, 6, 15, tzinfo=utc),
            id="monthly",
        ),
        pytest.param(
            YEARLY_RELATIVEDELTA_TIMETABLE,
            pendulum.DateTime(2020, 3, 10, tzinfo=utc),
            pendulum.DateTime(2025, 3, 10, tzinfo=utc),
            pendulum.DateTime(2026, 3, 10, tzinfo=utc),
            id="yearly",
        ),
    ],
)
@time_machine.travel(pendulum.DateTime(2026, 6, 29, tzinfo=utc))
def test_no_catchup_calendar_delta_aligns_to_start_date(
    timetable: Timetable,
    start_date: pendulum.DateTime,
    expected_start: pendulum.DateTime,
    expected_end: pendulum.DateTime,
    last_automated_data_interval: DataInterval | None,
) -> None:
    """``catchup=False`` with a relativedelta in months/years must stay aligned
    to ``start_date`` and not drift onto a fixed 30-day/365-day epoch grid."""
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=TimeRestriction(earliest=start_date, latest=None, catchup=False),
    )
    assert next_info == DagRunInfo.interval(start=expected_start, end=expected_end)


@time_machine.travel(pendulum.DateTime(2026, 6, 29, 12, tzinfo=utc))
def test_no_catchup_calendar_delta_without_start_date_ends_now() -> None:
    """With no ``start_date`` to anchor on, the interval simply ends at now."""
    next_info = MONTHLY_RELATIVEDELTA_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
    )
    assert next_info == DagRunInfo.interval(
        start=pendulum.DateTime(2026, 5, 29, 12, tzinfo=utc),
        end=pendulum.DateTime(2026, 6, 29, 12, tzinfo=utc),
    )


@time_machine.travel(pendulum.DateTime(2026, 6, 29, tzinfo=utc))
def test_no_catchup_calendar_delta_uses_one_period_at_a_time_clamping() -> None:
    """Boundaries advance one relativedelta period at a time, so day-clamping is
    path-dependent: Jan 31 + 1 month clamps to Feb 28, and because each step starts
    from the previous boundary (not from Jan 31), the 28 then sticks --
    Feb 28 -> Mar 28 -> ... -> May 28 -> Jun 28. A single multiplied jump off
    ``start_date`` would instead re-clamp from the 31st and land elsewhere
    (Jan 31 + 5 months -> Jun 30)."""
    next_info = MONTHLY_RELATIVEDELTA_TIMETABLE.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(
            earliest=pendulum.DateTime(2025, 1, 31, tzinfo=utc), latest=None, catchup=False
        ),
    )
    assert next_info == DagRunInfo.interval(
        start=pendulum.DateTime(2026, 5, 28, tzinfo=utc),
        end=pendulum.DateTime(2026, 6, 28, tzinfo=utc),
    )


@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_CRON_TIMETABLE, id="cron"),
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_catchup_next_info_starts_at_previous_interval_end(timetable: Timetable) -> None:
    """If ``catchup=True``, the next interval starts at the previous's end."""
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=PREV_DATA_INTERVAL,
        restriction=TimeRestriction(earliest=START_DATE, latest=None, catchup=True),
    )
    expected_end = PREV_DATA_INTERVAL_END + datetime.timedelta(hours=1)
    assert next_info == DagRunInfo.interval(start=PREV_DATA_INTERVAL_END, end=expected_end)


@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(HOURLY_CRON_TIMETABLE, id="cron"),
        pytest.param(HOURLY_TIMEDELTA_TIMETABLE, id="timedelta"),
        pytest.param(HOURLY_RELATIVEDELTA_TIMETABLE, id="relativedelta"),
    ],
)
def test_validate_success(timetable: Timetable) -> None:
    timetable.validate()


@pytest.mark.parametrize(
    ("timetable", "error_message"),
    [
        pytest.param(
            CronDataIntervalTimetable("0 0 1 13 0", utc),
            "[0 0 1 13 0] is not acceptable, out of range",
            id="invalid-cron",
        ),
        pytest.param(
            DeltaDataIntervalTimetable(datetime.timedelta()),
            "schedule interval must be positive, not datetime.timedelta(0)",
            id="zero-timedelta",
        ),
        pytest.param(
            DeltaDataIntervalTimetable(dateutil.relativedelta.relativedelta()),
            "schedule interval must be positive, not relativedelta()",
            id="zero-relativedelta",
        ),
        pytest.param(
            DeltaDataIntervalTimetable(datetime.timedelta(days=-1)),
            # Dynamically formatted since different Python versions display timedelta differently.
            f"schedule interval must be positive, not {datetime.timedelta(days=-1)!r}",
            id="negative-timedelta",
        ),
        pytest.param(
            DeltaDataIntervalTimetable(dateutil.relativedelta.relativedelta(days=-1)),
            "schedule interval must be positive, not relativedelta(days=-1)",
            id="negative-relativedelta",
        ),
    ],
)
def test_validate_failure(timetable: Timetable, error_message: str) -> None:
    with pytest.raises(AirflowTimetableInvalid) as ctx:
        timetable.validate()
    assert str(ctx.value) == error_message


def test_cron_interval_serialize():
    data = HOURLY_CRON_TIMETABLE.serialize()
    assert data == {"expression": "0 * * * *", "timezone": "UTC", "run_immediately": True}
    tt = CronDataIntervalTimetable.deserialize(data)
    assert isinstance(tt, CronDataIntervalTimetable)
    assert tt._expression == HOURLY_CRON_TIMETABLE._expression
    assert tt._timezone == HOURLY_CRON_TIMETABLE._timezone


@pytest.mark.parametrize(
    ("timetable", "expected_data"),
    [
        (HOURLY_RELATIVEDELTA_TIMETABLE, {"delta": {"hours": 1}, "run_immediately": True}),
        (HOURLY_TIMEDELTA_TIMETABLE, {"delta": 3600.0, "run_immediately": True}),
    ],
)
def test_delta_interval_serialize(timetable, expected_data):
    data = timetable.serialize()
    assert data == expected_data
    tt = DeltaDataIntervalTimetable.deserialize(data)
    assert isinstance(tt, DeltaDataIntervalTimetable)
    assert tt._delta == timetable._delta


@pytest.mark.parametrize(
    ("trigger_at", "expected_interval"),
    [
        # Arbitrary trigger time.
        pytest.param(
            pendulum.DateTime(2022, 8, 8, 1, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2022, 8, 7, tzinfo=utc),
                pendulum.DateTime(2022, 8, 8, tzinfo=utc),
            ),
            id="adhoc",
        ),
        # Trigger time falls exactly on interval boundary.
        pytest.param(
            pendulum.DateTime(2022, 8, 8, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2022, 8, 7, tzinfo=utc),
                pendulum.DateTime(2022, 8, 8, tzinfo=utc),
            ),
            id="exact",
        ),
    ],
)
def test_cron_infer_manual_data_interval_alignment(
    trigger_at: pendulum.DateTime,
    expected_interval: DataInterval,
) -> None:
    timetable = CronDataIntervalTimetable("@daily", utc)
    assert timetable.infer_manual_data_interval(run_after=trigger_at) == expected_interval


@pytest.mark.parametrize(
    ("last_data_interval", "expected_info"),
    [
        pytest.param(
            DataInterval(
                pendulum.DateTime(2022, 8, 7, tzinfo=utc),
                pendulum.DateTime(2022, 8, 8, tzinfo=utc),
            ),
            DagRunInfo.interval(
                pendulum.DateTime(2022, 8, 8, tzinfo=utc),
                pendulum.DateTime(2022, 8, 9, tzinfo=utc),
            ),
            id="exact",
        ),
        pytest.param(
            # Previous data interval does not align with the current timetable.
            # This is possible if the user edits a DAG with existing runs.
            DataInterval(
                pendulum.DateTime(2022, 8, 7, 1, tzinfo=utc),
                pendulum.DateTime(2022, 8, 8, 1, tzinfo=utc),
            ),
            DagRunInfo.interval(
                pendulum.DateTime(2022, 8, 8, tzinfo=utc),
                pendulum.DateTime(2022, 8, 9, tzinfo=utc),
            ),
            id="changed",
        ),
    ],
)
def test_cron_next_dagrun_info_alignment(last_data_interval: DataInterval, expected_info: DagRunInfo):
    timetable = CronDataIntervalTimetable("@daily", utc)
    info = timetable.next_dagrun_info(
        last_automated_data_interval=last_data_interval,
        restriction=TimeRestriction(None, None, True),
    )
    assert info == expected_info


@pytest.mark.parametrize(
    ("timetable", "run_after", "expected_interval"),
    [
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 3, 10, 7, 30, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2024, 3, 9, 7, tzinfo=utc),
                pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            ),
            id="new-york-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2024, 3, 9, 7, tzinfo=utc),
                pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            ),
            id="new-york-dst-gap-exact",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("Europe/Zurich")),
            pendulum.DateTime(2023, 3, 26, 1, 30, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2023, 3, 25, 1, tzinfo=utc),
                pendulum.DateTime(2023, 3, 26, 1, tzinfo=utc),
            ),
            id="zurich-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("Australia/Lord_Howe")),
            pendulum.DateTime(2024, 10, 5, 15, 30, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2024, 10, 4, 15, 30, tzinfo=utc),
                pendulum.DateTime(2024, 10, 5, 15, 30, tzinfo=utc),
            ),
            id="lord-howe-half-hour-dst-gap",
        ),
        pytest.param(
            # make_aware pins fold=1, so the 1am tick on the fold day is its second
            # occurrence (06:00Z) and has not happened yet at 05:30Z.
            CronDataIntervalTimetable("0 1 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 11, 3, 5, 30, tzinfo=utc),
            DataInterval(
                pendulum.DateTime(2024, 11, 1, 5, tzinfo=utc),
                pendulum.DateTime(2024, 11, 2, 5, tzinfo=utc),
            ),
            id="new-york-fold",
        ),
    ],
)
def test_cron_infer_manual_data_interval_dst(
    timetable: CronDataIntervalTimetable,
    run_after: pendulum.DateTime,
    expected_interval: DataInterval,
):
    """The inferred interval must not be zero-length, nor end after ``run_after``."""
    interval = timetable.infer_manual_data_interval(run_after=run_after)
    assert interval == expected_interval
    assert interval.start < interval.end
    assert interval.end <= run_after


@pytest.mark.parametrize(
    ("timetable", "run_after", "expected_info"),
    [
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 3, 10, 7, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
                pendulum.DateTime(2024, 3, 11, 6, tzinfo=utc),
            ),
            id="new-york-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("Europe/Zurich")),
            pendulum.DateTime(2023, 3, 26, 1, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2023, 3, 26, 1, tzinfo=utc),
                pendulum.DateTime(2023, 3, 27, tzinfo=utc),
            ),
            id="zurich-dst-gap",
        ),
    ],
)
def test_cron_next_dagrun_info_after_dst_manual_run(
    timetable: CronDataIntervalTimetable,
    run_after: pendulum.DateTime,
    expected_info: DagRunInfo,
):
    """A zero-length interval here would trip the point-in-time guard and skip a period."""
    manual_interval = timetable.infer_manual_data_interval(run_after=run_after)
    info = timetable.next_dagrun_info(
        last_automated_data_interval=manual_interval,
        restriction=TimeRestriction(None, None, True),
    )
    assert info == expected_info


@pytest.mark.parametrize(
    ("timetable", "current_time", "expected_info"),
    [
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 3, 10, 7, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2024, 3, 9, 7, tzinfo=utc),
                pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            ),
            id="new-york-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2024, 3, 9, 7, tzinfo=utc),
                pendulum.DateTime(2024, 3, 10, 7, tzinfo=utc),
            ),
            id="new-york-dst-gap-exact",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("Europe/Zurich")),
            pendulum.DateTime(2023, 3, 26, 1, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2023, 3, 25, 1, tzinfo=utc),
                pendulum.DateTime(2023, 3, 26, 1, tzinfo=utc),
            ),
            id="zurich-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 2 * * *", pendulum.timezone("Australia/Lord_Howe")),
            pendulum.DateTime(2024, 10, 5, 15, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2024, 10, 4, 15, 30, tzinfo=utc),
                pendulum.DateTime(2024, 10, 5, 15, 30, tzinfo=utc),
            ),
            id="lord-howe-half-hour-dst-gap",
        ),
        pytest.param(
            CronDataIntervalTimetable("0 1 * * *", pendulum.timezone("America/New_York")),
            pendulum.DateTime(2024, 11, 3, 5, 30, tzinfo=utc),
            DagRunInfo.interval(
                pendulum.DateTime(2024, 11, 1, 5, tzinfo=utc),
                pendulum.DateTime(2024, 11, 2, 5, tzinfo=utc),
            ),
            id="new-york-fold",
        ),
    ],
)
def test_cron_next_dagrun_info_no_catchup_dst(
    timetable: CronDataIntervalTimetable,
    current_time: pendulum.DateTime,
    expected_info: DagRunInfo,
) -> None:
    """``_skip_to_latest`` must not propose a run whose period has not elapsed."""
    with time_machine.travel(current_time, tick=False):
        info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=None, latest=None, catchup=False),
        )
    assert info is not None
    assert info == expected_info
    assert info.run_after <= current_time


class TestCronIntervalDst:
    """
    Test cron interval timetable can correctly enter a DST boundary.

    Zurich (Switzerland) is chosen since it is +1/+2 DST, making it a bit easier
    to get my head around the mental timezone conversion.

    In 2023, DST entered on 26th Mar, 2am local clocks (1am UTC) were turned
    forward to 3am. DST exited on 29th Oct, 3am local clocks (1am UTC) were
    turned backward to 2am (making the 2:XX hour fold).
    """

    def test_entering_exact(self) -> None:
        timetable = CronDataIntervalTimetable("0 3 * * *", timezone="Europe/Zurich")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2023, 3, 24, tz=utc),
            latest=None,
            catchup=True,
        )

        # Last run before DST. Interval starts and ends on 2am UTC (local time is +1).
        next_info = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 24, 2, tz=utc),
            pendulum.datetime(2023, 3, 25, 2, tz=utc),
        )

        # Crossing the DST switch. Interval starts on 2am UTC (local time +1)
        # but ends on 1am UTC (local time is +2).
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 25, 2, tz=utc),
            pendulum.datetime(2023, 3, 26, 1, tz=utc),
        )

        # In DST. Interval starts and ends on 1am UTC (local time is +2).
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 26, 1, tz=utc),
            pendulum.datetime(2023, 3, 27, 1, tz=utc),
        )

    def test_entering_skip(self) -> None:
        timetable = CronDataIntervalTimetable("0 2 * * *", timezone="Europe/Zurich")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2023, 3, 24, tz=utc),
            latest=None,
            catchup=True,
        )

        # Last run before DST. Interval starts and ends on 1am UTC (local time is +1).
        next_info = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 24, 1, tz=utc),
            pendulum.datetime(2023, 3, 25, 1, tz=utc),
        )

        # Crossing the DST switch. Interval starts on 1am UTC (local time +1)
        # and ends on 1am UTC (local time is +2) since the 2am wall clock time
        # does not logically exist due to entering DST.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 25, 1, tz=utc),
            pendulum.datetime(2023, 3, 26, 1, tz=utc),
        )

        # In DST. Interval starts on 1am UTC (local time is +2 but 2am local
        # time is not possible) and ends on 0am UTC.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 3, 26, 1, tz=utc),
            pendulum.datetime(2023, 3, 27, 0, tz=utc),
        )

    def test_exiting_exact(self) -> None:
        timetable = CronDataIntervalTimetable("0 3 * * *", timezone="Europe/Zurich")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2023, 10, 27, tz=utc),
            latest=None,
            catchup=True,
        )

        # Last run in DST. Interval starts and ends on 1am UTC (local time is +2).
        next_info = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 27, 1, tz=utc),
            pendulum.datetime(2023, 10, 28, 1, tz=utc),
        )

        # Crossing the DST switch. Interval starts on 1am UTC (local time +2)
        # and ends on 2am UTC (local time +1).
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 28, 1, tz=utc),
            pendulum.datetime(2023, 10, 29, 2, tz=utc),
        )

        # Out of DST. Interval starts and ends on 2am UTC (local time is +1).
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 29, 2, tz=utc),
            pendulum.datetime(2023, 10, 30, 2, tz=utc),
        )

    def test_exiting_fold(self) -> None:
        timetable = CronDataIntervalTimetable("0 2 * * *", timezone="Europe/Zurich")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2023, 10, 27, tz=utc),
            latest=None,
            catchup=True,
        )

        # Last run before folding. Interval starts and ends on 0am UTC (local
        # time is +2).
        next_info = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 27, 0, tz=utc),
            pendulum.datetime(2023, 10, 28, 0, tz=utc),
        )

        # Account for folding. Interval starts on 0am UTC (local time +2) and
        # ends on 1am UTC (local time +1). There are two 2am local times on the
        # 29th due to folding. We end on the second one (fold=1. There's no
        # logical reason here; this is simply what Airflow has been doing since
        # a long time ago, and there's no point breaking it.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 28, 0, tz=utc),
            pendulum.datetime(2023, 10, 29, 1, tz=utc),
        )

        # Stepping out of DST. Interval starts from the folded 2am local time
        # (1am UTC out of DST) since that is when the previous interval ended.
        # It ends at 1am UTC (local time is +1) normally.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2023, 10, 29, 1, tz=utc),
            pendulum.datetime(2023, 10, 30, 1, tz=utc),
        )


class TestCronIntervalDstNonTrivial:
    """
    These tests are similar to TestCronIntervalDst but with a different cron.

    The original test cases are from apache/airflow#7999. In 2020 at Los Angeles,
    DST started on 8th Mar; 10am UTC was turned from 2am UTC-8 to 3am UTC-7.
    """

    def test_7_to_8_entering(self):
        timetable = CronDataIntervalTimetable("0 7-8 * * *", timezone="America/Los_Angeles")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2020, 3, 7, tz=utc),
            latest=None,
            catchup=True,
        )

        # Triggers as expected before the interval touches the DST transition.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 7, 7 + 8, tz=utc),
            pendulum.datetime(2020, 3, 7, 8 + 8, tz=utc),
        )

        # This interval ends an hour early since it includes the DST switch!
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 7, 8 + 8, tz=utc),
            pendulum.datetime(2020, 3, 8, 7 + 7, tz=utc),
        )

        # We're fully into DST so the interval is as expected.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 8, 7 + 7, tz=utc),
            pendulum.datetime(2020, 3, 8, 8 + 7, tz=utc),
        )

    def test_7_and_9_entering(self):
        timetable = CronDataIntervalTimetable("0 7,9 * * *", timezone="America/Los_Angeles")
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2020, 3, 7, tz=utc),
            latest=None,
            catchup=True,
        )

        # Triggers as expected before the interval touches the DST transition.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 7, 7 + 8, tz=utc),
            pendulum.datetime(2020, 3, 7, 9 + 8, tz=utc),
        )

        # This interval ends an hour early since it includes the DST switch!
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 7, 9 + 8, tz=utc),
            pendulum.datetime(2020, 3, 8, 7 + 7, tz=utc),
        )

        # We're fully into DST so the interval is as expected.
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=next_info.data_interval,
            restriction=restriction,
        )
        assert next_info
        assert next_info.data_interval == DataInterval(
            pendulum.datetime(2020, 3, 8, 7 + 7, tz=utc),
            pendulum.datetime(2020, 3, 8, 9 + 7, tz=utc),
        )


def test_fold_scheduling():
    timetable = CronDataIntervalTimetable("*/30 * * * *", timezone="Europe/Zurich")
    restriction = TimeRestriction(
        earliest=pendulum.datetime(2023, 10, 28, 23, 30, tz=utc),  # Locally 1:30 (DST).
        latest=None,
        catchup=True,
    )

    # Still in DST, acting normally.
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=restriction,
    )
    assert next_info
    assert next_info.data_interval == DataInterval(
        pendulum.datetime(2023, 10, 28, 23, 30, tz=utc),
        pendulum.datetime(2023, 10, 29, 0, 0, tz=utc),  # Locally 2am (DST).
    )
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=next_info.data_interval,
        restriction=restriction,
    )
    assert next_info
    assert next_info.data_interval == DataInterval(
        pendulum.datetime(2023, 10, 29, 0, 0, tz=utc),
        pendulum.datetime(2023, 10, 29, 0, 30, tz=utc),  # Locally 2:30 (DST).
    )

    # Crossing into fold.
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=next_info.data_interval,
        restriction=restriction,
    )
    assert next_info
    assert next_info.data_interval == DataInterval(
        pendulum.datetime(2023, 10, 29, 0, 30, tz=utc),
        pendulum.datetime(2023, 10, 29, 1, 0, tz=utc),  # Locally 2am (fold, not DST).
    )

    # In the "fold zone".
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=next_info.data_interval,
        restriction=restriction,
    )
    assert next_info
    assert next_info.data_interval == DataInterval(
        pendulum.datetime(2023, 10, 29, 1, 0, tz=utc),
        pendulum.datetime(2023, 10, 29, 1, 30, tz=utc),  # Locally 2am (fold, not DST).
    )

    # Stepping out of fold.
    next_info = timetable.next_dagrun_info(
        last_automated_data_interval=next_info.data_interval,
        restriction=restriction,
    )
    assert next_info
    assert next_info.data_interval == DataInterval(
        pendulum.datetime(2023, 10, 29, 1, 30, tz=utc),
        pendulum.datetime(2023, 10, 29, 2, 0, tz=utc),  # Locally 3am (not DST).
    )


class TestRunImmediately:
    """
    Regression tests for ``run_immediately`` on ``CronDataIntervalTimetable`` and
    ``DeltaDataIntervalTimetable``.

    Mirrors the pause/resume scenario from apache/airflow#79500 and #79142: a
    DAG with a ``start_date`` in the past, ``catchup=False``, and a cron tick
    that was missed while paused. Before this fix, ``run_immediately`` had no
    effect at all on these timetables (the parameter didn't exist); after the
    fix, ``run_immediately=False`` must defer to the next future tick instead
    of firing the missed one immediately.
    """

    # Fixed "now": 21:05 UTC. The 21:00 tick just fired 5 minutes ago.
    NOW = pendulum.DateTime(2026, 6, 15, 21, 5, tzinfo=utc)
    PAST_START_DATE = pendulum.DateTime(2026, 1, 1, tzinfo=utc)

    MISSED_TICK_START = pendulum.DateTime(2026, 6, 14, 21, 0, tzinfo=utc)
    MISSED_TICK_END = pendulum.DateTime(2026, 6, 15, 21, 0, tzinfo=utc)
    NEXT_TICK_END = pendulum.DateTime(2026, 6, 16, 21, 0, tzinfo=utc)

    @time_machine.travel(NOW)
    def test_cron_run_immediately_true_default_fires_missed_tick(self) -> None:
        """Default behavior (run_immediately=True) is unchanged: fires the missed tick."""
        timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=True)
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(start=self.MISSED_TICK_START, end=self.MISSED_TICK_END)

    @time_machine.travel(NOW)
    def test_cron_run_immediately_false_defers_to_next_tick(self) -> None:
        """This is the actual regression test: run_immediately=False with a past
        start_date must NOT fire the missed tick -- it must wait for tomorrow's 21:00."""
        timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=False)
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(start=self.MISSED_TICK_END, end=self.NEXT_TICK_END)

    @time_machine.travel(NOW)
    def test_cron_run_immediately_timedelta_within_buffer_fires(self) -> None:
        """run_immediately=timedelta(minutes=10): the missed tick was 5 min ago, within
        the 10-minute buffer, so it should still fire immediately."""
        timetable = CronDataIntervalTimetable(
            "0 21 * * *", utc, run_immediately=datetime.timedelta(minutes=10)
        )
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(start=self.MISSED_TICK_START, end=self.MISSED_TICK_END)

    @time_machine.travel(NOW)
    def test_cron_run_immediately_timedelta_outside_buffer_defers(self) -> None:
        """run_immediately=timedelta(minutes=1): the missed tick was 5 min ago, OUTSIDE
        the 1-minute buffer, so it should defer to the next tick."""
        timetable = CronDataIntervalTimetable(
            "0 21 * * *", utc, run_immediately=datetime.timedelta(minutes=1)
        )
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(start=self.MISSED_TICK_END, end=self.NEXT_TICK_END)

    @time_machine.travel(NOW)
    def test_cron_run_immediately_false_pause_resume_defers(self) -> None:
        """The exact pause/resume scenario: a DAG that already had a run long ago,
        then was paused across a missed tick, then unpaused. With run_immediately=False
        it must still defer, not just on first activation."""
        timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=False)
        old_run_end = pendulum.DateTime(2026, 6, 10, 21, 0, tzinfo=utc)
        last_automated_data_interval = DataInterval(
            start=pendulum.DateTime(2026, 6, 9, 21, 0, tzinfo=utc),
            end=old_run_end,
        )
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=last_automated_data_interval,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(start=self.MISSED_TICK_END, end=self.NEXT_TICK_END)

    @time_machine.travel(NOW)
    def test_delta_run_immediately_false_defers_to_next_tick(self) -> None:
        """Same regression, but for DeltaDataIntervalTimetable (e.g. schedule=timedelta(days=1))."""
        timetable = DeltaDataIntervalTimetable(datetime.timedelta(days=1), run_immediately=False)
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info is not None
        assert next_info.data_interval.end > self.NOW

    def test_cron_run_immediately_serialization_roundtrip(self) -> None:
        for value in (True, False, datetime.timedelta(minutes=7)):
            timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=value)
            data = timetable.serialize()
            restored = CronDataIntervalTimetable.deserialize(data)
            assert restored._run_immediately == value

    def test_delta_run_immediately_serialization_roundtrip(self) -> None:
        for value in (True, False, datetime.timedelta(minutes=7)):
            timetable = DeltaDataIntervalTimetable(datetime.timedelta(hours=1), run_immediately=value)
            data = timetable.serialize()
            restored = DeltaDataIntervalTimetable.deserialize(data)
            assert restored._run_immediately == value

    def test_deserialize_missing_run_immediately_defaults_true(self) -> None:
        """Old serialized DAGs (pre-fix) have no 'run_immediately' key at all.
        They must deserialize as True, preserving their old behavior exactly."""
        old_data = {"expression": "0 21 * * *", "timezone": "UTC"}
        restored = CronDataIntervalTimetable.deserialize(old_data)
        assert restored._run_immediately is True

    @time_machine.travel(pendulum.DateTime(2026, 6, 15, 21, 0, 2, tzinfo=utc))
    def test_cron_run_immediately_false_no_gap_does_not_skip(self) -> None:
        """Regression for the bug seunggabi found: a normal re-parse 2 seconds
        after the tick, with NO pause/gap, must NOT skip the run just because
        run_immediately=False. Only a real gap should trigger the gate."""
        timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=False)
        last_automated_data_interval = DataInterval(
            start=pendulum.DateTime(2026, 6, 13, 21, 0, tzinfo=utc),
            end=pendulum.DateTime(2026, 6, 14, 21, 0, tzinfo=utc),
        )
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=last_automated_data_interval,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(
            start=pendulum.DateTime(2026, 6, 14, 21, 0, tzinfo=utc),
            end=pendulum.DateTime(2026, 6, 15, 21, 0, tzinfo=utc),
        )

    @time_machine.travel(pendulum.DateTime(2026, 6, 15, 21, 0, 2, tzinfo=utc))
    def test_cron_run_immediately_false_real_gap_still_defers(self) -> None:
        """Contrast case: last run was days ago (a real pause), so the gate
        should still apply and defer, proving the gap-check doesn't
        accidentally disable run_immediately entirely."""
        timetable = CronDataIntervalTimetable("0 21 * * *", utc, run_immediately=False)
        last_automated_data_interval = DataInterval(
            start=pendulum.DateTime(2026, 6, 9, 21, 0, tzinfo=utc),
            end=pendulum.DateTime(2026, 6, 10, 21, 0, tzinfo=utc),
        )
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=last_automated_data_interval,
            restriction=TimeRestriction(earliest=self.PAST_START_DATE, latest=None, catchup=False),
        )
        assert next_info == DagRunInfo.interval(
            start=pendulum.DateTime(2026, 6, 15, 21, 0, tzinfo=utc),
            end=pendulum.DateTime(2026, 6, 16, 21, 0, tzinfo=utc),
        )
