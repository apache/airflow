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
from typing import TYPE_CHECKING, Any

from dateutil.relativedelta import relativedelta
from pendulum import DateTime

from airflow._shared.timezones.timezone import coerce_datetime, parse_timezone, utcnow
from airflow.timetables._cron import CronMixin
from airflow.timetables._delta import DeltaMixin
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable

if TYPE_CHECKING:
    from airflow.timetables.base import TimeRestriction

Delta = datetime.timedelta | relativedelta


class _DataIntervalTimetable(Timetable):
    """
    Basis for timetable implementations that schedule data intervals.

    This kind of timetable classes create periodic data intervals from an
    underlying schedule representation (e.g. a cron expression, or a timedelta
    instance), and schedule a DagRun at the end of each interval.
    """

    def _skip_to_latest(
        self, earliest: DateTime | None, last_automated_data_interval: DataInterval | None
    ) -> DateTime:
        """
        Bound the earliest time a run can be scheduled.

        This is called when ``catchup=False``. See docstring of subclasses for
        exact skipping behaviour of a schedule.

        ``last_automated_data_interval`` distinguishes a normal, on-schedule
        parse (the next due interval directly follows the last run) from a
        real gap after a pause. ``run_immediately`` only applies in the gap
        case; a normal re-parse must never skip an on-time run.
        """
        raise NotImplementedError()

    def _align_to_next(self, current: DateTime) -> DateTime:
        """
        Align given time to the next scheduled time.

        For fixed schedules (e.g. every midnight); this finds the next time that
        aligns to the declared time, if the given time does not align. If the
        schedule is not fixed (e.g. every hour), the given time is returned.
        """
        raise NotImplementedError()

    def _align_to_prev(self, current: DateTime) -> DateTime:
        """
        Align given time to the previous scheduled time.

        For fixed schedules (e.g. every midnight); this finds the prev time that
        aligns to the declared time, if the given time does not align. If the
        schedule is not fixed (e.g. every hour), the given time is returned.

        It is not enough to use ``_get_prev(_align_to_next())``, since when a
        DAG's schedule changes, this alternative would make the first scheduling
        after the schedule change remain the same.
        """
        raise NotImplementedError()

    def _get_next(self, current: DateTime) -> DateTime:
        """Get the first schedule after the current time."""
        raise NotImplementedError()

    def _get_prev(self, current: DateTime) -> DateTime:
        """Get the last schedule before the current time."""
        raise NotImplementedError()

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        earliest = restriction.earliest
        if not restriction.catchup:
            earliest = self._skip_to_latest(earliest, last_automated_data_interval)
        elif earliest is not None:
            earliest = self._align_to_next(earliest)
        if last_automated_data_interval is None:
            # First run; schedule the run at the first available time matching
            # the schedule, and retrospectively create a data interval for it.
            if earliest is None:
                return None
            start = earliest
        else:  # There's a previous run.
            # Alignment is needed when DAG has new schedule interval.
            align_last_data_interval_end = self._align_to_prev(last_automated_data_interval.end)
            if earliest is not None:
                # Catchup is False or DAG has new start date in the future.
                # Make sure we get the later one.
                start = max(align_last_data_interval_end, earliest)
            else:
                # Data interval starts from the end of the previous interval.
                start = align_last_data_interval_end

            # A schedule change (e.g. a coarser cron) can realign `start` onto or
            # before the previous run's start, colliding with the (dag_id,
            # logical_date) unique constraint and stalling the scheduler on "run
            # already exists; skipping dagrun creation". One retry past it is
            # provably enough for both shipped subclasses; fail loudly instead of
            # retrying indefinitely, which would hang the scheduler for every Dag
            # if `_get_next` ever stopped strictly advancing.
            if start <= last_automated_data_interval.start:
                start = self._get_next(start)
                if start <= last_automated_data_interval.start:
                    raise ValueError(
                        f"{type(self).__name__} timetable did not advance past "
                        f"{last_automated_data_interval.start} after one retry"
                    )
        if restriction.latest is not None and start > restriction.latest:
            return None
        end = self._get_next(start)
        return DagRunInfo.interval(start=start, end=end)


class CronDataIntervalTimetable(CronMixin, _DataIntervalTimetable):
    """
    Timetable that schedules data intervals with a cron expression.

    This corresponds to ``schedule=<cron>``, where ``<cron>`` is either
    a five/six-segment representation, or one of ``cron_presets``.

    The implementation extends on croniter to add timezone awareness. This is
    because croniter works only with naive timestamps, and cannot consider DST
    when determining the next/previous time.

    Don't pass ``@once`` in here; use ``OnceTimetable`` instead.

    *run_immediately* controls whether, on the first run or right after an
    unpause, the most recently completed interval is scheduled immediately,
    or whether Airflow waits for the next one.

    * If *True* (default, preserves old behavior), always schedule the most
      recent completed interval immediately.
    * If *False*, never schedule it immediately -- wait for the next interval.
    * If a ``timedelta``, schedule it immediately only if that interval's end
      is within the timedelta of now.
    """

    def __init__(
        self,
        cron: str,
        timezone,
        *,
        run_immediately: bool | datetime.timedelta = True,
    ) -> None:
        super().__init__(cron, timezone)
        self._run_immediately = run_immediately

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        from airflow.serialization.decoders import decode_run_immediately

        return cls(
            data["expression"],
            parse_timezone(data["timezone"]),
            run_immediately=decode_run_immediately(data.get("run_immediately", True)),
        )

    def serialize(self) -> dict[str, Any]:
        from airflow.serialization.encoders import encode_run_immediately, encode_timezone

        return {
            "expression": self._expression,
            "timezone": encode_timezone(self._timezone),
            "run_immediately": encode_run_immediately(self._run_immediately),
        }

    def _skip_to_latest(
        self, earliest: DateTime | None, last_automated_data_interval: DataInterval | None
    ) -> DateTime:
        """
        Bound the earliest time a run can be scheduled.

        The logic is that we move start_date up until one period before, so the
        current time is AFTER the period end, and the job can be created...

        This is slightly different from the delta version at terminal values.
        If the next schedule should start *right now*, we want the data interval
        that start now, not the one that ends now.
        """
        current_time = coerce_datetime(utcnow())
        last_start = self._get_prev(current_time)
        next_start = self._get_next(last_start)
        if next_start == current_time:  # Current time is on interval boundary.
            latest_start = last_start
        elif next_start > current_time:  # Current time is between boundaries.
            latest_start = self._get_prev(last_start)
        else:
            raise ValueError("next schedule shouldn't be earlier")

        if earliest is not None:
            latest_start = max(latest_start, self._align_to_next(earliest))

        if (
            last_automated_data_interval is not None
            and self._align_to_prev(last_automated_data_interval.end) >= latest_start
        ):
            # No gap: the next due interval directly follows the last run.
            # This is a normal, on-schedule parse, not a resume-after-pause.
            # run_immediately must not apply here, or a routine re-parse a
            # few seconds after the tick would wrongly skip an on-time run.
            return latest_start

        return self._apply_run_immediately(latest_start)

    def _apply_run_immediately(self, latest_start: DateTime) -> DateTime:
        """Gate ``latest_start`` (the most recently completed interval) behind run_immediately."""
        if self._run_immediately is True:  # Check exactly for True; timedeltas evaluate truthy too.
            return latest_start
        if self._run_immediately is False:  # Explicit False: always defer, no grace buffer.
            return self._get_next(latest_start)

        # isinstance(self._run_immediately, datetime.timedelta): explicit grace buffer.
        fire_time = self._get_next(latest_start)
        current_time = coerce_datetime(utcnow())
        gap_to_past = current_time - fire_time
        if gap_to_past <= self._run_immediately:
            return latest_start
        return fire_time  # Defer to the next interval instead.

    def infer_manual_data_interval(self, *, run_after: DateTime) -> DataInterval:
        # Get the last complete period before run_after, e.g. if a DAG run is
        # scheduled at each midnight, the data interval of a manually triggered
        # run at 1am 25th is between 0am 24th and 0am 25th.
        end = self._align_to_prev(run_after)
        return DataInterval(start=self._get_prev(end), end=end)


class DeltaDataIntervalTimetable(DeltaMixin, _DataIntervalTimetable):
    """
    Timetable that schedules data intervals with a time delta.

    This corresponds to ``schedule=<delta>``, where ``<delta>`` is
    either a ``datetime.timedelta`` or ``dateutil.relativedelta.relativedelta``
    instance.

    *run_immediately* controls whether, on the first run or right after an
    unpause, the most recently completed interval is scheduled immediately,
    or whether Airflow waits for the next one.

    * If *True* (default, preserves old behavior), always schedule the most
      recent completed interval immediately.
    * If *False*, never schedule it immediately -- wait for the next interval.
    * If a ``timedelta``, schedule it immediately only if that interval's end
      is within the timedelta of now.
    """

    def __init__(
        self,
        delta: Delta,
        *,
        run_immediately: bool | datetime.timedelta = True,
    ) -> None:
        super().__init__(delta)
        self._run_immediately = run_immediately

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        from airflow.serialization.decoders import decode_relativedelta, decode_run_immediately

        delta_data = data["delta"]
        if isinstance(delta_data, dict):
            delta = decode_relativedelta(delta_data)
        else:
            delta = datetime.timedelta(seconds=delta_data)
        return cls(delta, run_immediately=decode_run_immediately(data.get("run_immediately", True)))

    def serialize(self) -> dict[str, Any]:
        from airflow.serialization.encoders import encode_relativedelta, encode_run_immediately

        delta: Any
        if isinstance(self._delta, datetime.timedelta):
            delta = self._delta.total_seconds()
        else:
            delta = encode_relativedelta(self._delta)
        return {"delta": delta, "run_immediately": encode_run_immediately(self._run_immediately)}

    @staticmethod
    def _relativedelta_in_seconds(delta: relativedelta) -> int:
        return (
            delta.years * 365 * 24 * 60 * 60
            + delta.months * 30 * 24 * 60 * 60
            + delta.days * 24 * 60 * 60
            + delta.hours * 60 * 60
            + delta.minutes * 60
            + delta.seconds
        )

    def _round(self, dt: DateTime, anchor: DateTime) -> DateTime:
        """
        Floor ``dt`` to the latest schedule boundary at or before it.

        Months/years have no fixed second count, so the epoch-grid rounding
        used for fixed deltas would drift. For them we anchor on ``anchor``
        (the start_date) and advance one period at a time, so boundaries match
        the catchup=True grid -- relativedelta day-clamping is path-dependent
        (e.g. Jan 31 -> Feb 28 -> Mar 28), so a multiplied jump would land
        elsewhere. Fixed deltas keep the historical epoch rounding and ignore
        ``anchor``.

        ``anchor`` must be at or before ``dt``; otherwise the forward stepping
        cannot reach ``dt`` and the result is meaningless.
        """
        if isinstance(self._delta, relativedelta) and (self._delta.months or self._delta.years):
            boundary = anchor
            while self._get_next(boundary) <= dt:
                boundary = self._get_next(boundary)
            return boundary
        if isinstance(self._delta, datetime.timedelta):
            delta_in_seconds = self._delta.total_seconds()
        else:
            delta_in_seconds = self._relativedelta_in_seconds(self._delta)
        dt_in_seconds = dt.timestamp()
        rounded_dt = dt_in_seconds - (dt_in_seconds % delta_in_seconds)
        return DateTime.fromtimestamp(rounded_dt, tz=dt.tzinfo)

    def _skip_to_latest(
        self, earliest: DateTime | None, last_automated_data_interval: DataInterval | None
    ) -> DateTime:
        """
        Bound the earliest time a run can be scheduled.

        The logic is that we move start_date up until one period before, so the
        current time is AFTER the period end, and the job can be created...

        This is slightly different from the cron version at terminal values.
        """
        now = coerce_datetime(utcnow())
        rounded_now = self._round(now, earliest or now)  # most recent completed interval end <= now
        latest_start = self._get_prev(rounded_now)
        fire_time = rounded_now

        if earliest is not None and latest_start < earliest:
            latest_start = earliest
            fire_time = self._get_next(latest_start)

        if (
            last_automated_data_interval is not None
            and self._align_to_prev(last_automated_data_interval.end) >= latest_start
        ):
            # No gap: the next due interval directly follows the last run.
            # This is a normal, on-schedule parse, not a resume-after-pause.
            # run_immediately must not apply here, or a routine re-parse a
            # few seconds after the tick would wrongly skip an on-time run.
            return latest_start

        return self._apply_run_immediately(fire_time, latest_start)

    def _apply_run_immediately(self, fire_time: DateTime, latest_start: DateTime) -> DateTime:
        if self._run_immediately is True:  # Check exactly for True; timedeltas evaluate truthy too.
            return latest_start
        if self._run_immediately is False:  # Explicit False: always defer, no grace buffer.
            return fire_time

        # isinstance(self._run_immediately, datetime.timedelta): explicit grace buffer.
        now = coerce_datetime(utcnow())
        gap_to_past = now - fire_time
        if gap_to_past <= self._run_immediately:
            return latest_start
        return fire_time  # Defer to the next interval instead.

    def infer_manual_data_interval(self, run_after: DateTime) -> DataInterval:
        return DataInterval(start=self._get_prev(run_after), end=run_after)
