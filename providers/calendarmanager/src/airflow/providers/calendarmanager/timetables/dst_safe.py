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
Daylight-saving-safe scheduling shared by the timetables.

DST-safe scheduling for the timetables (`dst_safe=True`, the default). With `dst_safe=False` the timetables keep the
original wall-clock arithmetic and the original sleep-based race workaround.

What it changes, and why:

- Interval ends are absolute instants. (Examples in America/Chicago.) A wall-clock time that does not exist (spring
  forward, 02:20 on the second Sunday of March) resolves to the instant after the gap (03:20 CDT). A time that happens twice (fall
  back, 01:20 on the first Sunday of November) resolves to the second occurrence (CST), the same rule as the
  original README. "Is this slot in the past?" is decided by comparing instants, never wall-clock times.
  Python compares two datetimes that share one tzinfo by wall-clock fields and ignores `fold`, so inside the
  repeated hour 01:20 CST (07:20Z) looks *earlier* than 01:25 CDT (06:25Z). Every instant here is therefore
  held in UTC and converted to Central only to pick the calendar day.
- Scheduler / Dag-processor race (catchup=False): instead of sleeping in the Dag processor, a slot that
  passed less than RACE_GUARD_SECONDS ago and is newer than the last created run is returned as the next
  interval. `dag.next_dagrun_create_after` then stays in the past and the scheduler creates the run on its
  next loop, whichever process evaluated first. In Airflow 3 the processor writes `next_dagrun_*` from its
  manager process, so a `time.sleep` there stalls database writes for every Dag that shares the slot.
  (The original `ValidDay`/`BusinessDay` race check also compared `get_previous_valid_date(next_end.date())`,
  which is `next_end`'s own date, so it could never trigger.)
- A 00:00 slot is schedulable, and two slots that collapse into one instant (02:20 and 03:20 on the spring
  switch day) run once.
"""

from __future__ import annotations

import datetime
import logging
from typing import TYPE_CHECKING, Any

import pendulum
from pendulum import Date, DateTime, Time

from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction

log = logging.getLogger(__name__)

# After a slot (an interval end) passes, the scheduler needs a moment to create its Dag run. For this long a
# slot that has no run yet is still reported as the next interval. Same 2 minutes as the original buffer.
RACE_GUARD_SECONDS = 2 * 60

# Safety net so a schedule that never matches cannot hang the Dag processor in an endless loop.
MAX_SEARCH_DAYS = 366 * 8

# "Every N weeks" counts weeks continuously from this Monday, so the weeks run every 7 x N days across year ends.
# (ISO week numbers restart at 1 each year, and a year with 53 ISO weeks broke the rhythm: a fortnightly schedule on
# even weeks skipped weeks 53 and 1, three weeks apart.) Anchored so the count equals the ISO week number throughout
# 2026: schedules saved before this change keep their weeks, and from 2027 the count carries on (54, 55, ...).
WEEK_ZERO = datetime.date(2025, 12, 22)


def week_number(date: datetime.date) -> int:
    """Return the continuous week count of `date` (see WEEK_ZERO)."""
    return (datetime.date(date.year, date.month, date.day) - WEEK_ZERO).days // 7


_WARNED_YEARS: set[tuple[str, int]] = set()  # (dag id, year) already warned about


class DstSafeMixin:
    """
    Add daylight-saving-safe slot arithmetic to a timetable.

    Mixed into `HolidaysTimetable`. Needs `self._dag_id`, `self._timezone`, `self._times` (sorted `Time`s) and
    `self._compute_boundaries_and_next_start`; day validity comes from `get_next_valid_date` /
    `get_previous_valid_date` when the class has them, and from `_days_of_the_week` + holidays otherwise
    (`WeekDayTimetable`).
    """

    # Provided by the timetable class this is mixed into.
    _dag_id: str
    _timezone: Any
    _times: list[Time]

    if TYPE_CHECKING:

        @property
        def holidays(self) -> dict[int, set[datetime.date]]: ...

        def _compute_boundaries_and_next_start(
            self, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
        ) -> tuple[DateTime | None, DateTime | None, DateTime] | None: ...

    # -- valid days -----------------------------------------------------------------------------------------

    def _is_run_day(self, date: Date) -> bool:
        weekdays = getattr(self, "_days_of_the_week", None)
        active_week = getattr(self, "_is_active_week", None)  # WeekDayTimetable(week_interval=...)
        return (
            (weekdays is None or date.day_of_week in weekdays)
            and (active_week is None or active_week(date))
            and date not in self.holidays.get(date.year, {})
        )

    def _valid_date_on_or_after(self, date: Date) -> Date | None:
        if hasattr(self, "get_next_valid_date"):
            return self.get_next_valid_date(date)
        for _ in range(MAX_SEARCH_DAYS):
            if self._is_run_day(date):
                return date
            date = date.add(days=1)
        raise RuntimeError(f"<Dag id {self._dag_id}>: no valid run day found after {date}.")

    def _valid_date_on_or_before(self, date: Date) -> Date | None:
        if hasattr(self, "get_previous_valid_date"):
            return self.get_previous_valid_date(date)
        for _ in range(MAX_SEARCH_DAYS):
            if self._is_run_day(date):
                return date
            date = date.subtract(days=1)
        raise RuntimeError(f"<Dag id {self._dag_id}>: no valid run day found before {date}.")

    # -- slot arithmetic ------------------------------------------------------------------------------------

    def _at(self, date: Date, time: Time) -> DateTime:
        """Resolve a wall-clock (date, time) in the schedule's time zone to an instant, held in UTC."""
        return pendulum.datetime(
            date.year,
            date.month,
            date.day,
            time.hour,
            time.minute,
            time.second,
            time.microsecond,
            tz=self._timezone,
        ).in_timezone("UTC")

    def _day_slots(self, day: Date) -> list[DateTime]:
        """Return the distinct slot instants of a day, ascending."""
        return sorted({self._at(day, time) for time in self._times})

    def _warn_if_holidays_missing(self, slot: DateTime) -> None:
        """Warn when a year is missing from the holidays file business days need."""
        year = slot.in_timezone(self._timezone).year
        if (
            getattr(self, "_check_holidays", False)
            and year not in self.holidays
            and (self._dag_id, year) not in _WARNED_YEARS
        ):
            _WARNED_YEARS.add((self._dag_id, year))
            log.warning(
                "<Dag id %s> The holidays file has no dates for %s; days are calculated as if there were no holidays.",
                self._dag_id,
                year,
            )

    def _next_end(self, floor: DateTime) -> DateTime | None:
        """
        Return the first slot strictly after an instant.

        The first slot strictly after the instant `floor`, or None. The search starts a day early: slot
        instants never decrease as wall-clock times increase, so the first slot whose instant is after
        `floor` is the one wanted, even when `floor` is inside the repeated hour. (That holds across days, not
        within one: on the spring-forward day a time in the missing hour moves an hour later, past a real time
        shortly after it, e.g. 02:30 -> 03:30 CDT is after 03:00 CDT. So a day's slots are sorted by instant.).
        """
        day = self._valid_date_on_or_after(floor.in_timezone(self._timezone).date().subtract(days=1))
        for _ in range(MAX_SEARCH_DAYS):
            if day is None:
                return None
            for end in self._day_slots(day):
                if end > floor:
                    self._warn_if_holidays_missing(end)
                    return end
            day = self._valid_date_on_or_after(day.add(days=1))
        raise RuntimeError(f"<Dag id {self._dag_id}>: no valid run day found after {floor}.")

    def _previous_end(self, ceiling: DateTime) -> DateTime | None:
        """Return the last slot strictly before the instant `ceiling`, or None."""
        day = self._valid_date_on_or_before(ceiling.in_timezone(self._timezone).date().add(days=1))
        for _ in range(MAX_SEARCH_DAYS):
            if day is None:
                return None
            for end in reversed(self._day_slots(day)):
                if end < ceiling:
                    return end
            day = self._valid_date_on_or_before(day.subtract(days=1))
        raise RuntimeError(f"<Dag id {self._dag_id}>: no valid run day found before {ceiling}.")

    def _due_end(self, next_start: DateTime, now: DateTime) -> DateTime | None:
        """Return the slot that has just passed but has no Dag run yet, if any."""
        slot = self._previous_end(now.add(microseconds=1))  # last slot at or before now
        if slot is not None and slot > next_start and (now - slot).total_seconds() < RACE_GUARD_SECONDS:
            return slot
        return None

    def _due_first_end(self, earliest: DateTime | None, now: DateTime) -> DateTime | None:
        """For a Dag with no scheduled run yet: the slot that passed less than RACE_GUARD_SECONDS ago, if any."""
        try:
            slot = self._previous_end(now.add(microseconds=1))
        except RuntimeError:
            return None
        if slot is None or (now - slot).total_seconds() >= RACE_GUARD_SECONDS:
            return None
        if earliest is not None and slot < earliest.in_timezone("UTC"):
            return None  # before the Dag's start_date
        return slot

    def _first_start(self, end: DateTime, earliest: DateTime | None) -> DateTime:
        """Return the start of a first run's interval ending at `end`."""
        try:
            start = self._previous_end(end) or end
        except RuntimeError:
            start = end
        if earliest is not None:
            start = max(start, earliest.in_timezone("UTC"))
        return start

    # -- scheduling -----------------------------------------------------------------------------------------

    def _dst_safe_next_dagrun_info(
        self, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> DagRunInfo | None:
        boundaries = self._compute_boundaries_and_next_start(last_automated_data_interval, restriction)
        if boundaries is None:  # nothing to schedule
            return None
        _, dag_end_datetime, next_start = boundaries

        next_start = next_start.in_timezone("UTC")
        if dag_end_datetime is not None:
            dag_end_datetime = dag_end_datetime.in_timezone("UTC")

        now = pendulum.now(tz="UTC")
        end = None
        if restriction.catchup:
            floor = next_start
        else:
            # catchup is False so jump ahead to now()
            floor = max(next_start, now)
            if last_automated_data_interval is not None:
                end = self._due_end(next_start, now)
            else:
                # The first scheduled run after a Dag is created or unpaused has the same race: the Dag processor
                # can re-evaluate in the second after the slot, before the scheduler created the run, and move on.
                end = self._due_first_end(restriction.earliest, now)
                if end is not None:
                    next_start = self._first_start(end, restriction.earliest)
            if end is not None:
                log.warning(
                    "<Dag id %s> Slot %s passed less than %s seconds ago without a Dag run for it. "
                    "Keeping it as the next interval so the scheduler creates the run.",
                    self._dag_id,
                    end,
                    RACE_GUARD_SECONDS,
                )

        if end is None:
            try:
                end = self._next_end(floor)
            except RuntimeError as e:
                # Never raise in the scheduler or Dag processor: no run day in the search window means no more runs.
                log.error("%s No further Dag runs are scheduled.", e)
                return None
            if end is None:
                return None

        # If Dag end < run end --> use Dag end; if Dag end > run end --> use run end
        if dag_end_datetime is not None:
            if dag_end_datetime <= next_start:
                return None
            end = min(dag_end_datetime, end)

        log.debug(
            "<Dag id %s>: Returning Dag run schedule interval [%s - %s].", self._dag_id, next_start, end
        )
        return DagRunInfo.interval(start=next_start, end=end)
