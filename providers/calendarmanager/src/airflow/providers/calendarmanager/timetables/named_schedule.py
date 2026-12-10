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
A timetable that follows a schedule saved on the Timetable designer page of the Airflow UI, by name.

.. code-block:: python

    from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable

    with DAG("month_end_close", schedule=NamedScheduleTimetable("month_end_close"), catchup=False):
        ...

Only the name is stored in the serialized Dag; the days, times, time zone and holiday handling are read from the saved
definition (store.py) on every evaluation, so a schedule edited in the UI takes effect at the next Dag parse
or scheduling pass without a deploy. Intervals, clock changes and the scheduler / Dag-processor race are the shared
DST-safe implementation the other timetables use.
"""

from __future__ import annotations

import bisect
import calendar
import datetime
import logging
from collections.abc import Hashable
from typing import Any

import pendulum
from pendulum import Date, Time

from airflow.providers.calendarmanager.timetables import zones
from airflow.providers.calendarmanager.timetables.dst_safe import MAX_SEARCH_DAYS, week_number
from airflow.providers.calendarmanager.timetables.holidays import HolidaysTimetable
from airflow.providers.calendarmanager.timetables.store import (
    ScheduleNotFound,
    can_read,
    describe,
    get_schedule,
    holiday_days,
    location,
    own_holiday_days,
    run_times,
    validate_definition,
    version,
)
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

log = logging.getLogger(__name__)


class NamedScheduleTimetable(HolidaysTimetable):
    """Timetable that follows a schedule saved on the Timetable designer page."""

    def __init__(self, name: str, definition: dict[str, Any] | None = None, validate: bool = True, **kwargs):
        """
        Create a timetable that follows a schedule saved on the Timetable designer page.

        :param name: Name of a schedule saved on the Timetable designer page.
        :param definition: Use this definition instead of the saved one (previews and tests); it is never saved.
        :param validate: Fail now when no such schedule exists. Deserializing a stored Dag passes False, so a deleted
                         schedule never stops the scheduler from loading the Dag: it just has no runs.
        """
        self._name = name
        self._fixed = validate_definition({**definition, "name": name}) if definition else None
        self._loaded_from: Hashable | None = None
        self._definition: dict[str, Any] | None = None
        self._dates: list[datetime.date] = []  # the picked days of a "dates" schedule, ascending
        self._date_set: frozenset[datetime.date] = frozenset()
        self._own_holidays: dict[
            int, frozenset[datetime.date]
        ] = {}  # year -> this schedule's holidays, per definition
        self._times = [Time(0, 0)]
        kwargs.pop("dag_id", None)
        kwargs.pop("check_holiday", None)
        kwargs.pop("timezone", None)
        initial = self._fixed
        # The process that parses a Dag file may not read the database, so it cannot tell whether the schedule exists;
        # the scheduler and the Dag processor's main process look it up when they need it.
        readable = can_read()
        if initial is None and readable:
            try:
                initial = get_schedule(name)
            except ScheduleNotFound:
                if validate:
                    raise
                log.warning(
                    "Schedule %r is not saved in %s: its Dag has no runs until it is.",
                    name,
                    location("schedules"),
                )
        super().__init__(
            dag_id=name,
            timezone=initial["timezone"] if initial else "UTC",
            observe_dst=initial["observe_dst"] if initial else True,
            check_holiday=False,
            **kwargs,
        )
        self._refresh()

    # -- the live definition -----------------------------------------------------------------------------------------

    def _refresh(self) -> dict[str, Any] | None:
        """Re-read the saved definition when it changed; None when the schedule does not exist (any more)."""
        token: Hashable
        if self._fixed is not None:
            definition = self._fixed
            token = ("fixed",)
        else:
            token = version("schedules")
            if token == self._loaded_from and self._definition is not None:
                return self._definition
            try:
                definition = get_schedule(self._name)
            except ScheduleNotFound as e:
                log.warning("%s", e)
                self._loaded_from, self._definition = token, None
                return None
        if token != self._loaded_from or self._definition is not definition:
            self._loaded_from, self._definition = token, definition
            self._zone_name, self._observe_dst = definition["timezone"], definition["observe_dst"]
            self._timezone = zones.resolve_zone(self._zone_name, self._observe_dst)
            self._times = sorted({Time(int(t[:2]), int(t[3:])) for t in run_times(definition)})
            rule = definition["rule"]
            self._dates = (
                [datetime.date.fromisoformat(d) for d in rule["dates"]] if rule["type"] == "dates" else []
            )
            self._date_set = frozenset(self._dates)
            self._own_holidays = {}
        return definition

    # -- which days --------------------------------------------------------------------------------------------------

    def _holidays_in(self, year: int) -> frozenset[datetime.date]:
        """
        Return the days of a year this schedule skips as holidays.

        No days when the schedule does not skip holidays; its own holiday rules when it has them; the shared list
        when it was saved without any of its own.
        """
        definition = self._current()
        if not definition["skip_holidays"]:
            return frozenset()
        own = definition.get("holidays")
        if own is None:
            return holiday_days(year)
        days = self._own_holidays.get(year)
        if days is None:
            days = self._own_holidays[year] = own_holiday_days(own, year)
        return days

    def _runs_on(self, date: Date) -> bool:
        """Whether the loaded definition runs on this day (holidays included when it skips them)."""
        definition = self._current()
        rule = definition["rule"]
        kind = rule["type"]
        if kind == "dates":
            ok = date in self._date_set
        elif kind == "weekly":
            ok = (
                date.weekday() in rule["days"]
                and (week_number(date) - rule["week_offset"]) % rule["week_interval"] == 0
            )
        else:
            if rule["months"] and date.month not in rule["months"]:
                return False
            if kind == "monthly":
                length = calendar.monthrange(date.year, date.month)[1]
                number = length - date.day + 1 if rule["from_end"] else date.day
                ok = number in rule["days"]
            else:  # business: the n-th Monday-Friday of the month, holidays skipped when asked
                if date.weekday() >= 5:
                    return False
                holidays = self._holidays_in(date.year)
                if date in holidays:
                    return False
                days = [
                    d
                    for d in (
                        datetime.date(date.year, date.month, n)
                        for n in range(1, calendar.monthrange(date.year, date.month)[1] + 1)
                    )
                    if d.weekday() < 5 and d not in holidays
                ]
                number = len(days) - days.index(date) if rule["from_end"] else days.index(date) + 1
                ok = number in rule["index"]
        if ok and kind != "business":
            ok = date not in self._holidays_in(date.year)
        return ok

    def _current(self) -> dict[str, Any]:
        """Return the definition loaded by the last `_refresh`."""
        if self._definition is None:
            raise RuntimeError(f"Schedule {self._name!r} is not loaded.")
        return self._definition

    def _is_skipped_holiday(self, date: datetime.date) -> bool:
        return date in self._holidays_in(date.year)

    def get_next_valid_date(self, starting_date: Date) -> Date | None:
        definition = self._refresh()
        if definition is None:
            return None
        if definition["rule"]["type"] == "dates":  # step through the picked days themselves: no search limit
            i = bisect.bisect_left(
                self._dates, datetime.date(starting_date.year, starting_date.month, starting_date.day)
            )
            for picked in self._dates[i:]:
                if not self._is_skipped_holiday(picked):
                    return pendulum.date(picked.year, picked.month, picked.day)
            return None
        day = starting_date
        for _ in range(MAX_SEARCH_DAYS):
            if self._runs_on(day):
                return day
            day = day.add(days=1)
        return None

    def get_previous_valid_date(self, ending_date: Date) -> Date | None:
        definition = self._refresh()
        if definition is None:
            return None
        if definition["rule"]["type"] == "dates":
            i = bisect.bisect_right(
                self._dates, datetime.date(ending_date.year, ending_date.month, ending_date.day)
            )
            for picked in reversed(self._dates[:i]):
                if not self._is_skipped_holiday(picked):
                    return pendulum.date(picked.year, picked.month, picked.day)
            return None
        day = ending_date
        for _ in range(MAX_SEARCH_DAYS):
            if self._runs_on(day):
                return day
            day = day.subtract(days=1)
        return None

    # -- Airflow ---------------------------------------------------------------------------------------------------

    def next_dagrun_info(
        self, *, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> DagRunInfo | None:
        if self._refresh() is None:
            return None  # the schedule was deleted: no runs, and the Dag still loads
        if restriction.earliest is None:
            # A Dag without a start_date (and `airflow dags next-execution`, which asks without one) counts from now, or
            # from where its last run ended; the shared base would otherwise schedule nothing for it.
            start = last_automated_data_interval.end if last_automated_data_interval else pendulum.now("UTC")
            restriction = TimeRestriction(
                earliest=start, latest=restriction.latest, catchup=restriction.catchup
            )
        return self._dst_safe_next_dagrun_info(last_automated_data_interval, restriction)

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        return cls(name=data["name"], validate=False)

    def serialize(self) -> dict[str, Any]:
        if self._fixed is not None:
            raise ValueError("A schedule built from an unsaved definition cannot be serialized.")
        return {"name": self._name}

    @property
    def summary(self) -> str:
        definition = self._refresh()
        return f"{self._name}: {describe(definition)}" if definition else f"{self._name} (not saved)"

    @property
    def description(self) -> str:  # type: ignore[override]  # Timetable declares a plain attribute
        definition = self._refresh()
        return (definition or {}).get("description", "") or self.summary

    def is_run_time(self, instant: pendulum.DateTime) -> bool:
        """
        Return whether an instant is one of this timetable's run times.

        Whether `instant` is one of this timetable's run times, as currently saved: one of the day's times (business
        hours included), on a day the timetable runs (holidays skipped when it skips them), in its time zone.
        """
        if self._refresh() is None:
            return False
        local = instant.in_timezone(self._timezone)
        day = pendulum.date(local.year, local.month, local.day)
        return self.get_next_valid_date(day) == day and instant.in_timezone("UTC") in self._day_slots(day)


def upcoming_runs(
    timetable: HolidaysTimetable, count: int, start: pendulum.DateTime | None = None
) -> list[str]:
    """
    Return the next run times of a Dag on a timetable.

    The next `count` times a Dag on `timetable` runs, as ISO strings in the timetable's own time zone with their UTC
    offset, so a clock change shows as the offset changing. `start` defaults to now.
    """
    if isinstance(timetable, NamedScheduleTimetable):
        timetable._refresh()  # the zone may have changed since the timetable was built
    restriction = TimeRestriction(earliest=start or pendulum.now("UTC"), latest=None, catchup=True)
    last, runs = None, []
    for _ in range(count):
        info = timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        if info is None:
            break
        runs.append(info.run_after.in_timezone(timetable._timezone).isoformat())
        last = info.data_interval
    return runs
