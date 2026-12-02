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

import bisect
import calendar
import datetime
import logging
import sys
import time
from typing import Any

import pendulum
from pendulum import Date, Time

from airflow.providers.calendarmanager.timetables.dst_safe import week_number
from airflow.providers.calendarmanager.timetables.holidays import HolidaysTimetable, _parse_time
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

log = logging.getLogger(__name__)


class WeekDayTimetable(HolidaysTimetable):
    """
    Timetable that runs on given days of the week at given times.

    Timetable that runs at every configured day of
    the week + configured time within that day, excluding holidays.

    Example usage:

    .. code-block:: python

        from airflow.providers.calendarmanager.timetables import WeekDayTimetable

        dag_id = "..."
        with DAG(
            dag_id=dag_id,
            schedule=WeekDayTimetable(
                dag_id=dag_id,
                days_of_the_week=[pendulum.MONDAY],
                times=[Time(8, 20), Time(9, 20), Time(10, 20)],
            ),
            start_date=datetime.datetime(2023, 1, 1),
        ):
            ...
    """

    def __init__(
        self,
        days_of_the_week: list[int],
        times: list[Time],
        week_interval: int = 1,
        week_offset: int = 0,
        **kwargs,
    ):
        """
        Create a timetable that runs on given days of the week.

        :param days_of_the_week: Days of the week (0-6) to schedule on. Note that Pendulum provides
                                 human-readable constants, for example: [pendulum.MONDAY, pendulum.TUESDAY].
        :param times: Times to schedule on, e.g. [Time(10,30), Time(14,40)].
        :param week_interval: Only every N-th week (every alternate Friday is 2): exactly every 7 x N days,
                              across year ends too. Week w (dst_safe.week_number: counted continuously, equal
                              to the ISO week number throughout 2026) is active when (w - week_offset) % N == 0.
        :param week_offset: See week_interval.
        """
        if week_interval < 1:
            raise ValueError("week_interval must be 1 or more.")

        if (
            not days_of_the_week or not times
        ):  # would otherwise fail later, in the scheduler, instead of at Dag parse
            raise ValueError("Give at least one day of the week and at least one time.")

        if not all(0 <= i <= 6 for i in days_of_the_week):
            raise ValueError("Weekday values must be between 0 and 6.")

        if not all(isinstance(t, Time) for t in times):
            raise ValueError(f"Time values must be of type {Time.__module__}.{Time.__qualname__}")

        self._days_of_the_week = days_of_the_week
        self._week_interval = week_interval
        self._week_offset = week_offset
        self._times = sorted(times)
        super().__init__(**kwargs)

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        return cls(
            dag_id=data["dag_id"],
            holidays_filepath=data["holidays_filepath"],
            days_of_the_week=data["days_of_the_week"],
            times=[_parse_time(t) for t in data["times"]],
            check_holiday=data["check_holiday"],
            timezone=data["timezone"],
            observe_dst=data.get("observe_dst", True),
            week_interval=data.get("week_interval", 1),
            week_offset=data.get("week_offset", 0),
            dst_safe=data.get("dst_safe", True),
        )

    def serialize(self) -> dict[str, Any]:
        return {
            "days_of_the_week": self._days_of_the_week,
            "times": [str(t) for t in self._times],
            "week_interval": self._week_interval,
            "week_offset": self._week_offset,
        } | super().serialize()

    @property
    def summary(self) -> str:
        return (
            f"Weekdays [{', '.join(calendar.day_abbr[d] for d in self._days_of_the_week)}] at "  # pendulum 3: Monday = 0
            f"[{', '.join(f'{t.hour}:{t.minute:02}' for t in self._times)}]"
        )

    def _is_active_week(self, date: Date) -> bool:
        """Whether the week of `date` is one of the every-`week_interval` weeks (continuous week count)."""
        return (week_number(date) - self._week_offset) % self._week_interval == 0

    def _get_next(self, from_date: Date, from_time: Time) -> tuple[Date, Time]:
        """
        Get the next date and time for a given date and time.

        :param from_date: Date to get next date for
        :param from_time: Time to get next time for
        :return:
        """
        skip_days_of_week = [d for d in range(7) if d not in self._days_of_the_week]
        latest_time_to_run = max(self._times)
        while True:
            # First rule out if it's a valid day to run on
            if from_date.day_of_week in skip_days_of_week or not self._is_active_week(from_date):
                log.debug(
                    "<Dag id %s>: Checked possible end date %s. It's a %s so skipping to next day.",
                    self._dag_id,
                    from_date,
                    from_date.format("dddd"),
                )
                from_date = from_date.add(days=1)
                from_time = Time(0, 0)
                continue

            # Next, check if there are valid holidays, and if the end date happens to be one
            if from_date in self.holidays.get(from_date.year, {}):
                log.debug(
                    "<Dag id %s>: Checked possible end date %s. It's a holiday so skipping to next day.",
                    self._dag_id,
                    from_date,
                )
                from_date = from_date.add(days=1)
                from_time = Time(0, 0)
                continue

            # At this point we've ruled out invalid days of the week and holidays. Check for valid time.
            if from_time >= latest_time_to_run:
                log.debug(
                    "<Dag id %s>: Checked possible end time %s. It's >= %s so skipping to next day.",
                    self._dag_id,
                    from_time,
                    latest_time_to_run,
                )
                from_date = from_date.add(days=1)
                from_time = Time(0, 0)
                continue

            # At this point we've ruled out all invalid days & times.
            # The date is valid, but we still need to fetch the next valid time in line.
            from_time = self._times[bisect.bisect(self._times, from_time)]
            return from_date, from_time

    def _get_previous(self, from_date: Date, from_time: Time) -> tuple[Date, Time]:
        """
        Return the previous date and time from a given date and time.

        :param from_date: Date from which to get the previous date
        :param from_time: Time from which to get the previous time
        :return:
        """
        skip_days_of_week = [d for d in range(7) if d not in self._days_of_the_week]
        earliest_time_to_run = min(self._times)
        while True:
            # Rule out if there's a previous time to run on in the same day
            if from_time <= earliest_time_to_run:
                log.debug(
                    "<Dag id %s>: Checked possible time %s. It's <= %s so skipping to previous day.",
                    self._dag_id,
                    from_time,
                    earliest_time_to_run,
                )
                from_date = from_date.subtract(days=1)
                from_time = Time(23, 59)
                continue

            # Rule out if it's a valid day to run on
            if from_date.day_of_week in skip_days_of_week or not self._is_active_week(from_date):
                log.debug(
                    "<Dag id %s>: Checked possible date %s. It's a %s so skipping to previous day.",
                    self._dag_id,
                    from_date,
                    from_date.format("dddd"),
                )
                from_date = from_date.subtract(days=1)
                from_time = Time(23, 59)
                continue

            # Check if there are valid holidays, and if the end date happens to be one
            if from_date in self.holidays.get(from_date.year, {}):
                log.debug(
                    "<Dag id %s>: Checked possible date %s. It's a holiday so skipping to previous day.",
                    self._dag_id,
                    from_date,
                )
                from_date = from_date.subtract(days=1)
                from_time = Time(23, 59)
                continue

            # At this point we've ruled out all invalid days & times.
            # The date is valid, and we need to fetch the previous valid time in line.
            from_time = self._times[bisect.bisect_left(self._times, from_time) - 1]
            return from_date, from_time

    def next_dagrun_info(
        self, *, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> DagRunInfo | None:
        """
        Return the next Dag run interval.

        The purpose of this method is to compute a start and end datetime, given the last SCHEDULED interval
        at which the Dag ran.
        :param last_automated_data_interval: The last interval (defined by a start & end datetime) at which this Dag ran
        :param restriction: Scheduling restrictions set by user on Dag level such as start/end date and catchup
        :return:
        """
        if self._dst_safe:
            return self._dst_safe_next_dagrun_info(last_automated_data_interval, restriction)

        boundaries = self._compute_boundaries_and_next_start(last_automated_data_interval, restriction)
        if boundaries is None:  # nothing to schedule
            return None
        _, dag_end_datetime, next_start = boundaries

        # Initialize placeholder end date & time
        if restriction.catchup:
            # Set the same date & time as the first possible start
            from_date: Date = next_start.date()
            from_time: Time = next_start.time()
            log.debug("Catchup is True, checking for an end_date starting from %s", next_start)
        else:
            # catchup is False so jump ahead to now()
            now = pendulum.now(tz=self._timezone)
            from_date = now.date()
            from_time = now.time()
            log.debug("Catchup is False, checking for an end_date starting from %s", now)

        end_date, end_time = self._get_next(from_date, from_time)
        end_dt = pendulum.instance(datetime.datetime.combine(end_date, end_time), tz=self._timezone)

        # Check whether the given end datetime is past the Dag's end datetime
        # If Dag end < run end --> use Dag end
        # If Dag end > run end --> use run end
        if dag_end_datetime is not None:
            end_dt = min(dag_end_datetime, end_dt)

        # sys.argv examples:
        # - Dag processor: ['airflow', 'dag-processor']
        # - Scheduler: ['airflow', 'scheduler']
        is_dag_processor = len(sys.argv) > 1 and sys.argv[1] == "dag-processor"
        if is_dag_processor and not restriction.catchup and last_automated_data_interval:
            # Legacy race guard (dst_safe=False). The interval is [start < now() < end]. When _end_ is reached the
            # scheduler creates the run if it reads dag.next_dagrun_create_after first; if the Dag processor
            # evaluates the timetable first, it moves next_dagrun_create_after one interval ahead and the run is
            # skipped. Reading the dag and dag_run tables from a timetable is not reliable (see
            # https://github.com/apache/airflow/issues/20534), so the previous slot is calculated here instead.

            previous_end_date, previous_end_time = self._get_previous(end_dt.date(), end_dt.time())
            previous_end_dt = pendulum.instance(
                datetime.datetime.combine(previous_end_date, previous_end_time), tz=self._timezone
            )

            buffer_seconds = 2 * 60
            processing_time = pendulum.now(tz=self._timezone)
            sec_after_previous_end_dt = (processing_time - previous_end_dt).total_seconds()
            is_within_buffer = 0 < sec_after_previous_end_dt < buffer_seconds

            if is_within_buffer:
                log.warning(
                    (
                        "<Dag id %s> (Potential) race condition in Dag processor detected. "
                        "Delaying update of dag.next_dagrun_create_after to allow Airflow's scheduler to run. "
                        "Race detection datetime = %s, next interval = [%s - %s], %s seconds into buffer of %s seconds."
                    ),
                    self._dag_id,
                    processing_time,
                    previous_end_dt,
                    end_dt,
                    sec_after_previous_end_dt,
                    buffer_seconds,
                )

                # We cannot avoid the Dag processor from stopping processing. E.g. exit(0) will be observed
                # as a Dag failing to parse which results in an error in the Airflow UI. Therefore, opted for
                # introducing a delay to allow the scheduler to create a Dag run, while the Dag processor is
                # sleeping.

                time.sleep(30)
                # There's a balance between:
                # 1. This sleep period
                # 2. the timetables' intervals
                # 3. Airflow's config AIRFLOW__CORE__DAG_FILE_PROCESSOR_TIMEOUT (default 50)
                # Ensure the sleep period is less than the timetable interval and
                # AIRFLOW__CORE__DAG_FILE_PROCESSOR_TIMEOUT, but large enough for the scheduler to have a good
                # chance of processing a Dag run. Additionally, you can reduce the chance of hitting this race
                # condition by increasing AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL (default 30).

                # At this point, we assume the scheduler did its job in this period and have to return the
                # next start, as if last_automated_data_interval was updated.
                log.warning(
                    "<Dag id %s> Returning delayed interval: [%s - %s]", self._dag_id, previous_end_dt, end_dt
                )
                return DagRunInfo.interval(start=previous_end_dt, end=end_dt)

        log.debug(
            "<Dag id %s>: Returning Dag run schedule interval [%s - %s].",
            self._dag_id,
            next_start,
            end_dt,
        )
        return DagRunInfo.interval(start=next_start, end=end_dt)
