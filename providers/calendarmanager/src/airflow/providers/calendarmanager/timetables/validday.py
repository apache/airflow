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

import calendar
import datetime
import logging
import sys
import time
from collections import defaultdict
from typing import Any

import pendulum
from pendulum import Date, Time

from airflow.providers.calendarmanager.timetables.holidays import HolidaysTimetable, _parse_time
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

log = logging.getLogger(__name__)


class ValidDayTimetable(HolidaysTimetable):
    """
    Timetable for chosen days of a period (month, quarter or year), at a time of day.

    This timetable determines a Dag run interval by:
    - Holiday dates are configured in holidays.json (in ``[calendarmanager] data_dir`` or the provider's bundled data) or a
      custom location specified by the argument "holidays_filepath"
    - The holidays JSON file is structured as {"dag_id": {"year": ["yyyy-mm-dd", "yyyy-mm-dd", ...]}}
    1. Create list of ordered non-holiday dates in the month. So if 2023-01-03 is a holiday you get:
         2023-01-01, 2023-01-02, 2023-01-04, 2023-01-05, ...
    2. Take the index of the given date + 1, so e.g. 2023-01-05 has index 3 + 1 = 4
    3. If the index+1 is between [1-6] -> this is considered a "valid" date
    4. Once a valid date is found, return an interval [last interval end - valid date 10:00 UTC]

    Example usage:

    .. code-block:: python

        from airflow.providers.calendarmanager.timetables import ValidDayTimetable

        dag_id = "..."
        with DAG(
            dag_id=dag_id,
            schedule=ValidDayTimetable(dag_id=dag_id, valid_indices=[1, 2, 3, 4, 5, 6]),
            start_date=datetime.datetime(2023, 1, 1),
        ):
            ...
    """

    def __init__(
        self,
        valid_indices: list[int],
        time: Time,
        period: str = "month",
        months: list[int] | None = None,
        from_end: bool = False,
        **kwargs,
    ):
        """
        Create a timetable that runs on given days of a period.

        :param valid_indices: Day-of-month indices which should be considered "valid". Values between 1-31.
        :param time: The time to run at.
        :param period: The period to apply for valid indices. Possible values "month", "quarter", and "year".
        :param months: Only run in these months (1-12), e.g. [1, 4, 7, 10] for the first month of each quarter.
        :param from_end: Count the indices from the end of the period (1 = last day), e.g. the last 7 days.
        """
        if months is not None and not all(1 <= m <= 12 for m in months):
            raise ValueError("Months must be integers between 1 and 12.")

        if not isinstance(time, Time):
            raise ValueError(f"Time values must be of type {Time.__module__}.{Time.__qualname__}")

        valid_periods = {"month": 31, "quarter": 92, "year": 366}

        if period not in valid_periods:
            raise ValueError(f"Argument period can only have values {valid_periods.keys()}.")

        max_days_in_period = valid_periods[period]
        if not valid_indices:
            raise ValueError("Give at least one day index.")
        if not all(1 <= i <= max_days_in_period for i in valid_indices):
            raise ValueError(f"Indices must be integers between 1 and {max_days_in_period}.")
        # e.g. day 31 in a list of 30-day months never occurs, and the day search would run for years
        if period == "month" and min(valid_indices) > max(
            calendar.monthrange(2024, m)[1] for m in (months or range(1, 13))
        ):
            raise ValueError(f"Indices {valid_indices} never occur in months {months or 'of the year'}.")

        self._valid_indices = valid_indices
        self._months = months
        self._from_end = from_end
        self._time = time
        self._times = [time]
        self._period = period

        super().__init__(**kwargs)

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        """
        Generate a ValidDayTimetable object from given dict.

        :param data: data to use for initializing a ValidDayTimetable
        :return: ValidDayTimetable object
        """
        return cls(
            dag_id=data["dag_id"],
            holidays_filepath=data["holidays_filepath"],
            valid_indices=data["valid_indices"],
            time=_parse_time(data["time"]),
            check_holiday=data["check_holiday"],
            timezone=data["timezone"],
            observe_dst=data.get("observe_dst", True),
            period=data["period"],
            months=data.get("months"),
            from_end=data.get("from_end", False),
            dst_safe=data.get("dst_safe", True),
        )

    def serialize(self) -> dict[str, Any]:
        """
        Generate dict representing this timetable.

        :return: dict representing this timetable that can be stored on disk
        """
        return {
            "valid_indices": self._valid_indices,
            "time": str(self._time),
            "period": self._period,
            "months": self._months,
            "from_end": self._from_end,
        } | super().serialize()

    @property
    def summary(self) -> str:
        """
        Timetable summary string to display in the Airflow UI.

        :return: Value to display in the Airflow UI
        """
        return f"Valid days {self._valid_indices} in {self._period} at {self._time.hour}:{self._time.minute:02} {self._zone_name}"

    @staticmethod
    def get_n_days_in_period(date_to_check: Date, period: str) -> int:
        """
        Calculate the number of days in the given period {month, quarter, year} of a given date.

        :param date_to_check:
        :param period:
        :return:
        """
        if period == "month":
            return calendar.monthrange(date_to_check.year, date_to_check.month)[1]

        if period == "quarter":
            # Couldn't find an out-of-the-box solution to give number of days in a given quarter, so DIY
            # Define month-to-quarter mapping
            month_to_quarter_mapping = {
                1: 1,
                2: 1,
                3: 1,
                4: 2,
                5: 2,
                6: 2,
                7: 3,
                8: 3,
                9: 3,
                10: 4,
                11: 4,
                12: 4,
            }

            # And the inverse; a quarter-to-months mapping
            quarter_to_months = defaultdict(list)
            for month, quarter in month_to_quarter_mapping.items():
                quarter_to_months[quarter].append(month)

            # Iterate over all months in the quarter of the given date
            n_days_in_quarter = 0
            for month in quarter_to_months[month_to_quarter_mapping[date_to_check.month]]:
                n_days_in_quarter += calendar.monthrange(date_to_check.year, month)[1]

            return n_days_in_quarter

        if period == "year":
            return 366 if calendar.isleap(date_to_check.year) else 365

        raise ValueError(f"Period '{period}' is not a supported value.")

    @staticmethod
    def get_all_days_in_period(date: Date, period: str) -> list[datetime.date]:
        """
        Generate a list of all days (Date objects) in the period of a given date.

        :param date: Date in the period
        :param period: Period for which to generate dates. Possible values are "month", "quarter", and "year".
        :return: List of all days in the period of the given date
        """
        if period == "month":
            first_day_in_period = datetime.date(date.year, date.month, 1)
        elif period == "quarter":
            first_day_in_period = datetime.date(date.year, (date.month - 1) // 3 * 3 + 1, 1)
        elif period == "year":
            first_day_in_period = datetime.date(date.year, 1, 1)
        else:
            raise ValueError(f"Period '{period}' is not a supported value.")

        n_days_in_period = ValidDayTimetable.get_n_days_in_period(date_to_check=date, period=period)
        return [first_day_in_period + datetime.timedelta(days=i) for i in range(n_days_in_period)]

    @staticmethod
    def first_date_in_next_period(date: Date, period: str) -> Date:
        """
        Return the first date in the next period.

        Return the first date in the next period. For example, given a "month" period and 2024-11-15 would
        return 2024-12-01.

        :param date:
        :param period:
        :return:
        """
        if period == "month":
            return date.end_of(unit="month").add(days=1)
        if period == "quarter":
            months_to_next_quarter = (3 - (date.month % 3)) % 3
            return date.add(months=months_to_next_quarter).end_of(unit="month").add(days=1)
        if period == "year":
            return date.end_of(unit="year").add(days=1)
        raise ValueError(f"Period '{period}' is not a supported value.")

    @staticmethod
    def last_date_in_previous_period(date: Date, period: str) -> Date:
        """
        Return the last date in the previous period.

        Return the last date in the previous period. For example, given a "month" period and 2024-11-15 would
        return 2024-10-31.

        :param date:
        :param period:
        :return:
        """
        if period == "month":
            return date.start_of(unit="month").subtract(days=1)
        if period == "quarter":
            months_to_previous_quarter = (date.month - 1) % 3
            return date.subtract(months=months_to_previous_quarter).start_of(unit="month").subtract(days=1)
        if period == "year":
            return date.start_of(unit="year").subtract(days=1)
        raise ValueError(f"Period '{period}' is not a supported value.")

    def get_next_valid_date(self, starting_date: Date) -> Date:
        """
        Return the next valid date.

        :param starting_date: The date from which to compute the next valid date.
        :return: The next valid scheduling date in line, given a starting date.
        """
        # We first figure out a "valid" date to run on. "Valid" is determined by:
        # For each day, take the 0-based index EXCLUDING holidays in the <period>. For example take 2023-01
        # and assume 2023-01-03 is a holiday:
        # - 2023-01-01 (index 0)
        # - 2023-01-02 (index 1)
        # - 2023-01-04 (index 2)
        # - 2023-01-05 (index 3)
        # Next, take the index of the date within that period + 1 and check if it's between 1-6 (inclusive).
        # So e.g. 2023-01-05 is a valid date because 3+1=4 which is between 1-6, meaning the Dag can run on
        # this date.

        date_to_check = starting_date
        while True:
            if self._months and date_to_check.month not in self._months:
                # Not a month to run in, skip the rest of it
                date_to_check = date_to_check.end_of(unit="month").add(days=1)
                continue
            if date_to_check in self.holidays.get(date_to_check.year, {}):
                # Date is defined as holiday, so not a valid date
                log.debug(
                    "Date %s for Dag %s is a holiday, checking the day after.",
                    date_to_check,
                    self._dag_id,
                )
                date_to_check = date_to_check.add(days=1)
                continue
            # Date is not a holiday, now check if the day's index is eligible for scheduling
            all_days_in_period = self.get_all_days_in_period(date=date_to_check, period=self._period)

            non_holidays_in_period = [
                d for d in all_days_in_period if d not in self.holidays.get(date_to_check.year, {})
            ]
            date_index = non_holidays_in_period.index(date_to_check) + 1
            if self._from_end:
                date_index = len(non_holidays_in_period) - date_index + 1
            if date_index in self._valid_indices:
                log.debug(
                    ("Date %s in Dag %s is not a holiday and index+1 is %s which is a valid date to run on."),
                    date_to_check,
                    self._dag_id,
                    date_index,
                )
                return date_to_check
            # Date is not a valid index, check next date.
            # Indices count up through the period, or down when counting from its end
            if (
                date_index < min(self._valid_indices)
                if self._from_end
                else date_index > max(self._valid_indices)
            ):
                log.debug(
                    (
                        "Date %s for Dag %s has index+1 %s which is invalid. "
                        "Since index %s > largest valid index (%s), skipping to next period."
                    ),
                    date_to_check,
                    self._dag_id,
                    date_index,
                    date_index,
                    max(self._valid_indices),
                )
                date_to_check = self.first_date_in_next_period(date=date_to_check, period=self._period)
            else:
                log.debug(
                    "Date %s for Dag %s has index+1 %s which is invalid, checking the day after.",
                    date_to_check,
                    self._dag_id,
                    date_index,
                )
                date_to_check = date_to_check.add(days=1)

    def get_previous_valid_date(self, ending_date: Date) -> Date:
        """
        Return the previous valid date.

        :param ending_date:
        :return:
        """
        date_to_check = ending_date
        while True:
            if self._months and date_to_check.month not in self._months:
                # Not a month to run in, skip the rest of it
                date_to_check = date_to_check.start_of(unit="month").subtract(days=1)
                continue
            if date_to_check in self.holidays.get(date_to_check.year, {}):
                # Date is defined as holiday, so not a valid date
                log.debug(
                    "Date %s for Dag %s is a holiday, checking the day before.",
                    date_to_check,
                    self._dag_id,
                )
                date_to_check = date_to_check.subtract(days=1)
                continue
            # Date is not a holiday, now check if the day's index is eligible for scheduling
            all_days_in_period = self.get_all_days_in_period(date=date_to_check, period=self._period)

            non_holidays_in_period = [
                d for d in all_days_in_period if d not in self.holidays.get(date_to_check.year, {})
            ]
            date_index = non_holidays_in_period.index(date_to_check) + 1
            if self._from_end:
                date_index = len(non_holidays_in_period) - date_index + 1
            if date_index in self._valid_indices:
                log.debug(
                    ("Date %s in Dag %s is not a holiday and index+1 is %s which is a valid date to run on."),
                    date_to_check,
                    self._dag_id,
                    date_index,
                )
                return date_to_check
            # Date is not a valid index, check previous date.
            if (
                date_index > max(self._valid_indices)
                if self._from_end
                else date_index < min(self._valid_indices)
            ):
                log.debug(
                    (
                        "Date %s for Dag %s has index+1 %s which is invalid. "
                        "Since index %s < smallest valid index (%s), skipping to previous period."
                    ),
                    date_to_check,
                    self._dag_id,
                    date_index,
                    date_index,
                    min(self._valid_indices),
                )
                date_to_check = self.last_date_in_previous_period(date=date_to_check, period=self._period)
            else:
                log.debug(
                    "Date %s for Dag %s has index+1 %s which is invalid, checking the day before.",
                    date_to_check,
                    self._dag_id,
                    date_index,
                )
                date_to_check = date_to_check.subtract(days=1)

    def next_dagrun_info(
        self, *, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> DagRunInfo | None:
        """
        Return the next Dag run interval.

        The purpose of this method is to compute a start and end datetime, given the last SCHEDULED interval
        at which the Dag ran.

        :param last_automated_data_interval: The last interval (defined by a start & end datetime) at which
                                             this Dag ran
        :param restriction: Scheduling restrictions set by user on Dag level such as start/end date and catchup
        :return:
        """
        if self._dst_safe:
            return self._dst_safe_next_dagrun_info(last_automated_data_interval, restriction)

        boundaries = self._compute_boundaries_and_next_start(last_automated_data_interval, restriction)
        if boundaries is None:  # nothing to schedule
            return None
        _, dag_end_datetime, next_start = boundaries

        # Now figure out the end datetime, given the next start datetime.
        if restriction.catchup:
            # catchup is True so calculate from the previous interval
            if next_start.time() >= self._time:
                date_to_check_from = next_start.date().add(days=1)
            else:
                date_to_check_from = next_start.date()
            log.debug("Catchup is True, checking for an end_date starting from %s", date_to_check_from)
        else:
            # catchup is False so jump ahead to now()
            date_to_check_from = pendulum.now(tz=self._timezone).date()
            if date_to_check_from == next_start.date() and next_start.time() >= self._time:
                # Avoid checking the same date if user unpauses on same date after :00
                date_to_check_from = date_to_check_from.add(days=1)
            log.debug("Catchup is False, checking for an end_date starting from %s", date_to_check_from)

        next_valid_date = self.get_next_valid_date(starting_date=date_to_check_from)
        next_end = pendulum.datetime(
            year=next_valid_date.year, month=next_valid_date.month, day=next_valid_date.day, tz=self._timezone
        ).set(hour=self._time.hour, minute=self._time.minute)

        # Check whether the given end datetime is past the Dag's end datetime
        # If Dag end < run end --> use Dag end
        # If Dag end > run end --> use run end
        if dag_end_datetime is not None:
            next_end = min(dag_end_datetime, next_end)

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

            previous_end_date = self.get_previous_valid_date(next_end.date())
            previous_end = pendulum.datetime(
                year=previous_end_date.year,
                month=previous_end_date.month,
                day=previous_end_date.day,
                tz=self._timezone,
            ).set(hour=self._time.hour, minute=self._time.minute)

            buffer_seconds = 2 * 60
            processing_time = pendulum.now(tz=self._timezone)
            sec_after_previous_end = (processing_time - previous_end).total_seconds()
            is_within_buffer = 0 < sec_after_previous_end < buffer_seconds

            if is_within_buffer:
                log.warning(
                    (
                        "<Dag id %s> (Potential) race condition in Dag processor detected. "
                        "Delaying update of dag.next_dagrun_create_after to allow Airflow's scheduler to run. "
                        "Race detection datetime = %s, next interval = [%s - %s], %s seconds into buffer of %s seconds."
                    ),
                    self._dag_id,
                    processing_time,
                    previous_end,
                    next_end,
                    sec_after_previous_end,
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
                    "<Dag id %s> Returning delayed interval: [%s - %s]",
                    self._dag_id,
                    previous_end,
                    next_end,
                )
                return DagRunInfo.interval(start=previous_end, end=next_end)

        log.debug("Returning Dag run schedule interval [%s - %s].", next_start, next_end)
        return DagRunInfo.interval(start=next_start, end=next_end)
