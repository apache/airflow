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
import logging
import sys
import time
from typing import Any

import pendulum
from pendulum import Date, Time

from airflow.providers.calendarmanager.timetables.holidays import HolidaysTimetable
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

log = logging.getLogger(__name__)


class BusinessDayTimetable(HolidaysTimetable):
    """
    Timetable for the n-th (or last) business day of a period, at a time of day.

    Requirements:
    (MONTHLY): Every third (3rd) business day of the month starting at 19:00

    (MONTHLY): Every fourth (4th)-sixth (6th) business day of the month starting at 19:00

    2,3 business day is determined by creating a list of all non-holiday business days in the calendar month for a given date, using the pandas.date_range function and the filter function, then returning the index + 1 of the given date, or 0 if the given date is not in the list.

    For example, if the given date were 2023-01-05, and the holidays were the list above for the AUS Dags, you would call the date_range function like this:
                    pandas_datetimes_list: List[datetime] = pandas.date_range(start=datetime.date(year=2023, month=1, day=1), end=datetime.date(year=2023, month=1, day=31), freq='B').to_list()

    Then, take the list of holidays, and filter the datetimes list based on the holidays (assuming the list is a list of datetime objects):
                    business_days = filter(lambda x: x not in holidays, pandas_datetimes_list)

    The resulting business_days list would look like this:
                    [2023-01-02, 2023-01-04, 2023-01-05, 2023-01-06, 2023-01-09, 2023-01-10, 2023-01-11, 2023-01-12, 2023-01-13, 2023-01-16, 2023-01-17, 2023-01-18, 2023-01-19, 2023-01-20, 2023-01-23, 2023-01-24, 2023-01-25, 2023-01-26, 2023-01-30, 2023-01-31]

    In this case, 2023-01-05 is index 2 in the list, so it is the 3rd business day

    In a similar example, the given date 2023-01-27 would be the 0 business day, as it is not contained in the list due to it being a holiday.

    Example usage:

    .. code-block:: python

        from airflow.providers.calendarmanager.timetables import BusinessDayTimetable

        dag_id = "..."
        with DAG(
            dag_id=dag_id,
            schedule=BusinessDayTimetable(dag_id=dag_id, business_days_index=[4, 5, 6], hour=19, minute=0),
            start_date=datetime.datetime(2023, 1, 1),
        ):
            ...
    """

    def __init__(
        self,
        business_days_index: list[int],
        hour: int = 19,
        minute: int = 0,
        period: str = "month",
        months: list[int] | None = None,
        from_end: bool = False,
        validate_holidays: bool = True,
        **kwargs,
    ):
        """
        Create a timetable that runs on the n-th business days of a period.

        :param business_days_index:
        :param hour: This used to be hardcoded to 19, but was later requested to be made configurable.
        :param minute: This used to be hardcoded to 0, but was later requested to be made configurable.
        :param period: The period to apply for valid indices. Possible values "month", "quarter", and "year".
        :param months: Only run in these months (1-12).
        :param from_end: Count the business days from the end of the period (1 = last business day).
        :param validate_holidays: Require the Dag id in the holidays file; deserialization passes False.
        :param kwargs:
        """
        if months is not None and not all(1 <= m <= 12 for m in months):
            raise ValueError("Months must be integers between 1 and 12.")

        valid_periods = {"month": 31, "quarter": 92, "year": 366}

        if period not in valid_periods:
            raise ValueError(f"Argument period can only have values {valid_periods.keys()}.")

        max_days_in_period = valid_periods[period]
        if not business_days_index:
            raise ValueError("Give at least one business day index.")
        if not all(1 <= i <= max_days_in_period for i in business_days_index):
            raise ValueError(f"Business day indices must be integers between 1 and {max_days_in_period}.")
        # An index that no period can reach would make the day search run for years before failing.
        max_business_days = {"month": 23, "quarter": 66, "year": 262}[period]
        if min(business_days_index) > max_business_days:
            raise ValueError(
                f"A {period} has at most {max_business_days} business days; {business_days_index} never match."
            )

        self._business_days_index = business_days_index
        self._hour = hour
        self._minute = minute
        self._times = [Time(hour, minute)]
        self._period = period
        self._months = months
        self._from_end = from_end

        super().__init__(**kwargs)
        if validate_holidays:
            self._require_holidays()

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        """
        Generate a BusinessDayTimetable object from given dict.

        :param data: data to use for initializing a BusinessDayTimetable
        :return: BusinessDayTimetable object
        """
        return cls(
            dag_id=data["dag_id"],
            holidays_filepath=data["holidays_filepath"],
            business_days_index=data["business_days_index"],
            hour=data["hour"],
            minute=data["minute"],
            check_holiday=data["check_holiday"],
            timezone=data["timezone"],
            observe_dst=data.get("observe_dst", True),
            period=data["period"],
            months=data.get("months"),
            from_end=data.get("from_end", False),
            validate_holidays=False,
            dst_safe=data.get("dst_safe", True),
        )

    def serialize(self) -> dict[str, Any]:
        """
        Generate dict representing this timetable.

        :return: dict representing this timetable that can be stored on disk
        """
        return {
            "business_days_index": self._business_days_index,
            "hour": self._hour,
            "minute": self._minute,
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
        return "Business Day Timetable"

    @staticmethod
    def get_period_boundaries(date, period) -> tuple[Date, Date]:
        """
        Return the start and end Date of a given date & period. Required for iterating business days.

        :param date: A date
        :param period: The period for which to return a start and end date. Possible values are "month",
                       "quarter", and "year".
        :return: Tuple containing start and end date of the given date in the period.
        """
        if period == "month":
            return date.start_of(unit="month"), date.end_of(unit="month")
        if period == "quarter":
            months_to_start_of_quarter = (date.month - 1) % 3
            start_of_quarter = date.add(months=-months_to_start_of_quarter).start_of(unit="month")

            months_to_end_of_quarter = (3 - (date.month % 3)) % 3
            end_of_quarter = date.add(months=months_to_end_of_quarter).end_of(unit="month")

            return start_of_quarter, end_of_quarter
        if period == "year":
            return date.start_of(unit="year"), date.end_of(unit="year")
        raise ValueError(f"Period '{period}' is not a supported value.")

    def get_next_valid_date(self, starting_date: Date) -> Date:
        """
        Return the next valid date.

        TODO
        :param starting_date: The date from which to compute the list of business dates.
        :return: The next valid scheduling date in line, given a starting date.
        """
        import pandas as pd  # only BusinessDayTimetable needs pandas: imported when it is used

        date_to_check = starting_date
        while True:
            if self._months and date_to_check.month not in self._months:
                # Not a month to run in, skip the rest of it
                date_to_check = date_to_check.end_of(unit="month").add(days=1)
                continue
            log.debug("Checking if date %s is a valid business day.", date_to_check)
            start_of_period, end_of_period = self.get_period_boundaries(
                date=date_to_check, period=self._period
            )

            # Generate list of business days in the period
            business_days_in_period = pd.date_range(start=start_of_period, end=end_of_period, freq="B")
            business_dates = [ts.to_pydatetime().date() for ts in business_days_in_period.to_list()]

            # Filter holidays from business dates
            business_dates_no_holidays = [
                bd for bd in business_dates if bd not in self.holidays.get(date_to_check.year, {})
            ]

            try:
                date_index = business_dates_no_holidays.index(date_to_check) + 1
                if self._from_end:
                    date_index = len(business_dates_no_holidays) - date_index + 1
                if date_index in self._business_days_index:
                    log.debug(
                        "Returning date %s which has index %s in the period, which is a valid index.",
                        date_to_check,
                        date_index,
                    )
                    return date_to_check
                # Unfortunately have to do some type ping-ponging here
                #   until https://github.com/sdispater/pendulum/pull/732
                next_date_to_check: datetime.date = (date_to_check + pd.tseries.offsets.BusinessDay()).date()

                log.debug(
                    (
                        "Date %s has index %s in the period, which is not a valid index. "
                        "Next date to check: %s"
                    ),
                    date_to_check,
                    date_index,
                    next_date_to_check,
                )

                date_to_check = pendulum.date(
                    year=next_date_to_check.year,
                    month=next_date_to_check.month,
                    day=next_date_to_check.day,
                )
            except ValueError:
                # Unfortunately have to do some type ping-ponging here
                #   until https://github.com/sdispater/pendulum/pull/732
                next_date_to_check = (date_to_check + pd.tseries.offsets.BusinessDay()).date()

                log.debug(
                    "Date %s not found in non-holiday business days. Next date to check: %s",
                    date_to_check,
                    next_date_to_check,
                )

                date_to_check = pendulum.date(
                    year=next_date_to_check.year, month=next_date_to_check.month, day=next_date_to_check.day
                )
                continue

    def get_previous_valid_date(self, ending_date: Date) -> Date:
        """
        Return the previous valid date given an end date.

        :param ending_date: The date from which to compute the list of business dates.
        :return: The previous valid scheduling date in line, given an ending date.
        """
        import pandas as pd  # only BusinessDayTimetable needs pandas: imported when it is used

        date_to_check = ending_date
        while True:
            if self._months and date_to_check.month not in self._months:
                # Not a month to run in, skip the rest of it
                date_to_check = date_to_check.start_of(unit="month").subtract(days=1)
                continue
            log.debug("Checking if date %s is a valid business day.", date_to_check)
            start_of_period, end_of_period = self.get_period_boundaries(
                date=date_to_check, period=self._period
            )

            # Generate list of business days in the period
            business_days_in_period = pd.date_range(start=start_of_period, end=end_of_period, freq="B")
            business_dates = [ts.to_pydatetime().date() for ts in business_days_in_period.to_list()]

            # Filter holidays from business dates
            business_dates_no_holidays = [
                bd for bd in business_dates if bd not in self.holidays.get(date_to_check.year, {})
            ]

            try:
                date_index = business_dates_no_holidays.index(date_to_check) + 1
                if self._from_end:
                    date_index = len(business_dates_no_holidays) - date_index + 1
                if date_index in self._business_days_index:
                    log.debug(
                        "Returning date %s which has index %s in the period, which is a valid index.",
                        date_to_check,
                        date_index,
                    )
                    return date_to_check
                # Unfortunately have to do some type ping-ponging here
                #   until https://github.com/sdispater/pendulum/pull/732
                previous_date_to_check: datetime.date = (
                    date_to_check - pd.tseries.offsets.BusinessDay()
                ).date()

                log.debug(
                    (
                        "Date %s has index %s in the period, which is not a valid index. "
                        "Previous date to check: %s"
                    ),
                    date_to_check,
                    date_index,
                    previous_date_to_check,
                )

                date_to_check = pendulum.date(
                    year=previous_date_to_check.year,
                    month=previous_date_to_check.month,
                    day=previous_date_to_check.day,
                )
            except ValueError:
                # Unfortunately have to do some type ping-ponging here
                # until https://github.com/sdispater/pendulum/pull/732
                previous_date_to_check = (date_to_check - pd.tseries.offsets.BusinessDay()).date()

                log.debug(
                    "Date %s not found in non-holiday business days. Previous date to check: %s",
                    date_to_check,
                    previous_date_to_check,
                )

                date_to_check = pendulum.date(
                    year=previous_date_to_check.year,
                    month=previous_date_to_check.month,
                    day=previous_date_to_check.day,
                )
                continue

    def next_dagrun_info(
        self, *, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> DagRunInfo | None:
        """
        Return the next Dag run interval.

        The purpose of this method is to compute a start and end datetime, given the last SCHEDULED interval at which
        the Dag ran.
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

        # Now figure out the end datetime, given the next start datetime.
        if restriction.catchup:
            # catchup is True so calculate from the previous interval
            date_to_check_from = next_start.date().add(days=1)
        else:
            # catchup is False so jump ahead to now()
            date_to_check_from = pendulum.now(tz=self._timezone).date()
            if date_to_check_from == next_start.date() and next_start.time() >= Time(
                self._hour, self._minute
            ):
                # Avoid returning the same date if user pauses & unpauses on same date after the set hour
                date_to_check_from = date_to_check_from.add(days=1)
            log.debug("Catchup is False so checking for an end_date starting from %s", date_to_check_from)

        next_valid_date = self.get_next_valid_date(starting_date=date_to_check_from)
        next_end = pendulum.datetime(
            year=next_valid_date.year,
            month=next_valid_date.month,
            day=next_valid_date.day,
            hour=self._hour,
            minute=self._minute,
            tz=self._timezone,
        )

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
                hour=self._hour,
                minute=self._minute,
                tz=self._timezone,
            )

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
