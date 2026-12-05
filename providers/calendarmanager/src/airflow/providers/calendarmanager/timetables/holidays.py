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
import json
import logging
import os
from typing import Any

import pendulum
from pendulum import DateTime, Time

from airflow.providers.calendarmanager.timetables import zones
from airflow.providers.calendarmanager.timetables.dst_safe import DstSafeMixin
from airflow.providers.calendarmanager.timetables.paths import portable, resolve
from airflow.timetables.base import DataInterval, TimeRestriction, Timetable

log = logging.getLogger(__name__)


def _parse_time(value: str) -> Time:
    """Parse a serialized time of day ("08:20:00") into a pendulum Time."""
    parsed = pendulum.parse(value, exact=True)
    if not isinstance(parsed, Time):
        raise ValueError(f"Expected a time of day, got {value!r}.")
    return parsed


DEFAULT_TIMEZONE = "UTC"


class MissingHolidaysError(ValueError):
    """Business days were requested but the holidays they depend on are not there."""


class HolidaysTimetable(DstSafeMixin, Timetable):
    """
    Base timetable for timetables that skip holidays.

    Base Timetable for timetables that use holidays for scheduling decisions.
    This Timetable is not exposed to the user but provides base implementations for other timetables for code
    reuse.
    """

    def __init__(
        self,
        dag_id: str,
        timezone: str = DEFAULT_TIMEZONE,
        observe_dst: bool = True,
        holidays_filepath: str = "holidays.json",
        check_holiday: bool = False,
        dst_safe: bool = True,
    ):
        """
        Create a timetable that reads holidays from a file.

        :param dag_id: The id to look up in the holidays file
        :param timezone: Any IANA time zone name, e.g. "Europe/Berlin" or "America/Chicago" ("UTC" by default). Times of
                         day are wall-clock times in this zone.
        :param observe_dst: Whether the zone's daylight saving time is observed (default). False runs at the zone's
                            standard time all year: a fixed UTC offset that never moves with the clocks.
        :param holidays_filepath: The holidays JSON file: a name in the scheduling data directory ("holidays.json"),
                                  or an absolute path. Never resolved from the working directory (paths.py).
        :param check_holiday: Whether to skip the dates listed for this Dag id in the holidays file. Off by default:
                              holidays are not used, every Monday-Friday is a business day.
        :param dst_safe: Use the DST-safe interval arithmetic and race guard of `airflow.providers.calendarmanager.timetables.dst_safe`
                         (default). False runs the original wall-clock arithmetic and sleep-based workaround.
        """
        self._dag_id = dag_id
        self._dst_safe = dst_safe

        if not zones.is_valid_zone(timezone):
            raise ValueError(f"The provided timezone '{timezone}' is unknown.")
        self._zone_name = timezone
        self._observe_dst = observe_dst
        self._timezone = zones.resolve_zone(timezone, observe_dst)

        holidays_filepath = resolve(holidays_filepath)
        if check_holiday and not os.path.exists(holidays_filepath):
            raise FileNotFoundError(f"The holidays file {holidays_filepath} was not found!")
        self._holidays_filepath = holidays_filepath

        self._holidays: dict[int, set[datetime.date]] | None = None
        self._holidays_mtime: int | None = None

        self._check_holidays = check_holiday

    def _require_holidays(self) -> None:
        """
        Fail when business days are needed but the Dag has no holidays.

        Business days cannot be calculated without holidays. A Dag id that is missing from the holidays file
        would otherwise mean "no holidays" without a word, so it is an error: list the Dag id with its dates
        (an explicit empty list is allowed) or pass check_holiday=False to run without holidays on purpose.
        """
        if not self._check_holidays:
            return
        with open(self._holidays_filepath) as f:
            if self._dag_id not in json.load(f):
                raise MissingHolidaysError(
                    f"Dag id '{self._dag_id}' has no entry in the holidays file {self._holidays_filepath}. "
                    "Business days need holidays: add the Dag id with its dates, or pass check_holiday=False."
                )

    @property
    def holidays(self) -> dict[int, set[datetime.date]]:
        """
        Return the holidays of the Dag, reloading them when the file changes.

        Returns holidays for the set Dag id. Caches holidays in memory after loading, and reloads them when
        the holidays file changes.

        This way you can "simply" use holidays with `self.holidays`.
        :return:
        """
        mtime = os.stat(self._holidays_filepath).st_mtime_ns if self._check_holidays else None
        if self._holidays is not None and mtime != self._holidays_mtime:
            self._holidays = None
        if self._holidays is None:
            self._holidays_mtime = mtime
            if not self._check_holidays:
                log.debug("check_holiday=False so setting holidays to {}")
                self._holidays = {}
            else:
                try:
                    with open(self._holidays_filepath) as f:
                        all_holidays = json.load(f)
                    log.debug("Loaded holiday dates from %s", self._holidays_filepath)

                    dag_holidays = all_holidays.get(self._dag_id, None)
                    log.debug("Fetched holiday dates for Dag id %s", self._dag_id)

                    # Convert to dict(int(year): set(holiday dates within year)) for fast lookup
                    if dag_holidays:
                        self._holidays = {
                            int(year): {
                                datetime.datetime.strptime(d, "%Y-%m-%d").date() for d in holiday_dates
                            }
                            for year, holiday_dates in dag_holidays.items()
                        }
                        log.debug("Parsed holiday dates for Dag id %s", self._dag_id)
                    else:
                        log.debug("No holiday dates were found for Dag id %s", self._dag_id)
                        self._holidays = {}
                except FileNotFoundError as e:
                    raise FileNotFoundError(
                        f"The holidays file {self._holidays_filepath} was not found!"
                    ) from e
                except Exception as e:
                    raise RuntimeError(
                        f"Could not read the holidays file {self._holidays_filepath}: {e}"
                    ) from e

        return self._holidays

    def infer_manual_data_interval(self, *, run_after: DateTime) -> DataInterval:
        """
        Return the interval following a given time.

        The purpose of this method is to compute a start and end datetime, given a DateTime after which to
        run.

        :param run_after:
        :return:
        """
        log.info("Scheduling manually triggered Dag run at %s", run_after)
        return DataInterval.exact(run_after)

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        """
        Serialize the timetable for the metadata database.

        Airflow (de)serializes timetables to/from the DB. Serialization must be implemented for any additional
        kwargs that the timetable takes in the __init__() method.

        :param data:
        :return:
        """
        return cls(
            dag_id=data["dag_id"],
            timezone=data["timezone"],
            observe_dst=data.get("observe_dst", True),
            holidays_filepath=data["holidays_filepath"],
            check_holiday=data["check_holiday"],
            dst_safe=data.get("dst_safe", True),
        )

    def serialize(self) -> dict[str, Any]:
        """
        Deserialize a timetable stored in the metadata database.

        Airflow (de)serializes timetables to/from the DB. Serialization must be implemented for any additional
        kwargs that the timetable takes in the __init__() method.

        :param data:
        :return:
        """
        return {
            "dag_id": self._dag_id,
            "timezone": self._zone_name,
            "observe_dst": self._observe_dst,
            "holidays_filepath": portable(self._holidays_filepath),
            "check_holiday": self._check_holidays,
            "dst_safe": self._dst_safe,
        }

    def _compute_boundaries_and_next_start(
        self, last_automated_data_interval: DataInterval | None, restriction: TimeRestriction
    ) -> tuple[DateTime | None, DateTime | None, DateTime] | None:
        """
        Compute the scheduling boundaries and the next start.

        This function is a bit of a mixed bag, but it performs basic scheduling logic that every
        Timetable starts with when computing the next interval. For example, it checks if the start date isn't
        beyond the end date (basic scheduling checks). It calculates the start date of the interval to run
        (excluding holidays) and returns the Dag's start date, Dag's end date, and start date of the interval
        to run. After this business logic, every timetable implements its own behaviour to determine the end
        of the interval.

        This function assumes contiguous intervals to calculate the start date!

        :param last_automated_data_interval: Last scheduled interval
        :param restriction: Dag scheduling restrictions such as Dag's start_date and end_date
        :return: Tuple of 3 elements:
                 1. Dag's start datetime (required for further processing in subclasses)
                 2. Dag's end datetime (required for further processing in subclasses)
                 3. Start datetime of interval, subclasses should implement logic to determine end datetime
        """
        dag_start_datetime: DateTime | None = restriction.earliest
        dag_end_datetime: DateTime | None = restriction.latest
        log.debug(
            (
                "<Dag id %s>: Checking if there's anything to schedule between "
                "Dag start_date %s (type %s) and Dag end_date %s (type %s)."
            ),
            self._dag_id,
            dag_start_datetime,
            type(dag_start_datetime),
            dag_end_datetime,
            type(dag_end_datetime),
        )

        if last_automated_data_interval is not None:
            # There was a previous run on the regular schedule.
            # We want contiguous intervals so take the end of the previous interval as the start of the next.

            # Note 1:
            # Users want to be able to change the start_date of a Dag, for example when there's an
            # expected late data delivery. We need to account for this in scheduling. Note that a Dag's
            # start_date and schedule are two separate values, and can thus have different timezones.

            # Note 2:
            # Airflow gives last_automated_data_interval start & end in UTC time!
            # Since we're calculating everything in self._timezone, convert to self._timezone first.
            previous_end = pendulum.instance(last_automated_data_interval.end).in_timezone(self._timezone)
            next_start = previous_end if dag_start_datetime is None else max(dag_start_datetime, previous_end)
            log.debug(
                (
                    "<Dag id %s>: Found prior scheduled interval. "
                    "Taking end of that interval as starting datetime for next interval: %s."
                ),
                self._dag_id,
                next_start,
            )

        else:
            # last_automated_data_interval is None which implies this is the first scheduled run
            if dag_start_datetime is None:
                # No start_date. Don't schedule.
                log.debug("<Dag id %s>: No Dag start_date is set, so not scheduling anything.", self._dag_id)
                return None
            if dag_end_datetime is not None and dag_start_datetime > dag_end_datetime:
                # Past the Dag's scheduled end; don't schedule at all.
                log.debug(
                    "<Dag id %s>: Dag start_date is set beyond Dag end_date, so not scheduling anything.",
                    self._dag_id,
                )
                return None
            if dag_end_datetime is not None and dag_start_datetime == dag_end_datetime:
                # This condition was reached by manually selecting a task in the Airflow UI. In that
                # situation Airflow evaluates a Dag with start and end datetime set to the START of the
                # selected interval.
                log.debug(
                    (
                        "<Dag id %s>: Dag start and end are the same. "
                        "Result of manually selecting an interval in the Airflow UI, "
                        "not scheduling anything."
                    ),
                    self._dag_id,
                )
                return None
            # At this point we know we have a valid Dag start & end date to work with.
            # Note again: we are calculating the first scheduled run here.
            if not restriction.catchup:
                # catchup=False so return next interval from now
                # Scenarios to decide:
                # - Dag start < now --> set next_start to now
                # - Dag start > now --> set next_start to Dag start
                next_start = max(dag_start_datetime, pendulum.now(tz=self._timezone))
            else:
                # catchup=True so return from first valid date from start_date
                next_start = dag_start_datetime

            log.debug(
                ("<Dag id %s>: No prior scheduled run found. First possible starting datetime is %s."),
                self._dag_id,
                next_start,
            )

        return dag_start_datetime, dag_end_datetime, next_start
