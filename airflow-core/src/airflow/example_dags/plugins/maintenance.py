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
"""Schedule Tailwind's turbine inspections on the same approved dates each year."""

from __future__ import annotations

import pendulum

from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable


# [START maintenance_timetable]
class MaintenanceTimetable(Timetable):
    """Notify the crew at 06:00 UTC on each annual maintenance date."""

    description = "Tailwind turbine maintenance at 06:00 UTC"
    maintenance_dates = ((2, 12), (5, 7), (10, 21))

    def infer_manual_data_interval(self, *, run_after: pendulum.DateTime) -> DataInterval:
        """A manual preview represents the time it was requested."""
        return DataInterval.exact(run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        """Find the first approved date after the last scheduled notice."""
        last = last_automated_data_interval.end if last_automated_data_interval else None
        bounds = [date for date in (restriction.earliest, last) if date is not None]
        if not restriction.catchup:
            bounds.append(pendulum.now("UTC"))
        if not bounds:
            return None

        earliest = max(bounds)
        year = earliest.in_timezone("UTC").year
        for candidate_year in (year, year + 1):
            for month, day in self.maintenance_dates:
                start = pendulum.datetime(candidate_year, month, day, 6, tz="UTC")
                if start < earliest or start == last:
                    continue
                if restriction.latest is not None and start > restriction.latest:
                    return None
                return DagRunInfo.exact(start)
        return None


class MaintenanceTimetablePlugin(AirflowPlugin):
    """Register the timetable with Airflow when examples are enabled."""

    name = "maintenance_timetable_plugin"
    timetables = [MaintenanceTimetable]


# [END maintenance_timetable]
