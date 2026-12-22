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
from typing import TYPE_CHECKING

import attrs
from croniter import CroniterBadCronError, CroniterBadDateError, croniter

from airflow.sdk.exceptions import AirflowTimetableInvalid

if TYPE_CHECKING:
    from pendulum.tz.timezone import FixedTimezone, Timezone

# NOTE: Keep the never-matches check in sync with airflow-core/src/airflow/timetables/_cron.py
# croniter's year field accepts 1970 to 2099, and by default croniter stops looking after
# 50 years without a match. Searching that whole range tells an expression that never
# matches (such as February 30) apart from one that matches rarely, without newly
# rejecting expressions that have a year field. A fixed start keeps the result
# independent of the clock; get_next() skips its start, so begin one second early.
_CRON_SEARCH_START = datetime.datetime(1970, 1, 1) - datetime.timedelta(seconds=1)
_CRON_SEARCH_YEARS = 2099 - 1970 + 1


# NOTE: Keep in sync with cron_presets in airflow-core/src/airflow/utils/dates.py
# Core cannot be imported from the SDK, so both dicts must be updated together.
CRON_PRESETS: dict[str, str] = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@quarterly": "0 0 1 */3 *",
    "@yearly": "0 0 1 1 *",
}


@attrs.define
class CronMixin:
    """Mixin to provide interface to work with croniter."""

    expression: str
    timezone: str | Timezone | FixedTimezone

    def __attrs_post_init__(self) -> None:
        # Resolve preset aliases (e.g. "@quarterly") to their cron expressions
        # in-place. After this point the original preset string is lost;
        # attrs.evolve, equality, and serialisation all see the resolved form.
        self.expression = CRON_PRESETS.get(self.expression, self.expression)

    def validate(self) -> None:
        try:
            cron = croniter(
                self.expression,
                start_time=_CRON_SEARCH_START,
                max_years_between_matches=_CRON_SEARCH_YEARS,
            )
        except (CroniterBadCronError, CroniterBadDateError) as e:
            raise AirflowTimetableInvalid(str(e))
        # An R field is drawn again every time the expression is read, so one draw cannot show that
        # no date ever matches. Skip the search when the day, month, weekday or year field is random.
        fields = self.expression.split()
        if any(field.startswith(("R", "r")) for field in fields[2:5] + fields[6:]):
            return
        try:
            cron.get_next(datetime.datetime)
        except CroniterBadDateError:
            raise AirflowTimetableInvalid(
                f"Cron expression {self.expression!r} never matches a date, so it is never scheduled; "
                "use schedule=None for a Dag that only runs when triggered"
            ) from None
