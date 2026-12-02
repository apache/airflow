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
Timetables of the Calendar Manager provider.

The provider's timetables: WeekDayTimetable, ValidDayTimetable and BusinessDayTimetable (days of the week, days of a
period, n-th business day), and NamedScheduleTimetable (a schedule saved on the Timetable designer page, used by name).
All take any time zone and whether to observe daylight saving time, and are safe at clock changes and against the
scheduler / Dag-processor race.

This package imports nothing until it is used: a Dag file that imports `airflow.providers.calendarmanager.timetables.named_schedule` loads only the
timetable code, not the designer page (FastAPI) or pandas (needed by BusinessDayTimetable only). The Airflow plugin is
in `airflow.providers.calendarmanager.plugins.timetable_designer`.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # for type checkers and editors only: nothing is imported at run time until used
    from airflow.providers.calendarmanager.timetables.businessday import BusinessDayTimetable
    from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
    from airflow.providers.calendarmanager.timetables.validday import ValidDayTimetable
    from airflow.providers.calendarmanager.timetables.weekday import WeekDayTimetable

_EXPORTS = {
    "WeekDayTimetable": "airflow.providers.calendarmanager.timetables.weekday",
    "ValidDayTimetable": "airflow.providers.calendarmanager.timetables.validday",
    "BusinessDayTimetable": "airflow.providers.calendarmanager.timetables.businessday",
    "NamedScheduleTimetable": "airflow.providers.calendarmanager.timetables.named_schedule",
}

__all__ = ["BusinessDayTimetable", "NamedScheduleTimetable", "ValidDayTimetable", "WeekDayTimetable"]


def __getattr__(name: str) -> Any:
    """`from ...timetables import WeekDayTimetable` imports that module only when asked."""
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(module), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
