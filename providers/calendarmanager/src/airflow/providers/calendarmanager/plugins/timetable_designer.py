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
The Airflow plugin: the four timetables, and the Timetable designer page (its FastAPI app and React bundle).

Registered by the installed provider (`plugins` in provider.yaml, and the `airflow.plugins` entry point). Every
Airflow component loads it, but only the API server reads
`fastapi_apps` and `react_apps`: they are built on first access, so the scheduler, Dag processor, triggerer and workers
never import FastAPI or build the page's app.
Note: does not hot-reload, so code changes need a restart; saved schedules and holidays are data and need none.
"""

from __future__ import annotations

import logging
from typing import Any, ClassVar

from airflow.plugins_manager import AirflowPlugin
from airflow.providers.calendarmanager.timetables.businessday import BusinessDayTimetable
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
from airflow.providers.calendarmanager.timetables.validday import ValidDayTimetable
from airflow.providers.calendarmanager.timetables.weekday import WeekDayTimetable

log = logging.getLogger(__name__)


class _DesignerPage:
    """A class attribute that imports the designer page the first time Airflow reads it (API server only)."""

    _loaded: ClassVar[dict[str, list]] = {}  # shared by both attributes: the page is built once

    def __init__(self, attribute: str):
        self.attribute = attribute

    def __get__(self, instance: Any, owner: type) -> list:
        if not self._loaded:
            try:  # the page must never keep the timetables from loading
                from airflow.providers.calendarmanager.plugins.designer import FASTAPI_APPS, REACT_APPS

                self._loaded.update(FASTAPI_APPS=FASTAPI_APPS, REACT_APPS=REACT_APPS)
            except Exception:  # pragma: no cover
                log.exception("The Timetable designer page could not be loaded; the timetables still work.")
                self._loaded.update(FASTAPI_APPS=[], REACT_APPS=[])
        return self._loaded[self.attribute]


class TimetableDesignerPlugin(AirflowPlugin):
    """Register the timetables and the Timetable designer page."""

    name = "Timetable designer"
    timetables = [ValidDayTimetable, WeekDayTimetable, BusinessDayTimetable, NamedScheduleTimetable]
    fastapi_apps = _DesignerPage("FASTAPI_APPS")
    react_apps = _DesignerPage("REACT_APPS")  # Airflow 3.1+; ignored by 3.0
