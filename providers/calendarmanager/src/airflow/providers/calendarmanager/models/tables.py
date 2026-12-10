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

from sqlalchemy import Boolean, DateTime, Integer, MetaData, String, Text
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.orm import Mapped, mapped_column, registry

from airflow.models.base import _get_schema, naming_convention

# The provider's tables are kept apart from Airflow core's metadata, so they are created and migrated only through
# this provider's database manager (``airflow db migrate``).
calendarmanager_metadata = MetaData(schema=_get_schema(), naming_convention=naming_convention)
_registry = registry(metadata=calendarmanager_metadata)
Base = _registry.generate_base()
Base.__allow_unmapped__ = True

# A picked-days schedule can hold thousands of dates: more than MySQL's 64 KB TEXT.
LongText = Text().with_variant(MEDIUMTEXT(), "mysql")


class ScheduleModel(Base):
    """A schedule saved on the Timetable designer page: one row per name."""

    __tablename__ = "calendarmanager_schedule"

    name: Mapped[str] = mapped_column(String(64), primary_key=True)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    observe_dst: Mapped[bool] = mapped_column(Boolean, nullable=False)
    skip_holidays: Mapped[bool] = mapped_column(Boolean, nullable=False)
    # This schedule's own holidays: a JSON list of {name, rule}. NULL means it has none of its own and uses the shared list.
    holidays: Mapped[str | None] = mapped_column(Text, nullable=True)
    times: Mapped[str] = mapped_column(Text, nullable=False)  # JSON list of "HH:MM"
    business_hours: Mapped[str | None] = mapped_column(Text, nullable=True)  # JSON object, or null
    rule: Mapped[str] = mapped_column(LongText, nullable=False)  # JSON object
    updated_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_by: Mapped[str] = mapped_column(String(500), nullable=False)


class HolidayModel(Base):
    """One holiday rule of the holiday list; ``position`` keeps the order the list was saved in."""

    __tablename__ = "calendarmanager_holiday"

    position: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    rule: Mapped[str] = mapped_column(Text, nullable=False)  # JSON object
