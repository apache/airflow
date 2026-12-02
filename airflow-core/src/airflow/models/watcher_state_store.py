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

from datetime import datetime

from sqlalchemy import PrimaryKeyConstraint, String, Text
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.timezones import timezone
from airflow.models.base import COLLATION_ARGS, Base
from airflow.utils.sqlalchemy import UtcDateTime


class WatcherStateStoreModel(Base):
    """Persist state independently of asset-owned state."""

    __tablename__ = "watcher_state_store"

    fingerprint: Mapped[str] = mapped_column(
        String(64), nullable=False, primary_key=True
    )
    key: Mapped[str] = mapped_column(
        String(512, **COLLATION_ARGS),
        nullable=False,
        primary_key=True,
    )
    value: Mapped[str] = mapped_column(
        Text().with_variant(MEDIUMTEXT, "mysql"),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        UtcDateTime, default=timezone.utcnow, nullable=False
    )

    __table_args__ = (
        PrimaryKeyConstraint(
            "fingerprint", "key",
            name="watcher_state_store_pkey",
        ),
    )
