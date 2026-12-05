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
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import Index, Integer, String, Text, UniqueConstraint, delete
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.timezones import timezone
from airflow.models.base import COLLATION_ARGS, Base, StringID
from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.utils.sqlalchemy import CompactUUID, UtcDateTime, compact_uuid_default

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


class TaskStateStoreModel(Base):
    """
    Persists key/value state for a task within a single DAG run.

    Scoped to (dag_run_id, task_id, region_id, region_index). Retries of the same task share
    the same rows — that is the point. Different DAG runs have different dag_run_id
    values so they get independent namespaces automatically.

    ``dag_run_id`` has no foreign key: on MySQL the check made every write wait for the
    scheduler's row locks on ``dag_run``. Code that deletes a Dag run must call
    :func:`delete_task_state_of_run`.
    """

    __tablename__ = "task_state_store"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    dag_run_id: Mapped[int] = mapped_column(Integer, nullable=False)
    task_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    region_index: Mapped[int] = mapped_column(Integer, nullable=False, server_default="-1")
    region_id: Mapped[UUID] = mapped_column(
        CompactUUID(),
        nullable=False,
        default=SENTINEL_REGION_ID,
        server_default=compact_uuid_default(SENTINEL_REGION_ID),
    )
    key: Mapped[str] = mapped_column(String(512, **COLLATION_ARGS), nullable=False)

    dag_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    run_id: Mapped[str] = mapped_column(StringID(), nullable=False)

    value: Mapped[str] = mapped_column(Text().with_variant(MEDIUMTEXT, "mysql"), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)
    # Absolute UTC timestamp which denotes expiry of this row. CLI cleanup will delete this row once
    # (WHERE expires_at < now()). Computed at write time from the explicit
    # ``retention`` argument or the global ``default_retention_days`` config.
    # NULL means the row is never deleted by cleanup.
    expires_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    __table_args__ = (
        UniqueConstraint(
            "dag_run_id", "task_id", "region_id", "region_index", "key", name="task_state_store_uq"
        ),
        Index("idx_task_state_store_lookup", "dag_id", "run_id", "task_id", "region_index"),
        Index("idx_task_state_store_expires_at", "expires_at"),
    )


def delete_task_state_of_run(dag_run_id: int, *, session: Session) -> None:
    """Delete the task state of a Dag run that is being deleted."""
    session.execute(
        delete(TaskStateStoreModel)
        .where(TaskStateStoreModel.dag_run_id == dag_run_id)
        .execution_options(synchronize_session=False)
    )
