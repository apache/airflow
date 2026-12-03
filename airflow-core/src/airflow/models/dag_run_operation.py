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

from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import JSON, Integer, String, Uuid, delete, select
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.timezones import timezone
from airflow.models.base import Base
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import UtcDateTime

DAG_RUN_OPERATION_RETENTION = timedelta(days=7)


class DagRunOperation(Base):
    """Durable outcome of an execution API trigger operation."""

    __tablename__ = "dag_run_operation"

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status_code: Mapped[int] = mapped_column(Integer, nullable=False)
    response_detail: Mapped[dict | str | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, index=True)


def cleanup_expired_dag_run_operations() -> None:
    """Delete one bounded batch of expired trigger operation results."""
    with create_session() as session:
        ids = list(
            session.scalars(
                select(DagRunOperation.id)
                .where(DagRunOperation.created_at < timezone.utcnow() - DAG_RUN_OPERATION_RETENTION)
                .order_by(DagRunOperation.created_at)
                .limit(1000)
            )
        )
        if ids:
            session.execute(delete(DagRunOperation).where(DagRunOperation.id.in_(ids)))
