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
"""The only module that reads Airflow's internal XCom model, which public APIs do not cover."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, func, select

from airflow.models.xcom import get_xcom_model
from airflow.providers.common.io.transfer_stats import XCOM_KEY

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


@dataclass(frozen=True)
class Entry:
    dag_id: str
    task_id: str
    run_id: str
    run_after: datetime
    value: Any


def read_entries(session: Session, *, dag_ids: Collection[str], max_runs: int) -> tuple[list[Entry], bool]:
    """Return every stats entry of the newest ``max_runs`` Dag runs, and whether older runs exist."""
    xcom = get_xcom_model()
    runs = (
        select(xcom.dag_id, xcom.run_id)
        .where(xcom.key == XCOM_KEY, xcom.dag_id.in_(dag_ids))
        .group_by(xcom.dag_id, xcom.run_id)
        .order_by(func.max(xcom.timestamp).desc(), xcom.run_id)
    )
    truncated = len(session.execute(runs.limit(max_runs + 1)).all()) > max_runs
    newest = runs.limit(max_runs).subquery()
    rows = session.execute(
        select(xcom.dag_id, xcom.task_id, xcom.run_id, xcom.run_after, xcom.value)
        .join(newest, and_(xcom.dag_id == newest.c.dag_id, xcom.run_id == newest.c.run_id))
        .where(xcom.key == XCOM_KEY)
    )
    return [Entry(*row) for row in rows], truncated
