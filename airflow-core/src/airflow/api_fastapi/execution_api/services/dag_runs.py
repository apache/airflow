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
"""Loading of Dag runs for the runtime context of a task or a callback."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy import select
from sqlalchemy.orm import joinedload

from airflow.api_fastapi.common.db.dags import eager_load_teams
from airflow.models.asset import AssetEvent
from airflow.models.dagrun import DagRun

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


def get_dag_run_for_context(dag_id: str, run_id: str, *options: Any, session: Session) -> DagRun | None:
    """Load a Dag run with what its context reads: its consumed asset events and its team."""
    return (
        session.scalars(
            select(DagRun)
            .filter_by(dag_id=dag_id, run_id=run_id)
            .options(
                joinedload(DagRun.consumed_asset_events).selectinload(AssetEvent.asset),
                joinedload(DagRun.consumed_asset_events).selectinload(AssetEvent.source_aliases),
                *eager_load_teams(DagRun.dag_model),
                *options,
            )
        )
        .unique()
        .one_or_none()
    )
