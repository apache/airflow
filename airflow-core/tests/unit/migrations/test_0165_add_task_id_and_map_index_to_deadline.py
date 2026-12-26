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
"""Tests for the deadline task_id migration; the database is moved to and from the revision."""

from __future__ import annotations

import uuid
from datetime import timedelta
from importlib import import_module

import pytest
import sqlalchemy as sa

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.utils.db import downgrade, upgradedb

from tests_common.test_utils.dag import sync_dag_to_db

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0165_3_5_0_add_task_id_and_map_index_to_deadline")
PREVIOUS_REVISION = _migration.down_revision


async def _callback(**kwargs):
    """Never runs; the deadlines only need a callback to store."""


def test_downgrade_removes_task_deadlines_with_their_callbacks_and_task_alerts(dag_maker, session):
    alert = DeadlineAlert(
        reference=DeadlineReference.FIXED_DATETIME(timezone.utcnow() + timedelta(days=1)),
        interval=timedelta(0),
        callback=AsyncCallback(_callback),
    )
    with dag_maker("migration_task_deadlines", schedule=None, session=session):
        EmptyOperator(task_id="watched", deadline=alert)
    sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
    # Load the stored Dag afresh; dag_maker's copy still has the alert definitions.
    session.expunge(SerializedDagModel.get(dag_maker.dag.dag_id, session=session))
    dag_maker.serialized_model = SerializedDagModel.get(dag_maker.dag.dag_id, session=session)
    dagrun = dag_maker.create_dagrun()
    session.add(
        Deadline(
            deadline_time=timezone.utcnow() + timedelta(days=1),
            callback=AsyncCallback(_callback),
            dagrun_id=dagrun.id,
            deadline_alert_id=None,
        )
    )
    dag_alert_id = uuid.uuid4()
    serialized_dag_id = session.scalar(
        sa.select(SerializedDagModel.id).where(SerializedDagModel.dag_id == "migration_task_deadlines")
    )
    session.add(
        DeadlineAlertModel(
            id=dag_alert_id,
            serialized_dag_id=serialized_dag_id,
            reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
            interval=3600.0,
            callback_def={"path": f"{__name__}._callback"},
        )
    )
    session.commit()
    callback_ids = dict(session.execute(sa.select(Deadline.task_id, Deadline.callback_id)).all())
    assert set(callback_ids) == {None, "watched"}
    alert_kinds = session.scalars(
        sa.select(DeadlineAlertModel.is_task_alert).where(
            DeadlineAlertModel.serialized_dag_id == serialized_dag_id
        )
    )
    assert sorted(alert_kinds) == [False, True]
    session.close()

    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=PREVIOUS_REVISION)
        with settings.engine.connect() as conn:
            deadlines = {
                uuid.UUID(str(i)) for (i,) in conn.execute(sa.text("SELECT callback_id FROM deadline"))
            }
            callbacks = {uuid.UUID(str(i)) for (i,) in conn.execute(sa.text("SELECT id FROM callback"))}
            alerts = {
                uuid.UUID(str(i))
                for (i,) in conn.execute(
                    sa.text("SELECT id FROM deadline_alert WHERE serialized_dag_id = :id").bindparams(
                        sa.bindparam("id", serialized_dag_id, type_=sa.Uuid())
                    )
                )
            }
    finally:
        try:
            upgradedb()
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()

    assert callback_ids[None] in deadlines
    assert callback_ids[None] in callbacks
    assert callback_ids["watched"] not in deadlines
    assert callback_ids["watched"] not in callbacks
    # Only the Dag's alert is left.
    assert alerts == {dag_alert_id}
