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

"""Tests for dropping the dag_run foreign key from task_state_store."""

from __future__ import annotations

from importlib import import_module

import pytest
import sqlalchemy as sa
from sqlalchemy import delete, inspect

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.models.dagrun import DagRun, DagRunType
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.utils.db import downgrade, upgradedb
from airflow.utils.session import create_session

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0159_3_5_0_drop_task_state_store_dag_run_fkey")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
DAG_ID = "migration_0159"


def _has_dag_run_fkey(engine) -> bool:
    return any(
        fk["referred_table"] == "dag_run" for fk in inspect(engine).get_foreign_keys("task_state_store")
    )


def _run_ids(engine) -> list[str]:
    table = sa.Table("task_state_store", sa.MetaData(), autoload_with=engine)
    with engine.connect() as connection:
        return list(connection.scalars(sa.select(table.c.run_id).where(table.c.dag_id == DAG_ID)))


def _delete_rows():
    with create_session() as session:
        session.execute(delete(TaskStateStoreModel).where(TaskStateStoreModel.dag_id == DAG_ID))
        session.execute(delete(DagRun).where(DagRun.dag_id == DAG_ID))


@pytest.fixture
def database_at_head():
    """Run one test on the current head, then bring the database back to it."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        upgradedb()
        _delete_rows()
        yield settings.engine
    finally:
        try:
            upgradedb()
            _delete_rows()
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def test_downgrade_deletes_orphans_and_restores_the_foreign_key(database_at_head):
    assert not _has_dag_run_fkey(database_at_head)
    with create_session() as session:
        run = DagRun(
            dag_id=DAG_ID,
            run_id="live_run",
            run_type=DagRunType.MANUAL,
            run_after=timezone.datetime(2026, 11, 30),
        )
        session.add(run)
        session.flush()
        for dag_run_id, run_id in ((run.id, "live_run"), (run.id + 1000, "gone_run")):
            session.add(
                TaskStateStoreModel(
                    dag_run_id=dag_run_id,
                    task_id="t1",
                    region_index=-1,
                    key="job_id",
                    dag_id=DAG_ID,
                    run_id=run_id,
                    value="job",
                )
            )

    downgrade(to_revision=PREVIOUS_REVISION)

    assert _has_dag_run_fkey(database_at_head)
    assert _run_ids(database_at_head) == ["live_run"]

    upgradedb(to_revision=REVISION)

    assert not _has_dag_run_fkey(database_at_head)
    assert _run_ids(database_at_head) == ["live_run"]
