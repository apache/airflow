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
Tests for the ``ignore_upstream_deps`` migration, written against the schema as it stood at that revision.

The tables are declared here instead of taken from ``airflow.models``, and alembic moves the database
to the revision, so later migrations and model changes cannot change what these tests exercise.
"""

from __future__ import annotations

import sqlite3
from importlib import import_module
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from sqlalchemy import event, inspect

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.utils.db import downgrade, upgradedb
from airflow.utils.sqlalchemy import CompactUUID, UtcDateTime

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0165_3_5_0_add_ignore_upstream_deps_to_task_instance")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
DAG_ID = "migration_0165"
RUN_ID = "run"

metadata = sa.MetaData()
dag_run = sa.Table(
    "dag_run",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("run_id", sa.String(250)),
    sa.Column("run_type", sa.String(50)),
    sa.Column("run_after", UtcDateTime),
)
task_instance = sa.Table(
    "task_instance",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("task_id", sa.String(250)),
    sa.Column("run_id", sa.String(250)),
    sa.Column("region_index", sa.Integer),
    sa.Column("region_id", CompactUUID),
    sa.Column("working_set", sa.Boolean),
    sa.Column("try_number", sa.Integer),
    sa.Column("pool", sa.String(256)),
    sa.Column("pool_slots", sa.Integer),
)
xcom_v2 = sa.Table(
    "xcom_v2",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("task_instance_id", sa.Uuid),
    sa.Column("key", sa.String(512)),
    sa.Column("value", sa.JSON),
    sa.Column("timestamp", UtcDateTime),
)


def _enable_sqlite_foreign_keys(dbapi_connection, connection_record):
    if isinstance(dbapi_connection, sqlite3.Connection):
        dbapi_connection.execute("PRAGMA foreign_keys=ON")


def _delete_rows(connection):
    ti_ids = sa.select(task_instance.c.id).where(task_instance.c.dag_id == DAG_ID)
    connection.execute(xcom_v2.delete().where(xcom_v2.c.task_instance_id.in_(ti_ids)))
    connection.execute(task_instance.delete().where(task_instance.c.dag_id == DAG_ID))
    connection.execute(dag_run.delete().where(dag_run.c.dag_id == DAG_ID))


@pytest.fixture(params=[True, False], ids=["sqlite_foreign_keys_on", "sqlite_foreign_keys_off"])
def database_at_revision(request):
    """Move the database to the migration's revision for one test, then back to the current head."""
    if request.param:
        event.listen(sa.engine.Engine, "connect", _enable_sqlite_foreign_keys)
    elif settings.engine.dialect.name != "sqlite":
        pytest.skip("SQLite foreign-key setting")
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=REVISION)
        with settings.engine.begin() as connection:
            _delete_rows(connection)
        yield settings.engine
    finally:
        try:
            upgradedb(to_revision=REVISION)
            with settings.engine.begin() as connection:
                _delete_rows(connection)
            upgradedb()
        finally:
            if request.param:
                event.remove(sa.engine.Engine, "connect", _enable_sqlite_foreign_keys)
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def _count_rows(engine):
    with engine.connect() as connection:
        return (
            connection.scalar(
                sa.select(sa.func.count()).select_from(task_instance).where(task_instance.c.dag_id == DAG_ID)
            ),
            connection.scalar(sa.select(sa.func.count()).select_from(xcom_v2)),
        )


def test_downgrade_drops_the_column_and_preserves_rows_and_their_children(database_at_revision):
    now = timezone.utcnow()
    ti_id = uuid4()
    with database_at_revision.begin() as connection:
        connection.execute(
            dag_run.insert().values(dag_id=DAG_ID, run_id=RUN_ID, run_type="manual", run_after=now)
        )
        connection.execute(
            task_instance.insert().values(
                id=ti_id,
                dag_id=DAG_ID,
                task_id="task",
                run_id=RUN_ID,
                region_index=-1,
                region_id=UUID(int=0),
                working_set=True,
                try_number=0,
                pool="default_pool",
                pool_slots=1,
            )
        )
        connection.execute(
            xcom_v2.insert().values(
                id=uuid4(), task_instance_id=ti_id, key="key", value="value", timestamp=now
            )
        )
    before = _count_rows(database_at_revision)
    assert before[0] == 1
    assert before[1] >= 1

    downgrade(to_revision=PREVIOUS_REVISION)

    columns = {column["name"] for column in inspect(database_at_revision).get_columns("task_instance")}
    assert "ignore_upstream_deps" not in columns
    assert _count_rows(database_at_revision) == before
