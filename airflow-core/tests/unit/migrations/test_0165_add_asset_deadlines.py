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
Tests for the asset deadlines migration, written against the schema as it stood at that revision.

The tables are declared here instead of taken from ``airflow.models``, and alembic moves the database
to the revision, so later migrations and model changes cannot change what these tests exercise.
"""

from __future__ import annotations

from importlib import import_module
from uuid import UUID

import pytest
import sqlalchemy as sa

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.utils.db import downgrade, upgradedb
from airflow.utils.sqlalchemy import UtcDateTime

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0165_3_5_0_add_asset_deadlines")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
NOW = timezone.datetime(2026, 11, 15)
NAME = "migration_0165"
DAG_ALERT, ASSET_ALERT, RUN_ALERT = (UUID(int=16_500 + n) for n in range(3))
DAG_DEADLINE, ASSET_DEADLINE, RUN_DEADLINE = (UUID(int=16_510 + n) for n in range(3))
VERSION_ID, SERIALIZED_DAG_ID = UUID(int=16_520), UUID(int=16_521)
REFERENCES = {
    DAG_ALERT: {"reference_type": "DagRunQueuedAtDeadline"},
    ASSET_ALERT: {"reference_type": "AssetScheduleDeadline", "cron": "0 9 * * *"},
    RUN_ALERT: {"reference_type": "AssetLastEventDeadline"},
}

metadata = sa.MetaData()
dag_bundle = sa.Table("dag_bundle", metadata, sa.Column("name", sa.String(250), primary_key=True))
dag = sa.Table(
    "dag",
    metadata,
    sa.Column("dag_id", sa.String(250), primary_key=True),
    sa.Column("bundle_name", sa.String(250)),
    sa.Column("timetable_type", sa.String(255), default=""),
    sa.Column("partition_mapper_info", sa.JSON, default=dict),
    sa.Column("max_active_tasks", sa.Integer, default=1),
    sa.Column("max_consecutive_failed_dag_runs", sa.Integer, default=0),
    sa.Column("has_task_concurrency_limits", sa.Boolean, default=False),
    sa.Column("is_paused", sa.Boolean, default=False),
    sa.Column("is_stale", sa.Boolean, default=False),
)
dag_version = sa.Table(
    "dag_version",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("version_number", sa.Integer),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("created_at", UtcDateTime),
    sa.Column("last_updated", UtcDateTime),
)
serialized_dag = sa.Table(
    "serialized_dag",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("dag_hash", sa.String(32)),
    sa.Column("dag_version_id", sa.Uuid),
    sa.Column("created_at", UtcDateTime),
    sa.Column("last_updated", UtcDateTime),
)
dag_run = sa.Table(
    "dag_run",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("run_id", sa.String(250)),
    sa.Column("run_type", sa.String(50)),
    sa.Column("run_after", UtcDateTime),
)
asset = sa.Table(
    "asset",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("name", sa.String(1500)),
    sa.Column("uri", sa.String(1500)),
    sa.Column("group", sa.String(1500)),
    sa.Column("extra", sa.JSON),
    sa.Column("created_at", UtcDateTime),
    sa.Column("updated_at", UtcDateTime),
)
callback = sa.Table(
    "callback",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("type", sa.String(20)),
    sa.Column("fetch_method", sa.String(20)),
    sa.Column("data", sa.JSON),
    sa.Column("priority_weight", sa.Integer),
    sa.Column("created_at", UtcDateTime),
)
deadline_alert = sa.Table(
    "deadline_alert",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("created_at", UtcDateTime),
    sa.Column("serialized_dag_id", sa.Uuid),
    sa.Column("asset_id", sa.Integer),
    sa.Column("cron", sa.String(250)),
    sa.Column("reference", sa.JSON),
    sa.Column("interval", sa.JSON),
    sa.Column("callback_def", sa.JSON),
)
deadline = sa.Table(
    "deadline",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("created_at", UtcDateTime),
    sa.Column("last_updated_at", UtcDateTime),
    sa.Column("dagrun_id", sa.Integer),
    sa.Column("asset_id", sa.Integer),
    sa.Column("deadline_time", UtcDateTime),
    sa.Column("missed", sa.Boolean),
    sa.Column("callback_id", sa.Uuid),
    sa.Column("deadline_alert_id", sa.Uuid),
)


def _delete_test_rows(connection):
    ids = (DAG_DEADLINE, ASSET_DEADLINE, RUN_DEADLINE)
    connection.execute(deadline.delete().where(deadline.c.id.in_(ids)))
    connection.execute(callback.delete().where(callback.c.id.in_(ids)))
    connection.execute(deadline_alert.delete().where(deadline_alert.c.id.in_(REFERENCES)))
    connection.execute(serialized_dag.delete().where(serialized_dag.c.dag_id == NAME))
    connection.execute(dag_run.delete().where(dag_run.c.dag_id == NAME))
    connection.execute(dag_version.delete().where(dag_version.c.dag_id == NAME))
    connection.execute(dag.delete().where(dag.c.dag_id == NAME))
    connection.execute(dag_bundle.delete().where(dag_bundle.c.name == NAME))
    connection.execute(asset.delete().where(asset.c.name == NAME))


@pytest.fixture
def engine_at_revision():
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=REVISION)
        with settings.engine.begin() as connection:
            _delete_test_rows(connection)
        yield settings.engine
    finally:
        try:
            upgradedb()
            with settings.engine.begin() as connection:
                _delete_test_rows(connection)
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def test_downgrade_keeps_only_dag_run_deadlines(engine_at_revision):
    """The previous version treats every remaining deadline as a Dag run deadline."""
    with engine_at_revision.begin() as connection:
        connection.execute(dag_bundle.insert().values(name=NAME))
        connection.execute(dag.insert().values(dag_id=NAME, bundle_name=NAME))
        connection.execute(
            dag_version.insert().values(
                id=VERSION_ID, version_number=1, dag_id=NAME, created_at=NOW, last_updated=NOW
            )
        )
        connection.execute(
            serialized_dag.insert().values(
                id=SERIALIZED_DAG_ID,
                dag_id=NAME,
                dag_hash="hash",
                dag_version_id=VERSION_ID,
                created_at=NOW,
                last_updated=NOW,
            )
        )
        run_id = connection.execute(
            dag_run.insert().values(dag_id=NAME, run_id=NAME, run_type="manual", run_after=NOW)
        ).inserted_primary_key[0]
        asset_id = connection.execute(
            asset.insert().values(
                name=NAME, uri=NAME, group="asset", extra={}, created_at=NOW, updated_at=NOW
            )
        ).inserted_primary_key[0]
        for alert_id, deadline_id, dagrun_id, alert_asset_id in (
            (DAG_ALERT, DAG_DEADLINE, run_id, None),
            (ASSET_ALERT, ASSET_DEADLINE, None, asset_id),
            (RUN_ALERT, RUN_DEADLINE, None, None),
        ):
            connection.execute(
                deadline_alert.insert().values(
                    id=alert_id,
                    created_at=NOW,
                    serialized_dag_id=SERIALIZED_DAG_ID,
                    asset_id=alert_asset_id,
                    cron=REFERENCES[alert_id].get("cron"),
                    reference=REFERENCES[alert_id],
                    interval=3600.0,
                    callback_def={},
                )
            )
            connection.execute(
                callback.insert().values(
                    id=deadline_id,
                    type="triggerer",
                    fetch_method="import_path",
                    data={},
                    priority_weight=1,
                    created_at=NOW,
                )
            )
            connection.execute(
                deadline.insert().values(
                    id=deadline_id,
                    created_at=NOW,
                    last_updated_at=NOW,
                    dagrun_id=dagrun_id,
                    asset_id=alert_asset_id,
                    deadline_time=NOW,
                    missed=False,
                    callback_id=deadline_id,
                    deadline_alert_id=alert_id,
                )
            )

    downgrade(to_revision=PREVIOUS_REVISION)

    with engine_at_revision.connect() as connection:
        assert connection.scalars(sa.select(deadline.c.id)).all() == [DAG_DEADLINE]
        assert connection.scalars(sa.select(deadline_alert.c.id)).all() == [DAG_ALERT]
        columns = {
            table: {column["name"] for column in sa.inspect(connection).get_columns(table)}
            for table in ("deadline", "deadline_alert")
        }
    assert "asset_id" not in columns["deadline"] | columns["deadline_alert"]
