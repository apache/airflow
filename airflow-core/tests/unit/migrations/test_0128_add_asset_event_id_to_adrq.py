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
Tests for the migration that makes asset_dag_run_queue reference asset events.

The tables are reflected after alembic moves the database to the revision before the migration, so
later migrations and model changes cannot change what these tests exercise.
"""

from __future__ import annotations

from datetime import timedelta
from importlib import import_module

import pytest
import sqlalchemy as sa

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.utils.db import downgrade, upgradedb

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0128_3_4_0_add_asset_event_id_to_adrq")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
BUNDLE = "migration_0128"
RERUN_DAG = "migration_0128_rerun"
NEVER_RUN_DAG = "migration_0128_never_run"
NO_REFERENCE_DAG = "migration_0128_no_reference"
DAG_IDS = (RERUN_DAG, NEVER_RUN_DAG, NO_REFERENCE_DAG)
NOW = timezone.datetime(2026, 12, 1, 12)


def _get_hours_ago(n):
    return NOW - timedelta(hours=n)


def _reflect_table(connection, name):
    return sa.Table(name, sa.MetaData(), autoload_with=connection, resolve_fks=False)


def _delete_rows(connection):
    adrq = _reflect_table(connection, "asset_dag_run_queue")
    dsar = _reflect_table(connection, "dag_schedule_asset_reference")
    asset = _reflect_table(connection, "asset")
    asset_event = _reflect_table(connection, "asset_event")
    dag_run = _reflect_table(connection, "dag_run")
    dag = _reflect_table(connection, "dag")
    dag_bundle = _reflect_table(connection, "dag_bundle")
    asset_ids = sa.select(asset.c.id).where(asset.c.group == BUNDLE)
    connection.execute(adrq.delete().where(adrq.c.target_dag_id.in_(DAG_IDS)))
    connection.execute(dsar.delete().where(dsar.c.dag_id.in_(DAG_IDS)))
    connection.execute(asset_event.delete().where(asset_event.c.asset_id.in_(asset_ids)))
    connection.execute(asset.delete().where(asset.c.group == BUNDLE))
    connection.execute(dag_run.delete().where(dag_run.c.dag_id.in_(DAG_IDS)))
    connection.execute(dag.delete().where(dag.c.dag_id.in_(DAG_IDS)))
    connection.execute(dag_bundle.delete().where(dag_bundle.c.name == BUNDLE))


@pytest.fixture
def database_before_revision():
    """Move the database to the revision before the migration for one test, then back to the current head."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=PREVIOUS_REVISION)
        with settings.engine.begin() as connection:
            _delete_rows(connection)
        yield settings.engine
    finally:
        try:
            with settings.engine.begin() as connection:
                _delete_rows(connection)
            upgradedb()
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def test_upgrade_rebuilds_queued_events_with_and_without_prior_runs(database_before_revision):
    with database_before_revision.begin() as connection:
        adrq = _reflect_table(connection, "asset_dag_run_queue")
        dsar = _reflect_table(connection, "dag_schedule_asset_reference")
        asset = _reflect_table(connection, "asset")
        asset_event = _reflect_table(connection, "asset_event")
        dag_run = _reflect_table(connection, "dag_run")
        dag = _reflect_table(connection, "dag")

        connection.execute(_reflect_table(connection, "dag_bundle").insert().values(name=BUNDLE))
        for dag_id in DAG_IDS:
            connection.execute(
                dag.insert().values(
                    dag_id=dag_id,
                    bundle_name=BUNDLE,
                    is_paused=False,
                    is_stale=False,
                    max_active_tasks=16,
                    max_consecutive_failed_dag_runs=0,
                    has_task_concurrency_limits=False,
                    timetable_type="",
                    partition_mapper_info=[],
                )
            )

        def add_asset(name):
            return connection.execute(
                asset.insert().values(
                    name=name, uri=f"s3://{name}", group=BUNDLE, extra={}, created_at=NOW, updated_at=NOW
                )
            ).inserted_primary_key[0]

        def add_event(asset_id, timestamp):
            return connection.execute(
                asset_event.insert().values(asset_id=asset_id, extra={}, timestamp=timestamp)
            ).inserted_primary_key[0]

        def queue_asset(asset_id, dag_id, created_at, *, referenced_at=None):
            connection.execute(
                adrq.insert().values(asset_id=asset_id, target_dag_id=dag_id, created_at=created_at)
            )
            if referenced_at is not None:
                connection.execute(
                    dsar.insert().values(
                        asset_id=asset_id, dag_id=dag_id, created_at=referenced_at, updated_at=referenced_at
                    )
                )

        first, second, third = add_asset("first"), add_asset("second"), add_asset("third")

        # Both assets share the Dag's window (last asset-triggered run, latest queue entry].
        floor = _get_hours_ago(5)
        triggered_date = _get_hours_ago(2)
        queue_asset(first, RERUN_DAG, _get_hours_ago(3), referenced_at=_get_hours_ago(100))
        queue_asset(second, RERUN_DAG, triggered_date, referenced_at=_get_hours_ago(100))
        for run_type, run_after in (
            ("asset_triggered", _get_hours_ago(10)),
            ("asset_triggered", floor),
            ("scheduled", _get_hours_ago(4)),
            ("asset_triggered", triggered_date),
            ("asset_triggered", _get_hours_ago(1)),
        ):
            connection.execute(
                dag_run.insert().values(
                    dag_id=RERUN_DAG,
                    run_id=f"{run_type}__{run_after.isoformat()}",
                    run_type=run_type,
                    run_after=run_after,
                )
            )
        add_event(first, floor)
        first_after_floor = add_event(first, _get_hours_ago(4))
        first_at_trigger = add_event(first, triggered_date)
        add_event(first, _get_hours_ago(1.5))
        second_after_floor = add_event(second, _get_hours_ago(4.5))
        add_event(second, _get_hours_ago(0.5))

        # Without an asset-triggered run, the floor is when the Dag started to depend on the asset,
        # and without that reference, every event up to the trigger contributes.
        queue_asset(third, NEVER_RUN_DAG, _get_hours_ago(1), referenced_at=_get_hours_ago(8))
        queue_asset(third, NO_REFERENCE_DAG, _get_hours_ago(1))
        third_before_reference = add_event(third, _get_hours_ago(9))
        third_after_reference = add_event(third, _get_hours_ago(7))
        add_event(third, _get_hours_ago(0.5))

        # Each asset's floor is its own reference, not that of the Dag's other assets.
        fourth = add_asset("fourth")
        queue_asset(fourth, NEVER_RUN_DAG, _get_hours_ago(1), referenced_at=_get_hours_ago(5))
        add_event(fourth, _get_hours_ago(6))
        fourth_after_reference = add_event(fourth, _get_hours_ago(4))

    upgradedb(to_revision=REVISION)

    with database_before_revision.connect() as connection:
        adrq = _reflect_table(connection, "asset_dag_run_queue")
        rows = set(
            connection.execute(
                sa.select(adrq.c.target_dag_id, adrq.c.asset_id, adrq.c.asset_event_id).where(
                    adrq.c.target_dag_id.in_(DAG_IDS)
                )
            ).all()
        )

    assert rows == {
        (RERUN_DAG, first, first_after_floor),
        (RERUN_DAG, first, first_at_trigger),
        (RERUN_DAG, second, second_after_floor),
        (NEVER_RUN_DAG, third, third_after_reference),
        (NEVER_RUN_DAG, fourth, fourth_after_reference),
        (NO_REFERENCE_DAG, third, third_before_reference),
        (NO_REFERENCE_DAG, third, third_after_reference),
    }
