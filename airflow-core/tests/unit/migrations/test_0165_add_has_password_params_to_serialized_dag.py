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
"""Tests for the serialized_dag.has_password_params migration."""

from __future__ import annotations

import json
import re
import zlib
from datetime import UTC, datetime
from importlib import import_module
from uuid import UUID

import pytest
import sqlalchemy as sa
from sqlalchemy import inspect

from airflow import settings
from airflow.models.serialized_dag import SerializedDagModel
from airflow.utils.db import downgrade, upgradedb

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0165_3_5_0_add_has_password_params_to_serialized_dag")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
INDEX_NAME = "idx_serialized_dag_has_password_params"
BUNDLE_NAME = "test_0165_bundle"
TEST_TIMESTAMP = datetime(2026, 12, 31, tzinfo=UTC)

DAG_IDS = (
    "test_0165_uncompressed_password",
    "test_0165_uncompressed_nullable_password",
    "test_0165_uncompressed_int_password",
    "test_0165_uncompressed_plain_param",
    "test_0165_uncompressed_no_params",
    "test_0165_compressed_password",
    "test_0165_compressed_plain",
)
VERSION_IDS = tuple(UUID(int=9_016_500 + idx) for idx in range(len(DAG_IDS)))
SERDAG_IDS = tuple(UUID(int=9_016_600 + idx) for idx in range(len(DAG_IDS)))


def _reflect_tables(engine):
    metadata = sa.MetaData()
    return (
        sa.Table("dag_bundle", metadata, autoload_with=engine),
        sa.Table("dag", metadata, autoload_with=engine),
        sa.Table("dag_version", metadata, sa.Column("id", sa.Uuid(), primary_key=True), autoload_with=engine),
        sa.Table(
            "serialized_dag",
            metadata,
            sa.Column("id", sa.Uuid(), primary_key=True),
            sa.Column("dag_version_id", sa.Uuid()),
            autoload_with=engine,
        ),
    )


def _delete_test_rows(engine):
    dag_bundle, dag, dag_version, serialized_dag = _reflect_tables(engine)
    with engine.begin() as connection:
        connection.execute(serialized_dag.delete().where(serialized_dag.c.id.in_(SERDAG_IDS)))
        connection.execute(dag_version.delete().where(dag_version.c.id.in_(VERSION_IDS)))
        connection.execute(dag.delete().where(dag.c.dag_id.in_(DAG_IDS)))
        connection.execute(dag_bundle.delete().where(dag_bundle.c.name == BUNDLE_NAME))


def _make_serialized_dag_payload(dag_id: str, params: list[list[object]] | None = None) -> dict[str, object]:
    dag_body: dict[str, object] = {"dag_id": dag_id, "tasks": []}
    if params is not None:
        dag_body["params"] = params
    return {"__version": 2, "dag": dag_body}


def _param_entry(name: str, schema: dict[str, object]) -> list[object]:
    return [
        name,
        {
            "__class": "airflow.sdk.definitions.param.Param",
            "default": "",
            "description": None,
            "schema": schema,
            "source": "dag",
        },
    ]


@pytest.fixture
def database_at_previous_revision():
    """Move the database to the revision before 0165, then restore head."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=PREVIOUS_REVISION)
        _delete_test_rows(settings.engine)
        yield settings.engine
    finally:
        try:
            upgradedb()
            _delete_test_rows(settings.engine)
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


@pytest.fixture
def stored_serialized_dags(database_at_previous_revision):
    dag_bundle, dag, dag_version, serialized_dag = _reflect_tables(database_at_previous_revision)
    payloads = [
        (
            _make_serialized_dag_payload(
                DAG_IDS[0], [_param_entry("secret", {"type": "string", "format": "password"})]
            ),
            False,
        ),
        (
            _make_serialized_dag_payload(
                DAG_IDS[1], [_param_entry("secret", {"type": ["string", "null"], "format": "password"})]
            ),
            False,
        ),
        (
            _make_serialized_dag_payload(
                DAG_IDS[2], [_param_entry("pin", {"type": "integer", "format": "password"})]
            ),
            False,
        ),
        (
            _make_serialized_dag_payload(DAG_IDS[3], [_param_entry("note", {"type": "string"})]),
            False,
        ),
        (_make_serialized_dag_payload(DAG_IDS[4]), False),
        (
            _make_serialized_dag_payload(
                DAG_IDS[5], [_param_entry("api_key", {"type": "string", "format": "password"})]
            ),
            True,
        ),
        (
            _make_serialized_dag_payload(DAG_IDS[6], [_param_entry("env", {"type": "string"})]),
            True,
        ),
    ]

    with database_at_previous_revision.begin() as connection:
        connection.execute(dag_bundle.insert().values(name=BUNDLE_NAME, active=True))
        connection.execute(
            dag.insert(),
            [
                {
                    "dag_id": dag_id,
                    "is_paused": False,
                    "is_draining": False,
                    "is_stale": False,
                    "exceeds_max_non_backfill": False,
                    "bundle_name": BUNDLE_NAME,
                    "timetable_type": "",
                    "timetable_partitioned": False,
                    "timetable_periodic": False,
                    "timetable_asset_gated": False,
                    "partition_mapper_info": [],
                    "max_active_tasks": 16,
                    "max_consecutive_failed_dag_runs": 0,
                    "has_task_concurrency_limits": False,
                    "has_import_errors": False,
                    "fail_fast": False,
                }
                for dag_id in DAG_IDS
            ],
        )
        connection.execute(
            dag_version.insert(),
            [
                {
                    "id": version_id,
                    "version_number": 1,
                    "dag_id": dag_id,
                    "bundle_name": BUNDLE_NAME,
                    "created_at": TEST_TIMESTAMP,
                    "last_updated": TEST_TIMESTAMP,
                }
                for dag_id, version_id in zip(DAG_IDS, VERSION_IDS, strict=True)
            ],
        )
        connection.execute(
            serialized_dag.insert(),
            [
                {
                    "id": serdag_id,
                    "dag_id": dag_id,
                    "data": None if compressed else payload,
                    "data_compressed": zlib.compress(json.dumps(payload).encode("utf-8"))
                    if compressed
                    else None,
                    "created_at": TEST_TIMESTAMP,
                    "last_updated": TEST_TIMESTAMP,
                    "dag_hash": f"{idx:032x}",
                    "dag_version_id": version_id,
                }
                for idx, (dag_id, version_id, serdag_id, (payload, compressed)) in enumerate(
                    zip(DAG_IDS, VERSION_IDS, SERDAG_IDS, payloads, strict=True)
                )
            ],
        )
    return database_at_previous_revision


def _assert_index_present(engine):
    indexes = [idx for idx in inspect(engine).get_indexes("serialized_dag") if idx["name"] == INDEX_NAME]
    assert len(indexes) == 1
    index = indexes[0]
    assert index["column_names"] == ["has_password_params", "dag_id"]
    assert not index["unique"]
    dialect = engine.dialect.name
    if dialect in {"postgresql", "sqlite"}:
        predicate = index["dialect_options"][f"{dialect}_where"]
        normalized = re.sub(r'[\s()"`]+', "", str(predicate).lower())
        assert normalized in {
            "has_password_paramsistrue",
            "has_password_paramsis1",
            "has_password_params=1",
            "has_password_params",
        }


def test_serialized_dag_model_declares_partial_password_params_index():
    indexes = [idx for idx in SerializedDagModel.__table__.indexes if idx.name == INDEX_NAME]
    assert len(indexes) == 1
    index = indexes[0]
    assert [col.name for col in index.columns] == ["has_password_params", "dag_id"]
    assert not index.unique
    assert str(index.dialect_options["postgresql"]["where"]) == "serialized_dag.has_password_params IS true"
    assert str(index.dialect_options["sqlite"]["where"]) == "serialized_dag.has_password_params IS true"


@pytest.mark.backend("sqlite", "postgres", "mysql")
def test_upgrade_backfills_uncompressed_and_compressed_rows_and_roundtrips(stored_serialized_dags):
    engine = stored_serialized_dags
    assert "has_password_params" not in {col["name"] for col in inspect(engine).get_columns("serialized_dag")}

    expected = {
        DAG_IDS[0]: True,
        DAG_IDS[1]: True,
        DAG_IDS[2]: False,
        DAG_IDS[3]: False,
        DAG_IDS[4]: False,
        DAG_IDS[5]: True,
        DAG_IDS[6]: False,
    }

    upgradedb(to_revision=REVISION)
    _assert_index_present(engine)
    _, _, _, serialized_dag = _reflect_tables(engine)
    with engine.connect() as connection:
        rows = connection.execute(
            sa.select(serialized_dag.c.dag_id, serialized_dag.c.has_password_params).where(
                serialized_dag.c.id.in_(SERDAG_IDS)
            )
        ).all()
    assert {row.dag_id: bool(row.has_password_params) for row in rows} == expected

    downgrade(to_revision=PREVIOUS_REVISION)
    assert "has_password_params" not in {col["name"] for col in inspect(engine).get_columns("serialized_dag")}
    assert all(idx["name"] != INDEX_NAME for idx in inspect(engine).get_indexes("serialized_dag"))

    upgradedb(to_revision=REVISION)
    _assert_index_present(engine)
    _, _, _, serialized_dag = _reflect_tables(engine)
    with engine.connect() as connection:
        rows = connection.execute(
            sa.select(serialized_dag.c.dag_id, serialized_dag.c.has_password_params).where(
                serialized_dag.c.id.in_(SERDAG_IDS)
            )
        ).all()
    assert {row.dag_id: bool(row.has_password_params) for row in rows} == expected
