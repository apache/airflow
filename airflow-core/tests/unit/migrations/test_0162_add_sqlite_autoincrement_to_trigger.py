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

from importlib import import_module

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

migration = import_module("airflow.migrations.versions.0162_3_5_0_add_sqlite_autoincrement_to_trigger")


@pytest.fixture
def engine(tmp_path):
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'test.db'}")
    sa.event.listen(engine, "connect", lambda conn, _: conn.execute("PRAGMA foreign_keys=ON"))
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE "trigger" (id INTEGER NOT NULL PRIMARY KEY)')
        conn.exec_driver_sql(
            'CREATE TABLE task_instance (trigger_id INTEGER REFERENCES "trigger" (id) ON DELETE CASCADE)'
        )
        conn.exec_driver_sql('INSERT INTO "trigger" (id) VALUES (1)')
        conn.exec_driver_sql("INSERT INTO task_instance (trigger_id) VALUES (1)")
    yield engine
    engine.dispose()


def _run(engine, func):
    with engine.connect() as conn:
        context = MigrationContext.configure(conn, opts={"transaction_per_migration": True})
        with Operations.context(context), context.begin_transaction(_per_migration=True):
            func()


def _id_after_deleting_newest(engine):
    with engine.begin() as conn:
        deleted = conn.exec_driver_sql('INSERT INTO "trigger" DEFAULT VALUES').lastrowid
        conn.exec_driver_sql(f'DELETE FROM "trigger" WHERE id = {deleted}')
        new = conn.exec_driver_sql('INSERT INTO "trigger" DEFAULT VALUES').lastrowid
    return deleted, new


def test_upgrade_stops_id_reuse_and_keeps_referencing_rows(engine):
    _run(engine, migration.upgrade)

    deleted, new = _id_after_deleting_newest(engine)

    assert new > deleted
    with engine.connect() as conn:
        assert conn.exec_driver_sql("SELECT trigger_id FROM task_instance").scalars().all() == [1]


def test_downgrade_removes_autoincrement(engine):
    _run(engine, migration.upgrade)
    _run(engine, migration.downgrade)

    deleted, new = _id_after_deleting_newest(engine)

    assert new == deleted
