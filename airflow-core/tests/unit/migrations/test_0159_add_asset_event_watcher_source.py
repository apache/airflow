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

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.utils.db import downgrade, upgradedb

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0159_3_5_0_add_asset_event_watcher_source")
ASSET_ID = 9_015_900


def get_event_table(engine):
    return sa.Table("asset_event", sa.MetaData(), autoload_with=engine)


@pytest.fixture
def database_before_revision():
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=_migration.down_revision)
        yield settings.engine
    finally:
        try:
            upgradedb()
            table = get_event_table(settings.engine)
            with settings.engine.begin() as connection:
                connection.execute(table.delete().where(table.c.asset_id == ASSET_ID))
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def test_upgrade_and_downgrade_preserve_asset_events(database_before_revision):
    engine = database_before_revision
    table = get_event_table(engine)
    values = {
        "asset_id": ASSET_ID,
        "timestamp": timezone.datetime(2026, 12, 8),
        "extra": {"from_trigger": True},
    }
    with engine.begin() as connection:
        event_id = connection.execute(table.insert().values(**values)).inserted_primary_key[0]

    upgradedb(to_revision=_migration.revision)

    table = get_event_table(engine)
    with engine.begin() as connection:
        row = connection.execute(table.select().where(table.c.id == event_id)).one()
        assert row.extra == values["extra"]
        assert row.source_trigger_id is None
        assert row.source_watcher_name is None
        connection.execute(
            table.insert().values(**values, source_trigger_id=42, source_watcher_name="w" * 1500)
        )
        assert connection.execute(
            sa.select(table.c.source_trigger_id, table.c.source_watcher_name).where(
                table.c.asset_id == ASSET_ID, table.c.id != event_id
            )
        ).one() == (42, "w" * 1500)

    downgrade(to_revision=_migration.down_revision)

    table = get_event_table(engine)
    assert "source_trigger_id" not in table.c
    assert "source_watcher_name" not in table.c
    with engine.connect() as connection:
        assert connection.scalars(sa.select(table.c.extra).where(table.c.asset_id == ASSET_ID)).all() == [
            values["extra"],
            values["extra"],
        ]
