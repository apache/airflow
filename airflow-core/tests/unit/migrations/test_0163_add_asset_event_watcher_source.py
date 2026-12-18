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
"""Tests for adding source_trigger_id and source_watcher_name to asset_event."""

from __future__ import annotations

from importlib import import_module

import pytest
from sqlalchemy import inspect

from airflow import settings
from airflow.utils.db import downgrade, upgradedb

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0163_3_5_0_add_asset_event_watcher_source")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision


@pytest.fixture
def database_before_revision():
    """Move the database to the revision before the migration for one test, then back to the current head."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        downgrade(to_revision=PREVIOUS_REVISION)
        yield settings.engine
    finally:
        try:
            upgradedb()
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def test_upgrade_and_downgrade_asset_event_watcher_source_columns(database_before_revision):
    columns_before = {col["name"] for col in inspect(database_before_revision).get_columns("asset_event")}
    assert "source_trigger_id" not in columns_before
    assert "source_watcher_name" not in columns_before

    upgradedb(to_revision=REVISION)

    columns_after = {col["name"]: col for col in inspect(database_before_revision).get_columns("asset_event")}
    assert "source_trigger_id" in columns_after
    assert columns_after["source_trigger_id"]["nullable"] is True
    assert "source_watcher_name" in columns_after
    assert columns_after["source_watcher_name"]["nullable"] is True

    downgrade(to_revision=PREVIOUS_REVISION)

    columns_downgraded = {col["name"] for col in inspect(database_before_revision).get_columns("asset_event")}
    assert "source_trigger_id" not in columns_downgraded
    assert "source_watcher_name" not in columns_downgraded
