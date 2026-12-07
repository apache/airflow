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
"""The provider's tables: that Airflow finds their database manager, and that the migration builds them."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

from airflow.providers.calendarmanager.models.db import CalendarManagerDBManager
from airflow.providers.calendarmanager.models.tables import calendarmanager_metadata

TABLES = {"calendarmanager_schedule", "calendarmanager_holiday"}


def alembic_config() -> Config:
    config = Config(CalendarManagerDBManager.alembic_file)
    config.set_main_option("script_location", CalendarManagerDBManager.migration_dir)
    return config


def test_airflow_finds_the_database_manager_from_the_provider_metadata():
    from airflow.providers_manager import ProvidersManager

    assert (
        "airflow.providers.calendarmanager.models.db.CalendarManagerDBManager"
        in ProvidersManager().db_managers
    )


def test_the_models_describe_exactly_the_two_tables():
    assert {table.name for table in calendarmanager_metadata.tables.values()} == TABLES
    assert CalendarManagerDBManager.version_table_name == "alembic_version_calendarmanager"


def test_the_released_version_names_the_migration_head():
    head = ScriptDirectory.from_config(alembic_config()).get_current_head()
    assert CalendarManagerDBManager.revision_heads_map["0.1.0"] == head


def test_the_migration_builds_the_tables_the_models_describe_and_removes_them_again(tmp_path):
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'migrate.db'}")
    config = alembic_config()
    with engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
    inspector = sa.inspect(engine)
    assert set(inspector.get_table_names()) >= TABLES
    for table in calendarmanager_metadata.tables.values():
        built = {column["name"]: column for column in inspector.get_columns(table.name)}
        assert set(built) == {column.name for column in table.columns}
        assert {c["name"] for c in built.values() if not c["nullable"]} == {
            column.name for column in table.columns if not column.nullable
        }
        assert {c for c in inspector.get_pk_constraint(table.name)["constrained_columns"]} == {
            column.name for column in table.primary_key.columns
        }
    with engine.begin() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, "base")
    assert not TABLES & set(sa.inspect(engine).get_table_names())
