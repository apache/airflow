#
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
Add SQLite AUTOINCREMENT to the trigger table.

Revision ID: c4f7a91d2e6b
Revises: 000829a451e8
Create Date: 2026-12-17
"""

from __future__ import annotations

from alembic import op

from airflow.migrations.utils import sqlite_rebuilds

revision = "c4f7a91d2e6b"
down_revision = "000829a451e8"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Rebuild the SQLite trigger table with AUTOINCREMENT enabled."""
    if op.get_bind().dialect.name != "sqlite":
        return

    with sqlite_rebuilds(op):
        with op.batch_alter_table(
            "trigger",
            recreate="always",
            table_kwargs={"sqlite_autoincrement": True},
        ):
            pass


def downgrade():
    """Rebuild the SQLite trigger table without AUTOINCREMENT."""
    if op.get_bind().dialect.name != "sqlite":
        return

    with sqlite_rebuilds(op):
        with op.batch_alter_table("trigger", recreate="always", table_kwargs={}):
            pass
