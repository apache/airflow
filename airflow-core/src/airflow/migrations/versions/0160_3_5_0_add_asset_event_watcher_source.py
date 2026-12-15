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
Add source_trigger_id and source_watcher_name columns to asset_event.

Revision ID: a7f3e21b9c04
Revises: 0541ebdbf0e7
Create Date: 2026-12-15 11:25:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import disable_sqlite_fkeys

# revision identifiers, used by Alembic.
revision = "a7f3e21b9c04"
down_revision = "0541ebdbf0e7"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade() -> None:
    """Add source_trigger_id and source_watcher_name to asset_event."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("asset_event", schema=None) as batch_op:
            batch_op.add_column(sa.Column("source_trigger_id", sa.Integer(), nullable=True))
            batch_op.add_column(sa.Column("source_watcher_name", sa.String(length=1500), nullable=True))


def downgrade() -> None:
    """Remove source_trigger_id and source_watcher_name from asset_event."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("asset_event", schema=None) as batch_op:
            batch_op.drop_column("source_watcher_name")
            batch_op.drop_column("source_trigger_id")
