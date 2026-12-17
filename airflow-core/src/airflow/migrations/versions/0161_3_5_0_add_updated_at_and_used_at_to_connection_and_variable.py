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
Add updated_at and used_at to connection and variable.

Revision ID: 8c1d5e7a2b9f
Revises: 3f9a1c2b7d4e
Create Date: 2026-12-17 00:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow._shared.timezones import timezone
from airflow.utils.sqlalchemy import UtcDateTime

revision = "8c1d5e7a2b9f"
down_revision = "3f9a1c2b7d4e"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"

TABLES = ("connection", "variable")


def upgrade():
    """
    Add nullable updated_at and used_at.

    Existing rows get ``used_at`` set to now, because their real last use is unknown: a NULL would
    read as "never used" for entries that a monthly Dag still needs. ``updated_at`` stays NULL.
    """
    now = timezone.utcnow()
    for table in TABLES:
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.add_column(sa.Column("updated_at", UtcDateTime(), nullable=True))
            batch_op.add_column(sa.Column("used_at", UtcDateTime(), nullable=True))
        op.execute(sa.table(table, sa.column("used_at", UtcDateTime())).update().values(used_at=now))


def downgrade():
    """Remove updated_at and used_at from connection and variable."""
    for table in TABLES:
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.drop_column("used_at")
            batch_op.drop_column("updated_at")
