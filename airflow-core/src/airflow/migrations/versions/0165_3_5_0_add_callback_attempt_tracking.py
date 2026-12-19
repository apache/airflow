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
Add callback attempt tracking columns.

Revision ID: 9c4e7b2a1d8f
Revises: c0d0fcb49ef0
Create Date: 2026-12-17 18:10:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys
from airflow.utils.sqlalchemy import UtcDateTime

revision = "9c4e7b2a1d8f"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add attempt tracking and start-reporting columns to callback."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("callback", schema=None) as batch_op:
            batch_op.add_column(sa.Column("attempt_id", sa.Uuid(), nullable=True))
            batch_op.add_column(
                sa.Column("attempt_number", sa.Integer(), server_default=sa.text("0"), nullable=False)
            )
            batch_op.add_column(sa.Column("running_at", UtcDateTime(), nullable=True))
            batch_op.add_column(sa.Column("started_at", UtcDateTime(), nullable=True))
            batch_op.add_column(
                sa.Column("reports_start", sa.Boolean(), server_default=sa.false(), nullable=False)
            )


def downgrade():
    """Remove attempt tracking and start-reporting columns from callback."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("callback", schema=None) as batch_op:
            batch_op.drop_column("reports_start")
            batch_op.drop_column("started_at")
            batch_op.drop_column("running_at")
            batch_op.drop_column("attempt_number")
            batch_op.drop_column("attempt_id")
