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
Add next_attempt_at to trigger.

Revision ID: b3f7c1d29e4a
Revises: feb8b1e719ee
Create Date: 2026-12-09 12:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys
from airflow.utils.sqlalchemy import UtcDateTime

revision = "b3f7c1d29e4a"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add the nullable next_attempt_at column to Trigger."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("trigger", schema=None) as batch_op:
            batch_op.add_column(sa.Column("next_attempt_at", UtcDateTime(), nullable=True))


def downgrade():
    """Remove next_attempt_at from Trigger."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("trigger", schema=None) as batch_op:
            batch_op.drop_column("next_attempt_at")
