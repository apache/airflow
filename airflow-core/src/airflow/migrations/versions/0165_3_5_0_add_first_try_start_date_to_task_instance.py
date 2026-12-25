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
Add first_try_start_date to task_instance.

Revision ID: 1115c1eed0b3
Revises: c0d0fcb49ef0
Create Date: 2026-12-24 12:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys
from airflow.utils.sqlalchemy import UtcDateTime

revision = "1115c1eed0b3"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add the first_try_start_date column to task_instance."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("task_instance", schema=None) as batch_op:
            batch_op.add_column(sa.Column("first_try_start_date", UtcDateTime(), nullable=True))


def downgrade():
    """Remove the first_try_start_date column from task_instance."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("task_instance", schema=None) as batch_op:
            batch_op.drop_column("first_try_start_date")
