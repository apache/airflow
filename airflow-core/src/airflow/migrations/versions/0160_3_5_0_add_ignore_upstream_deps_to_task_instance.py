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
Add ignore_upstream_deps to task_instance.

Set by the clear-task-instances API when a user force-runs a task instance. Read by the
scheduler when it evaluates the instance's dependencies on other task instances; archived
attempts keep their own value, which records which tries were forced.

Revision ID: 806e4be38d60
Revises: 0541ebdbf0e7
Create Date: 2026-09-19 00:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import sqlite_rebuilds

revision = "806e4be38d60"
down_revision = "0541ebdbf0e7"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add ignore_upstream_deps to task_instance."""
    with op.batch_alter_table("task_instance", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("ignore_upstream_deps", sa.Boolean(), nullable=False, server_default="0")
        )


def downgrade():
    """Remove ignore_upstream_deps from task_instance."""
    # Dropping a column rebuilds the table on SQLite, unlike adding one, so the foreign keys of
    # everything that points at task_instance have to be held off while the rows are copied.
    with sqlite_rebuilds(op), op.batch_alter_table("task_instance", schema=None) as batch_op:
        batch_op.drop_column("ignore_upstream_deps")
