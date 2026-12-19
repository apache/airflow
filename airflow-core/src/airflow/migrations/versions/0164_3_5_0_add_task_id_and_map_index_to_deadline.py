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
Add task columns to deadline and deadline_alert.

Revision ID: 88e0603e35ce
Revises: 4ab694e831b7
Create Date: 2026-10-05 23:10:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import StringID
from airflow.models import ID_LEN

revision = "88e0603e35ce"
down_revision = "4ab694e831b7"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add task_id and map_index to deadline, and is_task_alert to deadline_alert."""
    with op.batch_alter_table("deadline", schema=None) as batch_op:
        batch_op.add_column(sa.Column("task_id", StringID(length=ID_LEN), nullable=True))
        batch_op.add_column(sa.Column("map_index", sa.Integer(), nullable=True))
    with op.batch_alter_table("deadline_alert", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("is_task_alert", sa.Boolean(), nullable=False, server_default=sa.false())
        )


def downgrade():
    """Remove task_id and map_index from deadline, and is_task_alert from deadline_alert."""
    # Older versions would treat a task deadline or task alert as one for the whole Dag run, so remove
    # task deadlines along with their callbacks, and task alerts. Deleting a callback also deletes its
    # deadline where the database enforces the foreign key; the second statement covers the databases
    # that do not.
    op.execute(  # noqa: MIG003 -- a plain DELETE, the same in offline SQL
        "DELETE FROM callback WHERE id IN (SELECT callback_id FROM deadline WHERE task_id IS NOT NULL)"
    )
    op.execute("DELETE FROM deadline WHERE task_id IS NOT NULL")
    op.execute("DELETE FROM deadline_alert WHERE is_task_alert = TRUE")
    with op.batch_alter_table("deadline_alert", schema=None) as batch_op:
        batch_op.drop_column("is_task_alert")
    with op.batch_alter_table("deadline", schema=None) as batch_op:
        batch_op.drop_column("map_index")
        batch_op.drop_column("task_id")
