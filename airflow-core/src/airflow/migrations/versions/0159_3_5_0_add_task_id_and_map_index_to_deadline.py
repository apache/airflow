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
Add task_id and map_index to deadline.

Revision ID: 88e0603e35ce
Revises: feb8b1e719ee
Create Date: 2026-10-05 23:10:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import StringID
from airflow.models import ID_LEN

revision = "88e0603e35ce"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add task_id and map_index to deadline."""
    with op.batch_alter_table("deadline", schema=None) as batch_op:
        batch_op.add_column(sa.Column("task_id", StringID(length=ID_LEN), nullable=True))
        batch_op.add_column(sa.Column("map_index", sa.Integer(), nullable=True))
        batch_op.create_index("deadline_task_id_dagrun_id_idx", ["task_id", "dagrun_id"], unique=False)


def downgrade():
    """Remove task_id and map_index from deadline."""
    # Older versions would treat a task deadline as a deadline for the whole Dag run.
    op.execute("DELETE FROM deadline WHERE task_id IS NOT NULL")
    with op.batch_alter_table("deadline", schema=None) as batch_op:
        batch_op.drop_index("deadline_task_id_dagrun_id_idx")
        batch_op.drop_column("map_index")
        batch_op.drop_column("task_id")
