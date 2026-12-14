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
Drop the dag_run foreign key from task_state_store.

On MySQL the foreign key check on insert waits for the scheduler's row locks on dag_run.
Rows of a deleted Dag run are now deleted explicitly.

Revision ID: ea5923f36dec
Revises: feb8b1e719ee
Create Date: 2026-11-30 20:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys

revision = "ea5923f36dec"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Drop task_state_store_dag_run_fkey."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("task_state_store", schema=None) as batch_op:
            batch_op.drop_constraint("task_state_store_dag_run_fkey", type_="foreignkey")


def downgrade():
    """Delete rows whose Dag run is gone and recreate task_state_store_dag_run_fkey."""
    task_state = sa.table("task_state_store", sa.column("dag_run_id"))
    dag_run = sa.table("dag_run", sa.column("id"))
    with disable_sqlite_fkeys(op):
        op.execute(task_state.delete().where(task_state.c.dag_run_id.not_in(sa.select(dag_run.c.id))))
        with op.batch_alter_table("task_state_store", schema=None) as batch_op:
            batch_op.create_foreign_key(
                "task_state_store_dag_run_fkey", "dag_run", ["dag_run_id"], ["id"], ondelete="CASCADE"
            )
