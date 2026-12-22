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
Link callbacks to Dag runs and index waiting and expired callbacks.

Revision ID: f9520b8eed39
Revises: c0d0fcb49ef0
Create Date: 2026-12-21 09:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import sqlite_rebuilds
from airflow.utils.sqlalchemy import UtcDateTime

revision = "f9520b8eed39"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Existing callbacks have no scheduler deadline until a worker opts in at admission."""
    with sqlite_rebuilds(op), op.batch_alter_table("callback") as batch_op:
        batch_op.add_column(sa.Column("started_at", UtcDateTime(), nullable=True))
        batch_op.add_column(sa.Column("state_deadline", UtcDateTime(), nullable=True))
        batch_op.add_column(sa.Column("dag_run_id", sa.Integer(), nullable=True))
        batch_op.add_column(sa.Column("has_dag_run_reference", sa.Boolean(), nullable=True))
        batch_op.add_column(sa.Column("heartbeat_supported", sa.Boolean(), nullable=True))
        batch_op.create_foreign_key(
            batch_op.f("callback_dag_run_id_fkey"), "dag_run", ["dag_run_id"], ["id"], ondelete="SET NULL"
        )
        batch_op.create_index("idx_callback_dag_run_id", ["dag_run_id"])
        batch_op.create_index("idx_callback_type_state_fetch_method", ["type", "state", "fetch_method", "id"])
        batch_op.create_index(
            "idx_callback_state_deadline",
            ["state", "state_deadline"],
            postgresql_where=sa.text("state_deadline IS NOT NULL"),
            sqlite_where=sa.text("state_deadline IS NOT NULL"),
        )


def downgrade():
    """
    Settle routed callbacks, which earlier versions neither route nor reap, then undo the upgrade.

    Routed callbacks are created by a later change; this migration only prepares the schema for them.
    """
    callback = sa.table(
        "callback",
        sa.column("type", sa.String),
        sa.column("fetch_method", sa.String),
        sa.column("state", sa.String),
        sa.column("output", sa.Text),
    )
    routed = sa.and_(callback.c.type == "executor", callback.c.fetch_method == "dag_attribute")
    # Not started: hand them back to the Dag processor, which runs them in earlier versions. Their
    # tokens can't start them then, since ``/run`` starts only queued callbacks.
    op.execute(
        callback.update()
        .where(routed, callback.c.state.in_(["pending", "scheduled", "queued"]))
        .values(type="dag_processor", state=None)
    )
    op.execute(
        callback.update()
        .where(routed, callback.c.state == "running")
        .values(state="failed", output="Airflow was downgraded before the callback finished")
    )
    with sqlite_rebuilds(op), op.batch_alter_table("callback") as batch_op:
        batch_op.drop_constraint(batch_op.f("callback_dag_run_id_fkey"), type_="foreignkey")
        batch_op.drop_index("idx_callback_dag_run_id")
        batch_op.drop_index("idx_callback_type_state_fetch_method")
        batch_op.drop_index("idx_callback_state_deadline")
        batch_op.drop_column("heartbeat_supported")
        batch_op.drop_column("has_dag_run_reference")
        batch_op.drop_column("dag_run_id")
        batch_op.drop_column("state_deadline")
        batch_op.drop_column("started_at")
