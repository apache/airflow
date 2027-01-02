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
Add asset_watcher_declaration table.

Revision ID: fee7d23efdba
Revises: c0d0fcb49ef0
Create Date: 2026-12-25 13:13:08.379980
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.models.base import StringID

revision = "fee7d23efdba"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add asset_watcher_declaration table."""
    op.create_table(
        "asset_watcher_declaration",
        sa.Column(
            "name",
            sa.String(length=1500).with_variant(
                sa.String(length=1500, collation="latin1_general_cs"), "mysql"
            ),
            nullable=False,
        ),
        sa.Column("asset_id", sa.Integer(), nullable=False),
        sa.Column("trigger_id", sa.Integer(), nullable=False),
        sa.Column("dag_id", StringID(length=250), nullable=False),
        sa.ForeignKeyConstraint(["asset_id"], ["asset.id"], name="awd_asset_id_fkey", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["dag_id"], ["dag.dag_id"], name="awd_dag_id_fkey", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["trigger_id"], ["trigger.id"], name="awd_trigger_id_fkey", ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("asset_id", "trigger_id", "dag_id", name="asset_watcher_declaration_pkey"),
    )
    with op.batch_alter_table("asset_watcher_declaration", schema=None) as batch_op:
        batch_op.create_index("idx_awd_dag_id", ["dag_id"], unique=False)
        batch_op.create_index("idx_awd_trigger_id", ["trigger_id"], unique=False)


def downgrade():
    """Drop asset_watcher_declaration table."""
    op.drop_table("asset_watcher_declaration")
