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
Replace dag_run dag_id index with (dag_id, id).

Revision ID: 9c4f2a7b1e6d
Revises: 000829a451e8
Create Date: 2026-12-17 00:00:00.000000

"""

from __future__ import annotations

from alembic import op

# revision identifiers, used by Alembic.
revision = "9c4f2a7b1e6d"
down_revision = "000829a451e8"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Replace dag_run dag_id index with (dag_id, id)."""
    with op.batch_alter_table("dag_run", schema=None) as batch_op:
        batch_op.create_index("idx_dag_run_dag_id_id", ["dag_id", "id"], unique=False)
        batch_op.drop_index("idx_dag_run_dag_id")


def downgrade():
    """Replace dag_run (dag_id, id) index with dag_id index."""
    with op.batch_alter_table("dag_run", schema=None) as batch_op:
        batch_op.create_index("idx_dag_run_dag_id", ["dag_id"], unique=False)
        batch_op.drop_index("idx_dag_run_dag_id_id")
