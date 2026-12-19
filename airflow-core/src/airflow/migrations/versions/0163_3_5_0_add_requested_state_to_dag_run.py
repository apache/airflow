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
Add requested_state to dag_run.

Revision ID: 7c1e5a9d3b62
Revises: 1d032b08a6d1
Create Date: 2026-12-19 12:00:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys

revision = "7c1e5a9d3b62"
down_revision = "1d032b08a6d1"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add the nullable requested_state column to dag_run."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("dag_run", schema=None) as batch_op:
            batch_op.add_column(sa.Column("requested_state", sa.String(length=50), nullable=True))


def downgrade():
    """Remove requested_state from dag_run."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("dag_run", schema=None) as batch_op:
            batch_op.drop_column("requested_state")
