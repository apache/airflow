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
Add cancel_reason field to trigger.

Revision ID: d84816b2d875
Revises: c0d0fcb49ef0
Create Date: 2026-12-22 21:31:23.656883

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "d84816b2d875"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add cancel_reason to trigger."""
    op.add_column("trigger", sa.Column("cancel_reason", sa.String(length=32), nullable=True))


def downgrade():
    """Remove cancel_reason from trigger."""
    op.drop_column("trigger", "cancel_reason")
