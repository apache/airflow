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
Add dagrun_id foreign key to callback.

Revision ID: 0f4c9a2b8e1d
Revises: feb8b1e719ee
Create Date: 2026-11-11 00:00:00.000000

"""

from __future__ import annotations

import json

import sqlalchemy as sa
from alembic import context, op
from sqlalchemy.dialects import postgresql

from airflow.configuration import conf
from airflow.migrations.utils import disable_sqlite_fkeys

# revision identifiers, used by Alembic.
revision = "0f4c9a2b8e1d"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"

_CALLBACK_DATA_TYPE = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def _deserialize_callback_data(data):
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            return None
    if not isinstance(data, dict):
        return None
    callback_data = data.get("__var", data)
    return (data, callback_data) if isinstance(callback_data, dict) else None


def _extract_dagrun_id(data) -> int | None:
    deserialized_data = _deserialize_callback_data(data)
    if deserialized_data is None:
        return None
    _, callback_data = deserialized_data
    dagrun_id = callback_data.get("dag_run_id")
    if dagrun_id is None:
        return None
    try:
        return int(dagrun_id)
    except (TypeError, ValueError):
        return None


def _backfill_dagrun_id_from_deadline(conn, batch_size: int) -> None:
    callback = sa.table(
        "callback",
        sa.column("id", sa.Uuid()),
        sa.column("dagrun_id", sa.Integer()),
    )
    deadline = sa.table(
        "deadline",
        sa.column("callback_id", sa.Uuid()),
        sa.column("dagrun_id", sa.Integer()),
    )
    dag_run = sa.table("dag_run", sa.column("id", sa.Integer()))

    last_id = None
    while True:
        query = (
            sa.select(callback.c.id, deadline.c.dagrun_id)
            .select_from(
                callback.join(deadline, callback.c.id == deadline.c.callback_id).join(
                    dag_run, deadline.c.dagrun_id == dag_run.c.id
                )
            )
            .where(callback.c.dagrun_id.is_(None))
            .order_by(callback.c.id)
            .limit(batch_size)
        )
        if last_id is not None:
            query = query.where(callback.c.id > last_id)

        rows = conn.execute(query).fetchall()
        if not rows:
            return

        for callback_id, dagrun_id in rows:
            conn.execute(callback.update().where(callback.c.id == callback_id).values(dagrun_id=dagrun_id))

        last_id = rows[-1].id


def _backfill_dagrun_id(conn, batch_size: int) -> None:
    callback = sa.table(
        "callback",
        sa.column("id", sa.Uuid()),
        sa.column("type", sa.String(20)),
        sa.column("data", sa.Text()),
        sa.column("dagrun_id", sa.Integer()),
    )
    dag_run = sa.table("dag_run", sa.column("id", sa.Integer()))

    last_id = None
    while True:
        query = (
            sa.select(callback.c.id, callback.c.data)
            .where(callback.c.type == "executor", callback.c.dagrun_id.is_(None))
            .order_by(callback.c.id)
            .limit(batch_size)
        )
        if last_id is not None:
            query = query.where(callback.c.id > last_id)

        rows = conn.execute(query).fetchall()
        if not rows:
            return

        for callback_id, data in rows:
            dagrun_id = _extract_dagrun_id(data)
            if dagrun_id is None:
                continue

            dagrun_exists = conn.execute(
                sa.select(dag_run.c.id).where(dag_run.c.id == dagrun_id).limit(1)
            ).first()
            if dagrun_exists:
                conn.execute(
                    callback.update().where(callback.c.id == callback_id).values(dagrun_id=dagrun_id)
                )

        last_id = rows[-1].id


def _restore_legacy_dagrun_id(conn, batch_size: int) -> None:
    callback = sa.table(
        "callback",
        sa.column("id", sa.Uuid()),
        sa.column("type", sa.String(20)),
        sa.column("data", _CALLBACK_DATA_TYPE),
        sa.column("dagrun_id", sa.Integer()),
    )

    last_id = None
    while True:
        query = (
            sa.select(callback.c.id, callback.c.data, callback.c.dagrun_id)
            .where(callback.c.type == "executor", callback.c.dagrun_id.is_not(None))
            .order_by(callback.c.id)
            .limit(batch_size)
        )
        if last_id is not None:
            query = query.where(callback.c.id > last_id)

        rows = conn.execute(query).fetchall()
        if not rows:
            return

        for callback_id, data, dagrun_id in rows:
            deserialized_data = _deserialize_callback_data(data)
            if deserialized_data is None:
                continue
            outer_data, callback_data = deserialized_data
            callback_data["dag_run_id"] = str(dagrun_id)
            conn.execute(callback.update().where(callback.c.id == callback_id).values(data=outer_data))

        last_id = rows[-1].id


def upgrade():
    """Add callback.dagrun_id and backfill it from legacy callback.data."""
    dagrun_id_is_not_null = sa.column("dagrun_id").is_not(None)
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("callback") as batch_op:
            batch_op.add_column(sa.Column("dagrun_id", sa.Integer(), nullable=True))

        if not context.is_offline_mode():
            conn = op.get_bind()
            batch_size = conf.getint("database", "migration_batch_size")
            _backfill_dagrun_id_from_deadline(conn, batch_size)
            _backfill_dagrun_id(conn, batch_size)
        else:
            op.execute(
                "-- WARNING: callback.dagrun_id backfill is skipped in offline mode; "
                "the scheduler marks existing pending executor callbacks without dagrun_id as failed."
            )

        with op.batch_alter_table("callback") as batch_op:
            batch_op.create_index(
                "callback_dagrun_id_idx",
                ["dagrun_id"],
                unique=False,
                postgresql_where=dagrun_id_is_not_null,
                sqlite_where=dagrun_id_is_not_null,
            )
            batch_op.create_foreign_key(
                batch_op.f("callback_dagrun_id_fkey"), "dag_run", ["dagrun_id"], ["id"], ondelete="CASCADE"
            )


def downgrade():
    """Restore legacy callback data and remove callback.dagrun_id."""
    with disable_sqlite_fkeys(op):
        if not context.is_offline_mode():
            _restore_legacy_dagrun_id(op.get_bind(), conf.getint("database", "migration_batch_size"))
        else:
            op.execute(
                "-- WARNING: callback.data restoration of dag_run_id is skipped in offline mode; "
                "downgrading loses dagrun_id from existing executor callbacks."
            )

        with op.batch_alter_table("callback") as batch_op:
            batch_op.drop_constraint(batch_op.f("callback_dagrun_id_fkey"), type_="foreignkey")
            batch_op.drop_index("callback_dagrun_id_idx")
            batch_op.drop_column("dagrun_id")
