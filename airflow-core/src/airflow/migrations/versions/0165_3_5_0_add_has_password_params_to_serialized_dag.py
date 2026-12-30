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
Add has_password_params column to serialized_dag.

Caches whether a stored serialized Dag version declares any string-typed Param
with ``format="password"`` so DagRun listing endpoints can guard ``conf``
filtering and sorting without loading or deserializing ``serialized_dag.data``.

Revision ID: 472575ecaac1
Revises: c0d0fcb49ef0
Create Date: 2026-12-31 00:00:00.000000

"""

from __future__ import annotations

import json
import zlib
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa
from alembic import context, op
from sqlalchemy.dialects import postgresql

from airflow.migrations.utils import disable_sqlite_fkeys

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

revision = "472575ecaac1"
down_revision = "c0d0fcb49ef0"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"

_BATCH_SIZE = 500
_ENCODING_TYPE = "__type"
_ENCODING_VAR = "__var"


def _allows_string_type(schema_type: Any) -> bool:
    if isinstance(schema_type, dict) and _ENCODING_TYPE in schema_type and _ENCODING_VAR in schema_type:
        schema_type = schema_type[_ENCODING_VAR]
    return schema_type == "string" or (isinstance(schema_type, (list, tuple)) and "string" in schema_type)


def _params_have_password_format(encoded_params: Any) -> bool:
    if not encoded_params:
        return False
    if isinstance(encoded_params, dict):
        param_values: Iterable[Any] = encoded_params.values()
    elif isinstance(encoded_params, list):
        param_values = (
            pair[1] for pair in encoded_params if isinstance(pair, (list, tuple)) and len(pair) == 2
        )
    else:
        return False
    for raw_param in param_values:
        if not isinstance(raw_param, dict) or "__class" not in raw_param:
            continue
        schema = raw_param.get("schema")
        if isinstance(schema, dict) and _ENCODING_TYPE in schema and _ENCODING_VAR in schema:
            schema = schema[_ENCODING_VAR]
        if (
            isinstance(schema, dict)
            and schema.get("format") == "password"
            and _allows_string_type(schema.get("type"))
        ):
            return True
    return False


def _backfill_has_password_params(conn: Connection) -> None:
    serialized_dag = sa.table(
        "serialized_dag",
        sa.column("id", sa.Uuid()),
        sa.column("data", sa.JSON().with_variant(postgresql.JSONB, "postgresql")),
        sa.column("data_compressed", sa.LargeBinary()),
        sa.column("has_password_params", sa.Boolean()),
    )

    matching_ids: list[Any] = []
    dialect_name = conn.dialect.name
    if dialect_name == "postgresql":
        params_col = serialized_dag.c.data.op("#>")(
            sa.literal(["dag", "params"], type_=postgresql.ARRAY(sa.Text))
        )
    else:
        params_col = sa.func.json_extract(serialized_dag.c.data, "$.dag.params")

    # Uncompressed rows: extract only the params subtree and prefilter in SQL for "password".
    last_id: Any = None
    while True:
        stmt = (
            sa.select(serialized_dag.c.id, params_col)
            .where(
                serialized_dag.c.data.is_not(None),
                params_col.is_not(None),
                sa.cast(params_col, sa.Text).contains("password"),
            )
            .order_by(serialized_dag.c.id)
            .limit(_BATCH_SIZE)
        )
        if last_id is not None:
            stmt = stmt.where(serialized_dag.c.id > last_id)
        rows = conn.execute(stmt).fetchall()
        if not rows:
            break
        for row_id, raw_params in rows:
            if isinstance(raw_params, str):
                try:
                    parsed_params = json.loads(raw_params)
                except ValueError:
                    continue
            else:
                parsed_params = raw_params
            if _params_have_password_format(parsed_params):
                matching_ids.append(row_id)
        last_id = rows[-1][0]

    # Compressed rows: stream by keyset and skip JSON parsing unless "password" appears in the raw bytes.
    last_id = None
    while True:
        stmt = (
            sa.select(serialized_dag.c.id, serialized_dag.c.data_compressed)
            .where(serialized_dag.c.data_compressed.is_not(None))
            .order_by(serialized_dag.c.id)
            .limit(_BATCH_SIZE)
        )
        if last_id is not None:
            stmt = stmt.where(serialized_dag.c.id > last_id)
        rows = conn.execute(stmt).fetchall()
        if not rows:
            break
        for row_id, compressed in rows:
            try:
                raw = zlib.decompress(compressed)
            except zlib.error:
                continue
            if b"password" not in raw:
                continue
            try:
                dag_data = json.loads(raw)
            except ValueError:
                continue
            if isinstance(dag_data, dict):
                dag_section = dag_data.get("dag")
                if isinstance(dag_section, dict) and _params_have_password_format(dag_section.get("params")):
                    matching_ids.append(row_id)
        last_id = rows[-1][0]

    for start in range(0, len(matching_ids), _BATCH_SIZE):
        chunk = matching_ids[start : start + _BATCH_SIZE]
        conn.execute(
            serialized_dag.update().where(serialized_dag.c.id.in_(chunk)).values(has_password_params=True)
        )


def upgrade():
    """Add has_password_params column and partial index to serialized_dag."""
    has_password_params_is_true = sa.column("has_password_params").is_(True)
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("serialized_dag", schema=None) as batch_op:
            batch_op.add_column(
                sa.Column("has_password_params", sa.Boolean(), nullable=False, server_default=sa.false())
            )
        if not context.is_offline_mode():
            _backfill_has_password_params(op.get_bind())
        with op.batch_alter_table("serialized_dag", schema=None) as batch_op:
            batch_op.create_index(
                "idx_serialized_dag_has_password_params",
                ["has_password_params", "dag_id"],
                unique=False,
                postgresql_where=has_password_params_is_true,
                sqlite_where=has_password_params_is_true,
            )


def downgrade():
    """Remove has_password_params column and index from serialized_dag."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("serialized_dag", schema=None) as batch_op:
            batch_op.drop_index("idx_serialized_dag_has_password_params")
            batch_op.drop_column("has_password_params")
