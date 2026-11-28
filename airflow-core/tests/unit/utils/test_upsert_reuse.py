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
from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import pytest
from sqlalchemy import JSON, Column, Integer, MetaData, String, Table, create_engine, null, select, text
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.types import TypeDecorator

from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.xcom import XComModelV2
from airflow.utils.sqlalchemy import build_upsert_stmt, get_dialect_name

pytestmark = pytest.mark.db_test


class CountingJSON(TypeDecorator):
    impl = JSON(none_as_null=True)
    cache_ok = True
    bind_values: list[Any] = []

    def process_bind_param(self, value, dialect):
        self.bind_values.append(value)
        return value


@pytest.fixture
def upsert_table(session):
    table = Table(
        "test_upsert_reuse_json",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("payload", CountingJSON()),
        Column("label", String(40), nullable=True),
    )
    table.create(session.get_bind())
    try:
        yield table
    finally:
        session.rollback()
        table.drop(session.get_bind())


@pytest.mark.parametrize("payload", [{"a": [1, None, "x"]}, "scalar", 42, None, JSON.NULL])
def test_reuses_json_bind_for_insert_and_conflict_update(session, upsert_table, payload):
    dialect = get_dialect_name(session)
    values = {"id": 1, "payload": payload, "label": "insert"}
    updates = {"payload": payload, "label": "conflict"}
    stmt = build_upsert_stmt(
        dialect, upsert_table, ["id"], values, updates, reuse_insert_columns=("payload",)
    )

    for expected_label in ("insert", "conflict"):
        CountingJSON.bind_values.clear()
        session.execute(stmt)
        assert len(CountingJSON.bind_values) == 1
        row = session.execute(select(upsert_table.c.payload, upsert_table.c.label)).one()
        assert row.label == expected_label
        assert row.payload == (None if payload is JSON.NULL else payload)
        is_sql_null = session.scalar(select(upsert_table.c.payload.is_(None)))
        assert is_sql_null is (payload is None)


def test_mixed_update_values_and_sql_expression(session, upsert_table):
    dialect = get_dialect_name(session)
    first = {"id": 1, "payload": {"value": "first"}, "label": "first"}
    session.execute(build_upsert_stmt(dialect, upsert_table, ["id"], first, {"label": "unused"}))
    second = {"id": 1, "payload": {"value": "new"}, "label": "insert"}
    session.execute(
        build_upsert_stmt(
            dialect,
            upsert_table,
            ["id"],
            second,
            {"payload": second["payload"], "label": null()},
            reuse_insert_columns=("payload",),
        )
    )
    row = session.execute(select(upsert_table.c.payload, upsert_table.c.label)).one()
    assert row.payload == {"value": "new"}
    assert row.label is None


def test_distinct_update_value_remains_independent(session, upsert_table):
    dialect = get_dialect_name(session)
    original = {"id": 1, "payload": {"value": "initial"}, "label": "initial"}
    session.execute(build_upsert_stmt(dialect, upsert_table, ["id"], original, {"label": "unused"}))
    values = {"id": 1, "payload": {"value": "insert"}, "label": "insert"}
    updates = {"payload": {"value": "update"}, "label": "update"}
    session.execute(build_upsert_stmt(dialect, upsert_table, ["id"], values, updates))
    row = session.execute(select(upsert_table.c.payload, upsert_table.c.label)).one()
    assert (row.payload, row.label) == ({"value": "update"}, "update")


@pytest.mark.parametrize(
    "column", [XComModelV2.__table__.c.value, RenderedTaskInstanceFields.__table__.c.rendered_fields]
)
@pytest.mark.parametrize("payload", [None, JSON.NULL, {"field": [1, None]}])
def test_reuse_with_actual_json_column_types(session, column, payload):
    dialect = session.get_bind().dialect
    if column is XComModelV2.__table__.c.value and dialect.name == "postgresql":
        assert isinstance(column.type.dialect_impl(dialect), postgresql.JSONB)
    assert column.type.none_as_null is False
    table = Table(
        "test_upsert_actual_json_type",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("payload", column.type.copy(), nullable=column.nullable),
    )
    table.create(session.get_bind())
    try:
        stmt = build_upsert_stmt(
            dialect.name,
            table,
            ["id"],
            {"id": 1, "payload": payload},
            {"payload": {"ignored": True}},
            reuse_insert_columns=("payload",),
        )
        assert sum(key.startswith("payload") for key in stmt.compile(dialect=dialect).params) == 1
        for _ in range(2):
            session.execute(stmt)
            assert session.scalar(select(table.c.payload)) == (None if payload is JSON.NULL else payload)
            assert session.scalar(select(table.c.payload.is_(None))) is False
    finally:
        session.rollback()
        table.drop(session.get_bind())


def test_reuse_uses_custom_json_serializer_once(session, upsert_table):
    calls = []

    def serialize(value):
        calls.append(value)
        return json.dumps(value, sort_keys=True)

    engine = create_engine(session.get_bind().url, json_serializer=serialize)
    payload = {"z": 1, "a": [2]}
    stmt = build_upsert_stmt(
        engine.dialect.name,
        upsert_table,
        ["id"],
        {"id": 1, "payload": payload},
        {"payload": payload},
        reuse_insert_columns=("payload",),
    )
    try:
        with engine.begin() as conn:
            conn.execute(stmt)
            conn.execute(stmt)
            assert conn.scalar(select(upsert_table.c.payload)) == payload
        assert calls == [payload, payload]
    finally:
        engine.dispose()


def test_concurrent_reused_upserts_are_atomic(session, upsert_table):
    engine = session.get_bind()
    dialect = get_dialect_name(session)
    barrier = Barrier(2)

    def write(value):
        stmt = build_upsert_stmt(
            dialect,
            upsert_table,
            ["id"],
            {"id": 1, "payload": value},
            {"payload": value},
            reuse_insert_columns=("payload",),
        )
        with engine.begin() as conn:
            barrier.wait(timeout=10)
            conn.execute(stmt)

    values = [{"writer": 1}, {"writer": 2}]
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(write, values))
    rows = session.execute(select(upsert_table.c.payload)).scalars().all()
    assert len(rows) == 1
    assert rows[0] in values


def test_postgresql_before_insert_trigger_changes_reused_value(session, upsert_table):
    if get_dialect_name(session) != "postgresql":
        pytest.skip("PostgreSQL BEFORE INSERT trigger behavior")
    session.execute(
        text(
            "CREATE FUNCTION test_upsert_modify_json() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN NEW.payload := '{\"triggered\": true}'::json; RETURN NEW; END $$"
        )
    )
    session.execute(
        text(
            "CREATE TRIGGER test_upsert_modify_json BEFORE INSERT ON test_upsert_reuse_json "
            "FOR EACH ROW EXECUTE FUNCTION test_upsert_modify_json()"
        )
    )
    value = {"original": True}
    for row_id, reuse in [(1, ()), (2, ("payload",))]:
        values = {"id": row_id, "payload": value}
        stmt = build_upsert_stmt(
            "postgresql", upsert_table, ["id"], values, {"payload": value}, reuse_insert_columns=reuse
        )
        session.execute(stmt)
        session.execute(stmt)
    actual = dict(session.execute(select(upsert_table.c.id, upsert_table.c.payload)).all())
    assert actual == {1: value, 2: {"triggered": True}}


@pytest.mark.parametrize("dialect", [sqlite.dialect(), postgresql.dialect(), mysql.dialect()])
def test_reused_value_produces_one_bind(dialect):
    table = Table("sample", MetaData(), Column("id", Integer, primary_key=True), Column("payload", JSON))
    value = {"a": [1, 2]}
    stmt = build_upsert_stmt(
        dialect.name,
        table,
        ["id"],
        {"id": 1, "payload": value},
        {"payload": value},
        reuse_insert_columns=("payload",),
    )
    compiled = stmt.compile(dialect=dialect)
    assert sum(parameter is value for parameter in compiled.params.values()) == 1


@pytest.mark.parametrize(
    ("values", "updates"), [({"id": 1}, {"payload": 1}), ({"id": 1, "payload": 1}, {"id": 1})]
)
def test_reuse_requires_insert_and_update_values(values, updates):
    table = Table("sample", MetaData(), Column("id", Integer, primary_key=True), Column("payload", Integer))
    with pytest.raises(ValueError, match="must appear in both"):
        build_upsert_stmt("sqlite", table, ["id"], values, updates, reuse_insert_columns=("payload",))
