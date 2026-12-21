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

from unittest import mock

import pytest

from airflow.models import Connection
from airflow.providers.vertica.dialects.vertica import VerticaDialect
from airflow.providers.vertica.hooks.vertica import VerticaHook

# Rows as v_catalog.columns returns them: name, data type, nullable, default, identity.
CATALOG_ROWS = [
    ("id", "int", False, None, True),
    ("name", "varchar(10)", True, None, False),
    ("note", "varchar(10)", True, "'dflt'", False),
]


@pytest.fixture
def hook():
    def make(**extra):
        connection = Connection(conn_id="vertica_default", conn_type="vertica", host="host", extra=extra)
        return VerticaHook(connection=connection)

    def get_records(self, sql, parameters=None):
        return [("finance",)] if sql == "select current_schema()" else CATALOG_ROWS

    with mock.patch.object(VerticaHook, "get_records", autospec=True, side_effect=get_records):
        yield make


def catalog_query(hook):
    call = hook.get_records.call_args
    return call.kwargs["sql"], call.kwargs["parameters"]


def test_hook_uses_the_vertica_dialect(hook):
    vertica = hook()

    assert vertica.dialect_name == "vertica"
    assert isinstance(vertica.dialect, VerticaDialect)


@pytest.mark.parametrize(
    ("table", "parameters"),
    [
        pytest.param("finance.table_1", ("finance", "table_1"), id="schema-and-table"),
        pytest.param("table_1", ("finance", "table_1"), id="table-only-uses-current-schema"),
        pytest.param('"Finance"."Table_1"', ("Finance", "Table_1"), id="quoted"),
    ],
)
def test_get_column_names_reads_the_catalog_in_column_order(hook, table, parameters):
    vertica = hook()

    assert vertica.dialect.get_column_names(table) == ["id", "name", "note"]

    query, sent = catalog_query(vertica)
    assert sent == parameters
    assert "from v_catalog.columns" in query
    # Vertica compares identifiers without regard to case, the catalog keeps their original case.
    assert "lower(table_schema) = lower(%s)" in query
    assert "lower(table_name) = lower(%s)" in query
    # Vertica allows current_schema() only in the select list, not in a where clause.
    assert "current_schema" not in query
    assert "order by ordinal_position" in query


@pytest.mark.parametrize(
    ("table", "asks_current_schema"),
    [
        pytest.param("finance.table_1", False, id="with-schema"),
        pytest.param("table_1", True, id="without-schema"),
    ],
)
def test_current_schema_is_read_only_without_a_schema(hook, table, asks_current_schema):
    vertica = hook()

    vertica.dialect.get_column_names(table)

    sent = [call.kwargs["sql"] for call in vertica.get_records.call_args_list]
    assert ("select current_schema()" in sent) is asks_current_schema
    assert len(sent) == (2 if asks_current_schema else 1)


def test_get_target_fields_leaves_out_identity_columns(hook):
    assert hook().dialect.get_target_fields("finance.table_1") == ["name", "note"]


def test_query_uses_the_placeholder_of_the_connection(hook):
    vertica = hook(placeholder="?")

    vertica.dialect.get_column_names("finance.table_1")

    query, _ = catalog_query(vertica)
    assert "lower(table_schema) = lower(?)" in query
    assert "lower(table_name) = lower(?)" in query
    assert "%s" not in query


@pytest.mark.parametrize(
    ("resolve_target_fields", "expected"),
    [
        pytest.param(True, "INSERT INTO finance.table_1 (name, note) VALUES (%s,%s)", id="resolved"),
        pytest.param(False, "INSERT INTO finance.table_1  VALUES (%s,%s)", id="not-resolved"),
    ],
)
def test_insert_lists_the_columns_from_the_catalog(hook, resolve_target_fields, expected):
    vertica = hook()

    with mock.patch.object(VerticaHook, "_resolve_target_fields", resolve_target_fields):
        sql = vertica._generate_insert_sql("finance.table_1", ("a", "b"))

    assert sql == expected
