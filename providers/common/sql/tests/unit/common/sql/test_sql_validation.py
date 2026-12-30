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

import importlib
import sys

import pytest

try:
    import sqlglot
    from sqlglot import exp

    from airflow.providers.common.sql.sql_validation import (
        SQLValidationError,
        parse_sql_query,
        resolve_sqlglot_dialect,
        validate_query,
    )
except ImportError:
    sqlglot = None  # type: ignore[assignment]
    exp = None  # type: ignore[assignment]

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

needs_sqlglot = pytest.mark.skipif(sqlglot is None, reason="sqlglot is not installed")


@needs_sqlglot
@pytest.mark.parametrize(
    ("input_dialect", "expected_dialect"),
    [
        ("postgres", "postgres"),
        ("postgresql", "postgres"),
        ("PostgreSQL", "postgres"),
        ("postgresql + psycopg2", "postgres"),
        ("+psycopg2", None),
        ("mysql", "mysql"),
        ("MySQL", "mysql"),
        ("mariadb", "mysql"),
        ("snowflake", "snowflake"),
        ("SnowFlake", "snowflake"),
        ("bigquery", "bigquery"),
        ("BigQuery", "bigquery"),
        ("google_cloud_platform", "bigquery"),
        ("gcpbigquery", "bigquery"),
        ("gcp", "bigquery"),
        ("sqlite", "sqlite"),
        ("SQLite", "sqlite"),
        ("mssql", "tsql"),
        ("tsql", "tsql"),
        ("microsoft-sql-server", "tsql"),
        ("microsoft_sql_server", "tsql"),
        ("postgresql+psycopg2", "postgres"),
        ("mysql+pymysql", "mysql"),
        ("mssql+pyodbc", "tsql"),
        ("snowflake+snowflake", "snowflake"),
        ("trino", "trino"),
        ("Trino", "trino"),
        ("redshift", "redshift"),
        ("Redshift", "redshift"),
        ("duckdb", "duckdb"),
        ("duckdb_aws", "duckdb"),
        ("duckdb_azure", "duckdb"),
        ("clickhouse", "clickhouse"),
        ("clickhousedb", "clickhouse"),
        ("exa", "exasol"),
        ("exasol", "exasol"),
        ("teradata", "teradata"),
        ("teradatasql", "teradata"),
        ("oracle", "oracle"),
        ("presto", "presto"),
        ("spark", "spark"),
        ("sparksql", "spark"),
        ("spark_sql", "spark"),
        ("athena", "athena"),
        ("awsathena", "athena"),
        ("hiveserver2", "hive"),
        ("databricks", "databricks"),
        ("default", None),
        (None, None),
        ("", None),
        ("   ", None),
        ("unknown_custom_db", None),
        (12345, None),
    ],
)
def test_resolve_sqlglot_dialect(input_dialect, expected_dialect):
    assert resolve_sqlglot_dialect(input_dialect) == expected_dialect


def test_missing_sqlglot_raises_feature_exception(monkeypatch):
    monkeypatch.setitem(sys.modules, "sqlglot", None)
    monkeypatch.delitem(sys.modules, "airflow.providers.common.sql.sql_validation", raising=False)

    with pytest.raises(AirflowOptionalProviderFeatureException, match="sqlglot is required"):
        importlib.import_module("airflow.providers.common.sql.sql_validation")


@needs_sqlglot
@pytest.mark.parametrize(
    "empty_query",
    ["", "   ", "\n\t  ", "; ;", "-- comment only", "-- comment only\n;", "/* c1 */ ; /* c2 */"],
)
def test_empty_sql_raises_validation_error(empty_query):
    with pytest.raises(SQLValidationError, match="cannot be empty"):
        parse_sql_query(empty_query)


@needs_sqlglot
@pytest.mark.parametrize(
    "invalid_sql",
    [12345, b"SELECT 1", [], {"SELECT 1"}, set(), ["SELECT 1", 123]],
)
def test_invalid_query_type_raises_validation_error(invalid_sql):
    with pytest.raises(SQLValidationError, match="Expected SQL query|cannot be empty"):
        validate_query(invalid_sql)


@needs_sqlglot
def test_valid_queries_return_ast():
    stmts = validate_query("SELECT id, name FROM users WHERE active = true")
    assert len(stmts) == 1
    assert isinstance(stmts[0], exp.Select)

    stmts_multi = validate_query(["SELECT 1", "SELECT 2"])
    assert len(stmts_multi) == 2
    assert all(isinstance(s, exp.Select) for s in stmts_multi)

    stmts_semicolon = validate_query("SELECT 1; SELECT 2")
    assert len(stmts_semicolon) == 2

    stmts_trailing_comment = validate_query("SELECT 1; -- trailing comment\n")
    assert len(stmts_trailing_comment) == 1
    assert isinstance(stmts_trailing_comment[0], exp.Select)


@needs_sqlglot
def test_dialect_syntax_validation():
    tsql_sql = "SELECT TOP 10 * FROM users"
    tsql_ast = validate_query(tsql_sql, dialect="mssql")
    assert len(tsql_ast) == 1

    with pytest.raises(SQLValidationError, match="SQL syntax error for dialect 'postgres'"):
        validate_query(tsql_sql, dialect="postgres")

    with pytest.raises(SQLValidationError, match="SQL syntax error:"):
        validate_query("SELECT * FROM")


@needs_sqlglot
def test_token_error_raises_validation_error():
    with pytest.raises(SQLValidationError, match="Failed to parse SQL:"):
        validate_query("SELECT 'unclosed")


@needs_sqlglot
@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        ("mysql", "SELECT * FROM users WHERE id = %s AND ds = %s"),
        ("mysql", "SELECT * FROM users WHERE id = %(id)s AND ds = %(ds)s"),
        ("mysql", "SELECT %s, 10 %% 3"),
        ("postgres", "SELECT 10 % 3"),
        ("postgres", "SELECT 10 %% 3"),
        ("postgres", "SELECT %s::int, 10 %% 3"),
        ("postgres", "SELECT * FROM users WHERE name LIKE '100%%' AND tag = '%%s' AND id = %s"),
        ("snowflake", "SELECT * FROM users WHERE id = %(id)s"),
        ("oracle", "SELECT * FROM users WHERE id = :1 AND status = :2"),
        ("oracle", "INSERT INTO users (id, status) VALUES (:1, :2)"),
        ("databricks", "SELECT * FROM `main`.`s`.`t`"),
        ("google_cloud_platform", "SELECT * FROM `my_project.dataset.table` WHERE dt = DATE '2026-11-01'"),
    ],
)
def test_dialect_and_dbapi_placeholders(dialect, sql):
    stmts = validate_query(sql, dialect=dialect)
    assert len(stmts) == 1


@needs_sqlglot
@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        ("snowflake", "SELECT * FROM WHERE id = %(id)s"),
        ("postgres", "SELECT * FROM WHERE id = %s AND x = 10 %% 3"),
    ],
)
def test_broken_parameterized_sql_raises_validation_error(dialect, sql):
    with pytest.raises(SQLValidationError, match=f"SQL syntax error for dialect '{dialect}'"):
        validate_query(sql, dialect=dialect)
