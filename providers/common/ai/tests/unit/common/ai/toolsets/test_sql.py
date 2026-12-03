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

import asyncio
import copy
import json
import re
import sqlite3
import traceback
from unittest.mock import MagicMock, PropertyMock, call, patch

import pytest
from pydantic_ai._run_context import RunContext
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.toolsets.abstract import ToolsetTool
from pydantic_core import ValidationError
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.exc import OperationalError

from airflow.providers.common.ai.exceptions import SQLToolsetConnectionError
from airflow.providers.common.ai.toolsets.sql import SQLToolset
from airflow.providers.common.ai.utils.sql_search import KeywordTableSearchBackend
from airflow.providers.common.ai.utils.tool_definition import _SUPPORTS_RETURN_SCHEMA
from airflow.providers.common.sql.hooks.sql import DbApiHook

from unit.common.ai.sqlite_connection import SQLiteFileHook, create_orders_table, sqlite_connection


class _FakeCursor:
    """
    Minimal DBAPI cursor over canned records.

    The toolset fetches through ``DbApiHook.run``'s handler protocol rather than
    ``get_records``, so the mock hook drives the real handler over this instead of
    returning a canned list -- that keeps ``fetchmany``'s bounded-fetch behaviour
    under test rather than mocked away.
    """

    def __init__(self, records: list[tuple], description: list[tuple] | None, rowcount: int) -> None:
        self.description = description
        self.rowcount = rowcount
        self._remaining = list(records)

    def fetchmany(self, size: int) -> list[tuple]:
        chunk, self._remaining = self._remaining[:size], self._remaining[size:]
        return chunk


def _make_mock_db_hook(
    table_names: list[str] | None = None,
    table_schema: list[dict[str, str]] | None = None,
    records: list[tuple] | None = None,
    last_description: list[tuple] | None = None,
    rowcount: int = -1,
):
    """Create a mock DbApiHook with sensible defaults."""
    mock = MagicMock(spec=DbApiHook)
    mock.inspector = MagicMock(spec=Inspector)
    # Assigned rather than taken from the spec: SQLAlchemy 1.4's Inspector has no such method.
    mock.inspector.get_multi_table_comment = MagicMock(return_value={})
    mock.inspector.get_table_names.return_value = table_names or ["users", "orders"]
    mock.get_table_comment.return_value = None
    mock.get_table_columns_with_comments.return_value = table_schema or [
        {"name": "id", "type": "INTEGER"},
        {"name": "name", "type": "VARCHAR"},
    ]
    rows = [(1, "Alice"), (2, "Bob")] if records is None else records
    description = last_description or [("id",), ("name",)]
    # -1 is what a driver reports when it has no row count for a SELECT (SQLite);
    # get_row_count normalises that to None, so total_rows is absent by default.
    mock.strip_sql_string.side_effect = DbApiHook.strip_sql_string
    mock.run.side_effect = lambda sql, handler, **kwargs: handler(_FakeCursor(rows, description, rowcount))
    type(mock).last_description = PropertyMock(return_value=description)
    return mock


def _assert_executed(hook, sql: str) -> None:
    """Assert the toolset ran exactly *sql* (the handler is an implementation detail)."""
    assert hook.run.call_count == 1
    assert hook.run.call_args.args[0] == sql


def _call(ts: SQLToolset, name: str, tool_args: dict) -> str:
    return asyncio.run(
        ts.call_tool(name, tool_args, ctx=MagicMock(spec=RunContext), tool=MagicMock(spec=ToolsetTool))
    )


def _query(ts: SQLToolset, sql: str) -> dict:
    """Run the ``query`` tool and decode its JSON result."""
    return json.loads(_call(ts, "query", {"sql": sql}))


class TestSQLToolsetInit:
    def test_id_includes_conn_id(self):
        ts = SQLToolset("my_pg")
        assert ts.id == "sql-my_pg"

    def test_id_tells_hook_params_apart(self):
        """Tool approval and durable replay compare ids, so another database is another toolset."""
        analytics = SQLToolset("my_pg", hook_params={"database": "ANALYTICS", "role": "analyst"})
        same = SQLToolset("my_pg", hook_params={"role": "analyst", "database": "ANALYTICS"})
        raw = SQLToolset("my_pg", hook_params={"database": "RAW", "role": "analyst"})

        assert analytics.id == same.id
        assert len({SQLToolset("my_pg").id, analytics.id, raw.id}) == 3
        assert "ANALYTICS" not in analytics.id

    @pytest.mark.parametrize(
        "hook_params",
        [{"session_parameters": {"QUERY_TAG": {"a", "b"}}}, {1: "a", "b": "c"}],
        ids=["set-value", "mixed-key-types"],
    )
    def test_hook_params_the_id_cannot_represent_are_rejected_when_the_toolset_is_built(self, hook_params):
        """A set's repr differs between processes, which would give the same toolset two ids."""
        with pytest.raises(TypeError, match="hook_params"):
            SQLToolset("my_pg", hook_params=hook_params)

    @pytest.mark.parametrize("value", [None, []], ids=["none", "empty-list"])
    def test_falsy_allowed_tables_raises(self, value):
        """Only omitting the argument grants allow-all; no explicit value does."""
        with pytest.raises(ValueError, match="allowed_tables must name at least one table"):
            SQLToolset("my_pg", allowed_tables=value)

    def test_omitted_allowed_tables_means_no_restriction(self):
        ts = SQLToolset("my_pg")
        assert ts._allowed_tables is None


class TestSQLToolsetGetTools:
    def test_returns_four_tools(self):
        ts = SQLToolset("pg_default")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        assert set(tools.keys()) == {"list_tables", "get_schema", "query", "check_query"}

    def test_search_tables_is_registered_only_with_a_backend(self):
        ts = SQLToolset("pg_default", search_backend=KeywordTableSearchBackend())
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        assert set(tools.keys()) == {"list_tables", "get_schema", "query", "check_query", "search_tables"}
        validator = tools["search_tables"].args_validator
        assert validator.validate_python({"query": "orders"}) == {"query": "orders"}
        with pytest.raises(ValidationError):
            validator.validate_python({})

    def test_tool_definitions_have_descriptions(self):
        ts = SQLToolset("pg_default")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        for tool in tools.values():
            assert tool.tool_def.description

    @pytest.mark.parametrize(
        ("name", "valid_args"),
        [
            ("get_schema", {"table_name": "users"}),
            ("get_schema", {"table_name": "users", "name_contains": "cust"}),
            ("query", {"sql": "SELECT 1"}),
            ("check_query", {"sql": "SELECT 1"}),
        ],
    )
    def test_args_validator_enforces_required_keys(self, name, valid_args):
        ts = SQLToolset("pg_default")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        validator = tools[name].args_validator

        assert validator.validate_python(valid_args) == valid_args
        with pytest.raises(ValidationError):
            validator.validate_python({})

    @pytest.mark.skipif(
        not _SUPPORTS_RETURN_SCHEMA, reason="pydantic-ai too old for ToolDefinition.return_schema"
    )
    def test_tools_declare_string_return_schema(self):
        # Every tool returns a JSON-encoded string, so code mode should see `-> str`.
        ts = SQLToolset("pg_default")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        for tool in tools.values():
            assert tool.tool_def.return_schema == {"type": "string"}


class TestSQLToolsetToolPrefix:
    def test_prefix_is_joined_to_every_tool_name_with_an_underscore(self):
        ts = SQLToolset("pg_default", tool_prefix="pg")
        tools = asyncio.run(ts.get_tools(ctx=MagicMock()))
        assert set(tools.keys()) == {"pg_list_tables", "pg_get_schema", "pg_query", "pg_check_query"}
        assert all(name == tool.tool_def.name for name, tool in tools.items())

    def test_prefix_is_part_of_the_toolset_id(self):
        assert SQLToolset("my_pg", tool_prefix="pg").id == "sql-my_pg-pg"

    @pytest.mark.parametrize("tool_prefix", ["my-db", "1abc", "has space"])
    def test_prefix_must_be_identifier(self, tool_prefix):
        with pytest.raises(ValueError, match="tool_prefix must be a valid Python identifier"):
            SQLToolset("my_pg", tool_prefix=tool_prefix)

    def test_prefixed_tool_dispatches_to_the_unprefixed_implementation(self):
        ts = SQLToolset("pg_default", tool_prefix="pg")
        ts._hook = _make_mock_db_hook(table_names=["users"])

        result = asyncio.run(
            ts.call_tool(
                "pg_list_tables", {}, ctx=MagicMock(spec=RunContext), tool=MagicMock(spec=ToolsetTool)
            )
        )

        assert json.loads(result) == ["users"]

    def test_unprefixed_name_is_unknown_when_a_prefix_is_set(self):
        ts = SQLToolset("pg_default", tool_prefix="pg")

        with pytest.raises(ValueError, match="Unknown tool: 'list_tables'"):
            asyncio.run(
                ts.call_tool(
                    "list_tables", {}, ctx=MagicMock(spec=RunContext), tool=MagicMock(spec=ToolsetTool)
                )
            )


def _call_prefixed(ts: SQLToolset, name: str, args: dict):
    return asyncio.run(
        ts.call_tool(name, args, ctx=MagicMock(spec=RunContext), tool=MagicMock(spec=ToolsetTool))
    )


class TestSQLToolsetNameConflictHint:
    def test_hint_points_to_tool_prefix(self):
        assert "tool_prefix" in SQLToolset("pg_default").tool_name_conflict_hint


class TestSQLToolsetToolPrefixModelFacingText:
    """Text shown to the model names this toolset's own tools, not the bare base names."""

    def test_get_schema_description_names_the_prefixed_tool(self):
        tools = asyncio.run(SQLToolset("pg_default", tool_prefix="pg").get_tools(ctx=MagicMock()))
        description = tools["pg_get_schema"].tool_def.description
        assert "Call pg_get_schema again" in description

    def test_get_schema_description_names_the_table_comment_key(self):
        tools = asyncio.run(SQLToolset("pg_default").get_tools(ctx=MagicMock()))
        assert "`table_comment`" in tools["get_schema"].tool_def.description

    def test_get_schema_description_without_prefix_is_unchanged(self):
        tools = asyncio.run(SQLToolset("pg_default").get_tools(ctx=MagicMock()))
        assert "Call get_schema again" in tools["get_schema"].tool_def.description

    def test_tool_failure_retry_names_the_prefixed_tools(self):
        ts = SQLToolset("pg_default", tool_prefix="pg")
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = RuntimeError("boom")

        with pytest.raises(ModelRetry) as exc_info:
            _call_prefixed(ts, "pg_query", {"sql": "SELECT 1"})

        assert "Use the pg_list_tables and pg_get_schema tools" in exc_info.value.message

    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            ("SELECT * FROM dblink('host=evil', 'SELECT 1') AS t(x int)", "use pg_list_tables to see them"),
            ("SELECT * FROM secret_salaries", "Use pg_list_tables to see the allowed tables"),
        ],
        ids=["unverifiable_source", "disallowed_table"],
    )
    def test_allowed_tables_refusal_names_the_prefixed_tool(self, sql, expected):
        ts = SQLToolset("pg_default", allowed_tables=["orders"], tool_prefix="pg")
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _call_prefixed(ts, "pg_query", {"sql": sql})

        assert expected in exc_info.value.message

    @pytest.mark.parametrize(
        ("table_schema", "args", "expected"),
        [
            (
                [{"name": f"c{i}", "type": "INT"} for i in range(5)],
                {"table_name": "users", "name_contains": "zzz"},
                "Call pg_get_schema without name_contains",
            ),
            (
                [{"name": f"c{i}", "type": "INT"} for i in range(300)],
                {"table_name": "users"},
                "Call pg_get_schema with a name_contains substring",
            ),
        ],
        ids=["no_columns_match", "summary"],
    )
    def test_get_schema_hint_names_the_prefixed_tool(self, table_schema, args, expected):
        ts = SQLToolset("pg_default", tool_prefix="pg")
        ts._hook = _make_mock_db_hook(table_schema=table_schema)

        hint = json.loads(_call_prefixed(ts, "pg_get_schema", args))["hint"]

        assert expected in hint


class TestSQLToolsetListTables:
    def test_returns_all_tables(self):
        ts = SQLToolset("pg_default")
        mock_hook = _make_mock_db_hook(table_names=["users", "orders", "products"])
        ts._hook = mock_hook

        result = asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock()))
        tables = json.loads(result)
        assert tables == ["users", "orders", "products"]

    def test_filters_by_allowed_tables(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        mock_hook = _make_mock_db_hook(table_names=["users", "orders", "products"])
        ts._hook = mock_hook

        result = asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock()))
        tables = json.loads(result)
        assert tables == ["orders"]


class TestSQLToolsetGetSchema:
    def test_returns_column_info(self):
        ts = SQLToolset("pg_default")
        mock_hook = _make_mock_db_hook()
        ts._hook = mock_hook

        result = asyncio.run(
            ts.call_tool("get_schema", {"table_name": "users"}, ctx=MagicMock(), tool=MagicMock())
        )
        data = json.loads(result)
        assert data == {
            "columns": [{"name": "id", "type": "INTEGER"}, {"name": "name", "type": "VARCHAR"}],
            "column_count": 2,
        }
        mock_hook.get_table_columns_with_comments.assert_called_once_with("users", schema=None)

    def test_name_contains_filters_the_columns(self):
        """``name_contains`` threads from the tool call through to the bounded result."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(
            table_schema=[
                {"name": "id", "type": "INTEGER"},
                {"name": "customer_name", "type": "VARCHAR"},
            ]
        )

        result = asyncio.run(
            ts.call_tool(
                "get_schema",
                {"table_name": "users", "name_contains": "name"},
                ctx=MagicMock(),
                tool=MagicMock(),
            )
        )
        data = json.loads(result)
        assert data["columns"] == [{"name": "customer_name", "type": "VARCHAR"}]
        assert data["name_contains"] == "name"
        assert data["total_columns"] == 2

    @patch("airflow.providers.common.ai.toolsets.sql.build_schema_result", return_value="{}")
    def test_get_schema_forwards_the_toolsets_bounds(self, mock_build):
        """The toolset's own max_columns/max_result_bytes reach build_schema_result, not defaults."""
        ts = SQLToolset("pg_default", max_columns=7, max_result_bytes=123)
        ts._hook = _make_mock_db_hook()

        asyncio.run(
            ts.call_tool(
                "get_schema",
                {"table_name": "users", "name_contains": "id"},
                ctx=MagicMock(),
                tool=MagicMock(),
            )
        )
        kwargs = mock_build.call_args.kwargs
        assert kwargs["max_columns"] == 7
        assert kwargs["max_result_bytes"] == 123
        assert kwargs["name_contains"] == "id"

    def test_blocks_table_not_in_allowed_list(self):
        """The allow-list guard fires before any introspection or filtering."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool(
                "get_schema",
                {"table_name": "secrets", "name_contains": "pw"},
                ctx=MagicMock(),
                tool=MagicMock(),
            )
        )
        data = json.loads(result)
        assert "error" in data
        assert "secrets" in data["error"]
        # The guard must short-circuit before touching the database.
        ts._hook.get_table_columns_with_comments.assert_not_called()

    def test_introspection_error_raises_model_retry(self):
        """A failure while reading a table's schema is returned to the agent as a retry."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.get_table_columns_with_comments.side_effect = Exception('relation "users" does not exist')

        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(
                ts.call_tool("get_schema", {"table_name": "users"}, ctx=MagicMock(), tool=MagicMock())
            )
        assert "does not exist" in exc_info.value.message


class TestSQLToolsetQuery:
    def test_returns_rows_columnar(self):
        """Column names are named once, not repeated per row -- on a wide table the
        repeated names, not the values, dominate the payload."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(
            records=[(1, "Alice"), (2, "Bob")],
            last_description=[("id",), ("name",)],
        )

        data = _query(ts, "SELECT id, name FROM users")
        assert data["columns"] == ["id", "name"]
        assert data["rows"] == [[1, "Alice"], [2, "Bob"]]
        assert data["row_count"] == 2
        assert "truncated" not in data

    def test_duplicate_column_names_are_preserved(self):
        """A dict per row silently dropped one of two same-named columns; positional
        rows keep both."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(records=[(1, 2)], last_description=[("id",), ("id",)])

        data = _query(ts, "SELECT o.id, c.id FROM orders o JOIN customers c ON o.id = c.id")
        assert data["columns"] == ["id", "id"]
        assert data["rows"] == [[1, 2]]

    def test_truncates_at_max_rows(self):
        ts = SQLToolset("pg_default", max_rows=1)
        ts._hook = _make_mock_db_hook(
            records=[(1, "Alice"), (2, "Bob"), (3, "Charlie")],
            last_description=[("id",), ("name",)],
        )

        data = _query(ts, "SELECT id, name FROM users")
        assert data["rows"] == [[1, "Alice"]]
        assert data["row_count"] == 1
        assert data["truncated"] is True
        assert data["truncated_by"] == "max_rows"

    def test_fetches_only_one_row_beyond_max_rows(self):
        """The rows past the cap are never pulled out of the cursor. Fetching them all
        and then slicing pays the full transfer cost for data the agent never sees."""
        cursor = _FakeCursor([(i, "x") for i in range(1000)], [("id",), ("name",)], -1)
        ts = SQLToolset("pg_default", max_rows=2)
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = lambda sql, handler, **kwargs: handler(cursor)

        _query(ts, "SELECT id, name FROM users")
        # 1000 rows matched; 3 left the cursor (max_rows plus the one that proves
        # there are more), so 997 were never transferred.
        assert len(cursor._remaining) == 997

    def test_reports_total_rows_when_the_driver_provides_one(self):
        ts = SQLToolset("pg_default", max_rows=1)
        ts._hook = _make_mock_db_hook(
            records=[(1, "Alice"), (2, "Bob")],
            last_description=[("id",), ("name",)],
            rowcount=4_200_000,
        )

        assert _query(ts, "SELECT id, name FROM users")["total_rows"] == 4_200_000

    def test_omits_total_rows_when_the_driver_counts_rows_fetched_so_far(self):
        """python-oracledb documents rowcount for SELECT as rows fetched *so far*, so
        after a capped fetch it equals the cap, not the query total. Reporting it would
        tell an agent it saw 50 of 51 rows when the table holds millions."""
        ts = SQLToolset("pg_default", max_rows=50)
        ts._hook = _make_mock_db_hook(
            records=[(i, f"name_{i}") for i in range(500)],
            last_description=[("id",), ("name",)],
            # Fetching max_rows + 1 leaves an incremental driver reporting exactly 51.
            rowcount=51,
        )

        data = _query(ts, "SELECT id, name FROM big")
        assert data["row_count"] == 50
        assert data["truncated"] is True
        assert "total_rows" not in data

    def test_omits_total_rows_when_the_driver_has_none(self):
        """SQLite and several warehouse drivers report -1 for a SELECT. Absent beats
        inventing a count the agent would treat as authoritative."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(records=[(1, "Alice")], rowcount=-1)

        assert "total_rows" not in _query(ts, "SELECT id, name FROM users")

    def test_wide_rows_are_capped_by_byte_budget_before_max_rows(self):
        """max_rows says nothing about size. A handful of very wide rows must still be
        bounded, or the result dominates the context for the rest of the run."""
        ts = SQLToolset("pg_default", max_rows=50, max_result_bytes=16_384)
        ts._hook = _make_mock_db_hook(
            records=[tuple(f"value_{i}" for i in range(200))] * 50,
            last_description=[(f"col_{i}",) for i in range(200)],
        )

        data = _query(ts, "SELECT * FROM wide")
        # 50 rows are under max_rows, so only the byte budget can have stopped this.
        assert 0 < data["row_count"] < 50
        assert len(json.dumps(data, separators=(",", ":"))) <= 16_384 + 512  # budget + envelope
        assert data["truncated"] is True
        assert data["truncated_by"] == "max_result_bytes"

    def test_row_too_wide_to_fit_tells_the_agent_to_narrow_the_projection(self):
        ts = SQLToolset("pg_default", max_result_bytes=200)
        ts._hook = _make_mock_db_hook(records=[("x" * 500,)], last_description=[("blob",)])

        data = _query(ts, "SELECT blob FROM docs")
        assert data["rows"] == []
        assert data["truncated_by"] == "max_result_bytes"
        assert "max_result_bytes" in data["hint"]

    def test_column_names_alone_over_budget_report_the_shape_instead(self):
        """When even the header does not fit, returning it would spend the whole budget
        on column names and leave no room for data."""
        ts = SQLToolset("pg_default", max_result_bytes=256)
        ts._hook = _make_mock_db_hook(
            records=[tuple(range(3000))],
            last_description=[(f"column_name_{i}",) for i in range(3000)],
        )

        data = _query(ts, "SELECT * FROM very_wide")
        assert "columns" not in data
        assert data["column_count"] == 3000
        assert data["rows"] == []
        assert "3000 columns" in data["hint"]

    def test_no_rows_matched(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(records=[], last_description=[("id",), ("name",)])

        data = _query(ts, "SELECT id, name FROM users WHERE 1=0")
        assert data == {"columns": ["id", "name"], "rows": [], "row_count": 0}

    def test_statement_returning_no_result_set(self):
        """A DBAPI cursor reports description=None for DDL and for DML without
        RETURNING; that is not an error, just no rows."""
        ts = SQLToolset("pg_default", allow_writes=True)
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = lambda sql, handler, **kwargs: handler(_FakeCursor([], None, -1))

        assert _query(ts, "INSERT INTO users VALUES (3, 'Eve')")["row_count"] == 0

    def test_non_dbapi_cursor_falls_back_to_a_full_fetch(self):
        """ExasolHook hands its handler a pyexasol statement, which has no
        ``description``. Bounding the fetch needs driver-specific knowledge, so those
        fall back to fetching everything -- as the toolset did before -- rather than
        failing the query. The payload is still bounded."""

        class _NonDbapiStatement:
            def __init__(self, records):
                self._records = records

            def fetchall(self):
                return self._records

        ts = SQLToolset("pg_default", max_rows=2)
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = lambda sql, handler, **kwargs: handler(
            _NonDbapiStatement([(i, f"name_{i}") for i in range(10)])
        )

        data = _query(ts, "SELECT id, name FROM users")
        assert data["rows"] == [[0, "name_0"], [1, "name_1"]]
        assert data["truncated_by"] == "max_rows"
        # A full fetch left nothing behind, so the count is exact and worth reporting.
        assert data["total_rows"] == 10

    def test_cursor_that_can_neither_describe_nor_fetch_is_an_error(self):
        """Returning an empty result would read to the agent as 'the table is empty'."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = lambda sql, handler, **kwargs: handler(object())

        with pytest.raises(ModelRetry, match="DBAPI 2.0"):
            _query(ts, "SELECT id FROM users")

    def test_trailing_semicolon_is_stripped(self):
        """get_records did this for the hooks that override it -- Trino rejects a
        trailing semicolon -- so fetching through run() has to keep doing it."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        _query(ts, "SELECT id FROM users;")
        _assert_executed(ts._hook, "SELECT id FROM users")

    def test_unsafe_sql_raises_model_retry(self):
        """An unsafe statement is surfaced to the agent as a retry so it can switch to a SELECT."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(ts.call_tool("query", {"sql": "DROP TABLE users"}, ctx=MagicMock(), tool=MagicMock()))
        assert "not allowed" in exc_info.value.message

    def test_allows_writes_when_enabled(self):
        ts = SQLToolset("pg_default", allow_writes=True)
        ts._hook = _make_mock_db_hook(
            records=[(1,)],
            last_description=[("count",)],
        )

        # Should not raise even with INSERT
        result = asyncio.run(
            ts.call_tool(
                "query", {"sql": "INSERT INTO users VALUES (3, 'Eve')"}, ctx=MagicMock(), tool=MagicMock()
            )
        )
        # The mock doesn't actually execute, just returns mocked records
        data = json.loads(result)
        assert "rows" in data

    @pytest.mark.parametrize(
        "error",
        [
            Exception("001003 (42000): SQL compilation error: unexpected 'rows'"),
            RuntimeError("type mismatch"),
        ],
    )
    def test_query_error_is_returned_to_agent_as_model_retry(self, error):
        """Any error once connected, whatever its type, is handed back to the agent as a retry with
        the database's own message; pydantic-ai's max_retries bounds the loop."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = error

        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(
                ts.call_tool("query", {"sql": "SELECT foo FROM bar"}, ctx=MagicMock(), tool=MagicMock())
            )
        message = exc_info.value.message
        assert str(error) in message
        assert "list_tables" in message
        assert "get_schema" in message

    @pytest.mark.enable_redact
    def test_a_database_error_carrying_the_connection_password_reaches_the_model_masked(
        self, registered_secret
    ):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.run.side_effect = RuntimeError(
            f'syntax error at or near "{registered_secret}": password "{registered_secret}" rejected'
        )

        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(
                ts.call_tool(
                    "query",
                    {"sql": "SELECT 1"},
                    ctx=MagicMock(spec=RunContext),
                    tool=MagicMock(spec=ToolsetTool),
                )
            )

        assert registered_secret not in exc_info.value.message
        assert 'password "***" rejected' in exc_info.value.message

    @pytest.mark.enable_redact
    def test_a_row_carrying_the_connection_password_reaches_the_model_masked(self, registered_secret):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(records=[(1, f"dsn=postgres://app:{registered_secret}@db")])

        result = asyncio.run(
            ts.call_tool(
                "query",
                {"sql": "SELECT * FROM users"},
                ctx=MagicMock(spec=RunContext),
                tool=MagicMock(spec=ToolsetTool),
            )
        )

        assert registered_secret not in result
        assert "postgres://app:***@db" in result


class TestSQLToolsetCheckQuery:
    @pytest.mark.parametrize(
        ("allow_writes", "expected_valid"),
        [(False, False), (True, True)],
    )
    def test_write_statement_validity_follows_allow_writes(self, allow_writes, expected_valid):
        ts = SQLToolset("pg_default", allow_writes=allow_writes)
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool(
                "check_query",
                {"sql": "INSERT INTO users VALUES (3, 'Eve')"},
                ctx=MagicMock(),
                tool=MagicMock(),
            )
        )
        assert json.loads(result)["valid"] is expected_valid

    def test_write_to_allowed_table_is_valid(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook()

        assert _run_check(ts, "INSERT INTO orders (id) VALUES (1)")["valid"] is True

    def test_write_to_disallowed_table_is_invalid_and_names_the_table(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook()

        data = _run_check(ts, "INSERT INTO secret_salaries (id) VALUES (1)")

        assert data["valid"] is False
        assert "secret_salaries" in data["error"]

    def test_malformed_write_is_invalid_for_check_query_but_still_reaches_the_hook_for_query(self):
        """check_query syntax-checks writes; query without an allow-list leaves them unparsed."""
        sql = "INSERT INTO users VALUES ("
        ts = SQLToolset("pg_default", allow_writes=True)
        ts._hook = _make_mock_db_hook(records=[], last_description=None)

        assert _run_check(ts, sql)["valid"] is False

        _run_query(ts, sql)
        _assert_executed(ts._hook, sql)

    @pytest.mark.parametrize(
        ("toolset_kwargs", "expected_valid"),
        [({}, True), ({"allowed_tables": ["users"]}, False)],
    )
    def test_multiple_statements_follow_query_when_writes_allowed(self, toolset_kwargs, expected_valid):
        ts = SQLToolset("pg_default", allow_writes=True, **toolset_kwargs)
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool(
                "check_query",
                {"sql": "INSERT INTO users VALUES (1, 'a'); DELETE FROM users"},
                ctx=MagicMock(),
                tool=MagicMock(),
            )
        )
        assert json.loads(result)["valid"] is expected_valid

    def test_valid_select(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool("check_query", {"sql": "SELECT 1"}, ctx=MagicMock(), tool=MagicMock())
        )
        data = json.loads(result)
        assert data["valid"] is True

    def test_invalid_sql(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool("check_query", {"sql": "DROP TABLE users"}, ctx=MagicMock(), tool=MagicMock())
        )
        data = json.loads(result)
        assert data["valid"] is False
        assert "error" in data

    @pytest.mark.enable_redact
    def test_an_error_carrying_a_secret_that_json_escapes_is_masked(self, register_secret):
        secret = register_secret('db-pa"ss-91c3')
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool("check_query", {"sql": f"SELECT '{secret}' FROM"}, ctx=MagicMock(), tool=MagicMock())
        )

        data = json.loads(result)
        assert data["valid"] is False
        assert secret not in data["error"]


class TestSQLToolsetHookResolution:
    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_lazy_resolves_db_hook(self, mock_base_hook):
        mock_hook = MagicMock(spec=DbApiHook)
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.return_value = mock_hook
        mock_base_hook.get_connection.return_value = mock_conn

        ts = SQLToolset("pg_default")
        hook = ts._get_db_hook()

        assert hook is mock_hook
        mock_base_hook.get_connection.assert_called_once_with("pg_default")

    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_raises_for_non_dbapi_hook(self, mock_base_hook):
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.return_value = MagicMock()  # Not a DbApiHook
        mock_base_hook.get_connection.return_value = mock_conn

        ts = SQLToolset("bad_conn")

        with pytest.raises(SQLToolsetConnectionError, match="does not provide a DbApiHook"):
            ts._get_db_hook()

    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_caches_hook_after_first_resolution(self, mock_base_hook):
        mock_hook = MagicMock(spec=DbApiHook)
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.return_value = mock_hook
        mock_base_hook.get_connection.return_value = mock_conn

        ts = SQLToolset("pg_default")
        ts._get_db_hook()
        ts._get_db_hook()

        # Only called once because result is cached.
        mock_base_hook.get_connection.assert_called_once()

    @pytest.mark.parametrize("hook_params", [None, {"database": "ANALYTICS"}], ids=["default", "override"])
    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_builds_the_hook_with_hook_params(self, mock_base_hook, hook_params):
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.return_value = MagicMock(spec=DbApiHook)
        mock_base_hook.get_connection.return_value = mock_conn

        SQLToolset("snowflake_default", hook_params=hook_params)._get_db_hook()

        mock_conn.get_hook.assert_called_once_with(hook_params=hook_params)

    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_a_hook_writing_into_a_nested_hook_param_does_not_change_the_id(self, mock_base_hook):
        """The id is compared across an approval pause and across retries, so it cannot drift mid-run."""

        def get_hook(*, hook_params):
            # What Connection.get_hook does: unpack the top level, pass nested values as they are.
            # The hook's driver then writes a default into the dict it was given.
            hook_params["session_parameters"]["CLIENT_PREFETCH_THREADS"] = 4
            return MagicMock(spec=DbApiHook)

        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.side_effect = get_hook
        mock_base_hook.get_connection.return_value = mock_conn
        ts = SQLToolset(
            "snowflake_default",
            hook_params={"database": "ANALYTICS", "session_parameters": {"QUERY_TAG": "review"}},
        )
        id_before = ts.id

        ts._get_db_hook()

        assert ts.id == id_before

    @patch("airflow.providers.common.ai.toolsets.sql.BaseHook", autospec=True)
    def test_hook_param_the_hook_rejects_fails_the_call_instead_of_reaching_the_model(self, mock_base_hook):
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.side_effect = TypeError("__init__() got an unexpected keyword argument 'dbname'")
        mock_base_hook.get_connection.return_value = mock_conn
        ts = SQLToolset("pg_default", hook_params={"dbname": "ANALYTICS"})

        with pytest.raises(SQLToolsetConnectionError, match="unexpected keyword argument 'dbname'"):
            _call(ts, "list_tables", {})


class TestSQLToolsetConnectionFailures:
    """Failing to reach the database raises; a statement the database rejects goes back to the model."""

    @pytest.mark.parametrize(
        ("name", "tool_args"),
        [
            ("query", {"sql": "SELECT status FROM orders"}),
            ("list_tables", {}),
            ("get_schema", {"table_name": "orders"}),
        ],
    )
    def test_raises_when_the_database_cannot_be_opened(self, tmp_path, name, tool_args):
        ts = SQLToolset("warehouse")

        with (
            sqlite_connection("warehouse", tmp_path / "missing" / "warehouse.db"),
            pytest.raises(
                SQLToolsetConnectionError, match="connection 'warehouse': .*unable to open database file"
            ),
        ):
            _call(ts, name, tool_args)

    def test_query_naming_a_missing_column_goes_back_to_the_model(self, tmp_path):
        """SQLite raises OperationalError for this too, so the exception class cannot decide it."""
        path = tmp_path / "warehouse.db"
        create_orders_table(path)
        ts = SQLToolset("warehouse")

        with sqlite_connection("warehouse", path), pytest.raises(ModelRetry, match="no such column: amount"):
            _call(ts, "query", {"sql": "SELECT amount FROM orders"})

    @pytest.mark.parametrize(
        ("connection_invalidated", "expected"),
        [(True, SQLToolsetConnectionError), (False, ModelRetry)],
        ids=["connection-lost", "statement-rejected"],
    )
    def test_introspection_error_raises_only_when_the_connection_was_lost(
        self, connection_invalidated, expected
    ):
        ts = SQLToolset("warehouse")
        ts._hook = _make_mock_db_hook()
        ts._hook.inspector.get_table_names.side_effect = OperationalError(
            "SELECT name FROM sqlite_master",
            {},
            sqlite3.OperationalError("disk I/O error"),
            connection_invalidated=connection_invalidated,
        )

        with pytest.raises(expected, match="disk I/O error"):
            _call(ts, "list_tables", {})

    def test_a_connection_that_is_not_defined_raises(self, tmp_path):
        ts = SQLToolset("missing")

        with (
            sqlite_connection("warehouse", tmp_path / "warehouse.db"),
            pytest.raises(
                SQLToolsetConnectionError,
                match="Could not reach the database of connection 'missing': .*isn't defined",
            ),
        ):
            _call(ts, "query", {"sql": "SELECT 1"})

    @pytest.mark.parametrize(
        ("name", "tool_args"), [("list_tables", {}), ("get_schema", {"table_name": "orders"})]
    )
    def test_introspection_raises_when_sqlalchemy_cannot_be_set_up(self, tmp_path, name, tool_args):
        """A failure before any connect, such as a dialect SQLAlchemy cannot load, is no SQL error either."""
        create_orders_table(tmp_path / "warehouse.db")
        ts = SQLToolset("warehouse")

        with (
            sqlite_connection("warehouse", tmp_path / "warehouse.db"),
            patch.object(SQLiteFileHook, "get_uri", autospec=True, return_value="nosuchdialect://"),
            pytest.raises(SQLToolsetConnectionError, match="connection 'warehouse': .*nosuchdialect"),
        ):
            _call(ts, name, tool_args)

    @pytest.mark.parametrize(
        ("name", "tool_args"),
        [
            ("query", {"sql": "SELECT status FROM orders"}),
            ("list_tables", {}),
            ("get_schema", {"table_name": "orders"}),
        ],
    )
    def test_raises_when_building_the_uri_fails(self, tmp_path, name, tool_args):
        """Some hooks fetch credentials to build their URI, before any statement is sent."""
        create_orders_table(tmp_path / "warehouse.db")
        ts = SQLToolset("warehouse")

        with (
            sqlite_connection("warehouse", tmp_path / "warehouse.db"),
            patch.object(
                SQLiteFileHook,
                "get_uri",
                autospec=True,
                side_effect=RuntimeError("token endpoint unreachable"),
            ),
            pytest.raises(
                SQLToolsetConnectionError, match="connection 'warehouse': token endpoint unreachable"
            ),
        ):
            _call(ts, name, tool_args)

    @pytest.mark.enable_redact
    def test_a_connection_failure_carrying_a_secret_is_raised_masked(self, tmp_path, registered_secret):
        """Raised rather than handed to the model, the error still passes through the toolset's masking."""
        ts = SQLToolset("warehouse")

        with (
            sqlite_connection("warehouse", tmp_path / "warehouse.db"),
            patch.object(
                SQLiteFileHook,
                "get_conn",
                autospec=True,
                side_effect=sqlite3.OperationalError(
                    f"could not open postgresql://svc:{registered_secret}@db"
                ),
            ),
            pytest.raises(SQLToolsetConnectionError) as exc_info,
        ):
            _call(ts, "query", {"sql": "SELECT 1"})

        assert registered_secret not in "".join(traceback.format_exception(exc_info.value))
        assert "postgresql://svc:***@db" in str(exc_info.value)


class TestSQLToolsetComments:
    @staticmethod
    def _get_schema(ts: SQLToolset, **args) -> dict:
        args = {"table_name": "users", **args}
        return json.loads(asyncio.run(ts.call_tool("get_schema", args, ctx=MagicMock(), tool=MagicMock())))

    @staticmethod
    def _list_tables(ts: SQLToolset):
        return json.loads(asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock())))

    def test_get_schema_returns_table_and_column_comments(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(
            table_schema=[
                {"name": "id", "type": "INTEGER", "comment": "Primary key"},
                {"name": "name", "type": "VARCHAR"},
            ]
        )
        ts._hook.get_table_comment.return_value = "Registered users"

        assert self._get_schema(ts) == {
            "columns": [
                {"name": "id", "type": "INTEGER", "comment": "Primary key"},
                {"name": "name", "type": "VARCHAR"},
            ],
            "column_count": 2,
            "table_comment": "Registered users",
        }
        ts._hook.get_table_comment.assert_called_once_with("users", schema=None)

    def test_get_schema_truncates_long_comments(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(table_schema=[{"name": "id", "type": "INTEGER", "comment": "c" * 500}])
        ts._hook.get_table_comment.return_value = "t" * 500

        data = self._get_schema(ts)
        assert data["columns"][0]["comment"] == "c" * 199 + "\u2026"
        assert data["table_comment"] == "t" * 199 + "\u2026"

    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        "entry_point", ["get-schema-column", "get-schema-table", "list-tables", "search-tables"]
    )
    def test_a_secret_crossing_the_comment_cut_is_masked(self, entry_point, registered_secret):
        comment = "x" * 190 + registered_secret + "y" * 50
        ts = SQLToolset("pg_default", include_table_comments=True, search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook(
            table_names=["users"], table_schema=[{"name": "id", "type": "INTEGER", "comment": comment}]
        )
        ts._hook.get_table_comment.return_value = comment
        ts._hook.inspector.get_multi_table_comment.return_value = {(None, "users"): {"text": comment}}

        if entry_point == "get-schema-column":
            actual = self._get_schema(ts)["columns"][0]["comment"]
        elif entry_point == "get-schema-table":
            actual = self._get_schema(ts)["table_comment"]
        elif entry_point == "list-tables":
            actual = self._list_tables(ts)[0]["comment"]
        else:
            result = json.loads(
                asyncio.run(
                    ts.call_tool("search_tables", {"query": "users"}, ctx=MagicMock(), tool=MagicMock())
                )
            )
            actual = result["tables"][0]["comment"]

        assert actual == "x" * 190 + "***" + "y" * 6 + "\u2026"

    def test_get_schema_survives_table_comment_failure(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.get_table_comment.side_effect = Exception("permission denied")

        assert self._get_schema(ts)["column_count"] == 2

    def test_column_comments_are_dropped_before_the_columns(self):
        """Columns that fit on their own are returned in full, without comments, once comments overflow."""
        columns = [{"name": f"c{i}", "type": "INTEGER"} for i in range(10)]
        with_comments = [{**col, "comment": "x" * 200} for col in columns]
        budget = 800

        plain = SQLToolset("pg_default", max_result_bytes=budget)
        plain._hook = _make_mock_db_hook(table_schema=columns)
        assert "truncated" not in self._get_schema(plain)

        commented = SQLToolset("pg_default", max_result_bytes=budget)
        commented._hook = _make_mock_db_hook(table_schema=with_comments)
        data = self._get_schema(commented)
        assert "truncated" not in data
        assert data["columns"] == columns
        assert data["column_count"] == 10
        assert data["comments_omitted"] is True
        assert "name_contains" in data["hint"]

    def test_list_tables_default_shape_ignores_comments(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(table_names=["users", "orders"])

        assert self._list_tables(ts) == ["users", "orders"]
        ts._hook.inspector.get_multi_table_comment.assert_not_called()

    def test_list_tables_with_comments_returns_name_and_comment(self):
        ts = SQLToolset("pg_default", include_table_comments=True, schema="public")
        ts._hook = _make_mock_db_hook(table_names=["users", "orders"])
        ts._hook.inspector.get_multi_table_comment.return_value = {
            ("public", "users"): {"text": "u" * 500},
            ("public", "orders"): {"text": None},
        }

        assert self._list_tables(ts) == [
            {"name": "users", "comment": "u" * 199 + "\u2026"},
            {"name": "orders"},
        ]
        ts._hook.inspector.get_multi_table_comment.assert_called_once_with(schema="public", filter_names=None)

    def test_list_tables_with_comments_filters_and_qualifies(self):
        ts = SQLToolset("sf", allowed_tables=["S1.A"], include_table_comments=True)
        hook = _make_mock_db_hook(table_names=["A", "B"])
        hook.inspector.get_multi_table_comment.return_value = {
            ("S1", "A"): {"text": "table a"},
            ("S1", "B"): {"text": "secret b"},
        }
        ts._hook = hook

        assert self._list_tables(ts) == [{"name": "S1.A", "comment": "table a"}]

    def test_list_tables_omits_comments_when_inspector_cannot_read_them_in_bulk(self):
        """SQLAlchemy 1.4's Inspector has no get_multi_table_comment."""
        ts = SQLToolset("pg_default", include_table_comments=True)
        ts._hook = _make_mock_db_hook()
        ts._hook.inspector = MagicMock(spec=["get_table_names"])
        ts._hook.inspector.get_table_names.return_value = ["users"]

        assert self._list_tables(ts) == [{"name": "users"}]

    def test_list_tables_with_comments_degrades_when_dialect_cannot_report(self):
        ts = SQLToolset("pg_default", include_table_comments=True)
        ts._hook = _make_mock_db_hook(table_names=["users"])
        ts._hook.inspector.get_multi_table_comment.side_effect = NotImplementedError

        assert self._list_tables(ts) == [{"name": "users"}]

    @pytest.mark.parametrize(
        ("allowed_tables", "schema", "reflected", "expected_calls"),
        [
            pytest.param(
                ["S1.A", "S2.C"],
                None,
                {"S1": ["A", "B"], "S2": ["C", "D"]},
                [call(schema="S1", filter_names=["A"]), call(schema="S2", filter_names=["C"])],
                id="qualified-per-schema",
            ),
            pytest.param(
                ["users"],
                "public",
                {"public": ["USERS", "SECRETS"]},
                [call(schema="public", filter_names=["USERS"])],
                id="reflected-case-not-user-input",
            ),
        ],
    )
    def test_only_allowed_tables_comments_are_requested(
        self, allowed_tables, schema, reflected, expected_calls
    ):
        ts = SQLToolset("sf", allowed_tables=allowed_tables, schema=schema, include_table_comments=True)
        hook = _make_mock_db_hook()
        hook.inspector.get_table_names.side_effect = lambda schema=None: reflected.get(schema, [])
        ts._hook = hook

        self._list_tables(ts)

        comment_reads = hook.inspector.get_multi_table_comment
        assert comment_reads.call_count == len(expected_calls)
        comment_reads.assert_has_calls(expected_calls, any_order=True)

    @pytest.mark.parametrize(
        "tool",
        [pytest.param("list_tables", id="list-tables"), pytest.param("search_tables", id="search-tables")],
    )
    def test_comment_read_failure_leaves_tables_without_comments(self, tool):
        ts = SQLToolset("pg_default", include_table_comments=True, search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook(table_names=["users"])
        ts._hook.inspector.get_multi_table_comment.side_effect = OperationalError(
            "SELECT", {}, Exception("permission denied")
        )
        args = {"query": "users"} if tool == "search_tables" else {}

        result = json.loads(_call(ts, tool, args))

        assert result == ([{"name": "users"}] if tool == "list_tables" else {"tables": [{"name": "users"}]})

    @pytest.mark.parametrize(
        "tool",
        [pytest.param("list_tables", id="list-tables"), pytest.param("search_tables", id="search-tables")],
    )
    def test_comment_read_on_lost_connection_raises_and_is_not_cached(self, tool):
        ts = SQLToolset("pg_default", include_table_comments=True, search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook(table_names=["users"])
        ts._hook.inspector.get_multi_table_comment.side_effect = OperationalError(
            "SELECT",
            {},
            sqlite3.OperationalError("server closed the connection"),
            connection_invalidated=True,
        )
        args = {"query": "users"} if tool == "search_tables" else {}

        with pytest.raises(SQLToolsetConnectionError, match="server closed the connection"):
            _call(ts, tool, args)

        assert ts._catalog is None


class _FakeSearchBackend:
    """Returns canned results, ignoring the query, so tests control exactly what the toolset must filter."""

    def __init__(self, results: list[tuple[str, str | None]]) -> None:
        self.results = results
        self.limits: list[int] = []

    def search_tables(self, query, limit, *, get_catalog):
        self.limits.append(limit)
        return self.results


class _CatalogRecordingBackend:
    """Records the catalog it is handed, so tests can see what a custom backend receives."""

    def __init__(self) -> None:
        self.catalogs: list = []

    def search_tables(self, query, limit, *, get_catalog):
        self.catalogs.append(list(get_catalog()))
        return []


class TestSQLToolsetSearchTables:
    @staticmethod
    def _call(ts: SQLToolset, name: str, args: dict | None = None):
        return json.loads(asyncio.run(ts.call_tool(name, args or {}, ctx=MagicMock(), tool=MagicMock())))

    @pytest.mark.enable_redact
    def test_backend_receives_full_masked_comments(self, registered_secret):
        backend = _CatalogRecordingBackend()
        ts = SQLToolset("pg_default", search_backend=backend)
        ts._hook = _make_mock_db_hook(table_names=["users"])
        ts._hook.inspector.get_multi_table_comment.return_value = {
            (None, "users"): {"text": "x" * 190 + registered_secret + "y" * 50}
        }

        self._call(ts, "search_tables", {"query": "users"})

        assert backend.catalogs == [[("users", "x" * 190 + "***" + "y" * 50)]]

    def test_default_backend_matches_words_past_the_output_cut(self):
        ts = SQLToolset("pg_default", search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook(table_names=["ledger"])
        ts._hook.inspector.get_multi_table_comment.return_value = {
            (None, "ledger"): {"text": "a" * 300 + " invoices"}
        }

        result = self._call(ts, "search_tables", {"query": "invoices"})

        assert result == {"tables": [{"name": "ledger", "comment": "a" * 199 + "\u2026"}]}

    def test_results_outside_allowed_tables_are_filtered(self):
        """A backend that knows about more tables than the agent may use cannot widen access."""
        backend = _FakeSearchBackend([("secrets", "passwords"), ("orders", "Orders"), ("users", None)])
        ts = SQLToolset("pg_default", allowed_tables=["orders", "users"], search_backend=backend)

        result = self._call(ts, "search_tables", {"query": "anything"})

        assert result == {"tables": [{"name": "orders", "comment": "Orders"}, {"name": "users"}]}

    def test_qualified_results_are_matched_against_qualified_allowed_tables(self):
        backend = _FakeSearchBackend([("S1.A", None), ("S2.A", None), ("A", None)])
        ts = SQLToolset("sf", allowed_tables=["S1.A"], search_backend=backend)

        assert self._call(ts, "search_tables", {"query": "a"}) == {"tables": [{"name": "S1.A"}]}

    @pytest.mark.parametrize(
        ("requested", "expected_limit"),
        [
            pytest.param(None, 10, id="default"),
            pytest.param(3, 3, id="explicit"),
            pytest.param(1000, 50, id="capped"),
            pytest.param(-5, 1, id="floored"),
            pytest.param(0, 1, id="zero-is-floored-not-defaulted"),
        ],
    )
    def test_limit_is_bounded(self, requested, expected_limit):
        backend = _FakeSearchBackend([])
        ts = SQLToolset("pg_default", search_backend=backend)
        args = {"query": "x"} if requested is None else {"query": "x", "limit": requested}

        self._call(ts, "search_tables", args)

        assert backend.limits == [expected_limit]

    def test_results_are_cut_to_limit_after_filtering(self):
        backend = _FakeSearchBackend([("secret", None), ("a", None), ("b", None), ("c", None)])
        ts = SQLToolset("pg_default", allowed_tables=["a", "b", "c"], search_backend=backend)

        result = self._call(ts, "search_tables", {"query": "x", "limit": 2})

        assert [t["name"] for t in result["tables"]] == ["a", "b"]

    def test_result_comments_are_truncated(self):
        backend = _FakeSearchBackend([("orders", "c" * 500)])
        ts = SQLToolset("pg_default", search_backend=backend)

        result = self._call(ts, "search_tables", {"query": "x"})

        assert result["tables"][0]["comment"] == "c" * 199 + "\u2026"

    @pytest.mark.enable_redact
    def test_custom_backend_comment_with_a_secret_crossing_the_cut_is_masked(self, registered_secret):
        backend = _FakeSearchBackend([("users", "x" * 190 + registered_secret + "y" * 50)])
        ts = SQLToolset("pg_default", search_backend=backend)

        result = self._call(ts, "search_tables", {"query": "x"})

        assert result["tables"][0]["comment"] == "x" * 190 + "***" + "y" * 6 + "\u2026"

    def test_default_backend_introspects_once_with_the_toolsets_hook(self):
        ts = SQLToolset(
            "pg_default", allowed_tables=["users", "orders"], search_backend=KeywordTableSearchBackend()
        )
        ts._hook = _make_mock_db_hook(table_names=["users", "orders", "secrets"])
        ts._hook.inspector.get_multi_table_comment.return_value = {
            (None, "users"): {"text": "Registered customers"},
            (None, "orders"): {"text": None},
            (None, "secrets"): {"text": "customers passwords"},
        }

        first = self._call(ts, "search_tables", {"query": "customers"})
        second = self._call(ts, "search_tables", {"query": "orders"})

        assert first == {"tables": [{"name": "users", "comment": "Registered customers"}]}
        assert second == {"tables": [{"name": "orders"}]}
        ts._hook.inspector.get_table_names.assert_called_once_with(schema=None)
        ts._hook.inspector.get_multi_table_comment.assert_called_once_with(
            schema=None, filter_names=["users", "orders"]
        )

    def test_degraded_catalog_is_cached(self):
        ts = SQLToolset("pg_default", include_table_comments=True, search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook(table_names=["users"])
        ts._hook.inspector.get_multi_table_comment.side_effect = OperationalError(
            "SELECT", {}, Exception("permission denied")
        )

        self._call(ts, "search_tables", {"query": "users"})
        self._call(ts, "search_tables", {"query": "users"})

        assert ts._hook.inspector.get_multi_table_comment.call_count == 1

    def test_search_omits_comments_when_inspector_cannot_read_them_in_bulk(self):
        """SQLAlchemy 1.4's Inspector has no get_multi_table_comment."""
        ts = SQLToolset("pg_default", search_backend=KeywordTableSearchBackend())
        ts._hook = _make_mock_db_hook()
        ts._hook.inspector = MagicMock(spec=["get_table_names"])
        ts._hook.inspector.get_table_names.return_value = ["users"]

        assert self._call(ts, "search_tables", {"query": "users"}) == {"tables": [{"name": "users"}]}

    def test_calling_search_tables_without_a_backend_is_unknown(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        with pytest.raises(ValueError, match="Unknown tool: 'search_tables'"):
            asyncio.run(ts.execute_tool("search_tables", {"query": "x"}, ctx=MagicMock(), tool=MagicMock()))

    @pytest.mark.parametrize(
        ("backend", "mentioned"),
        [
            pytest.param(None, False, id="no-backend"),
            pytest.param(_FakeSearchBackend([]), True, id="with-backend"),
        ],
    )
    def test_error_hint_points_at_search_tables_only_when_registered(self, backend, mentioned):
        ts = SQLToolset("pg_default", search_backend=backend)
        ts._hook = _make_mock_db_hook()
        ts._hook.inspector.get_table_names.side_effect = Exception("boom")

        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock()))

        assert ("search_tables" in exc_info.value.message) is mentioned

    @pytest.mark.parametrize(
        ("table_count", "listed"),
        [pytest.param(3, True, id="at-threshold"), pytest.param(4, False, id="over-threshold")],
    )
    def test_list_tables_stops_listing_over_max_listed_tables(self, table_count, listed):
        names = [f"t{i}" for i in range(table_count)]
        ts = SQLToolset("pg_default", search_backend=_FakeSearchBackend([]), max_listed_tables=3)
        ts._hook = _make_mock_db_hook(table_names=names)

        result = self._call(ts, "list_tables")

        if listed:
            assert result == names
        else:
            assert result["table_count"] == table_count
            assert "search_tables" in result["hint"]

    def test_list_tables_has_no_limit_without_a_backend(self):
        names = [f"t{i}" for i in range(150)]
        ts = SQLToolset("pg_default", max_listed_tables=3)
        ts._hook = _make_mock_db_hook(table_names=names)

        assert self._call(ts, "list_tables") == names


class TestSQLToolsetMultiSchema:
    """Schema-qualified allowed_tables span multiple schemas in one database."""

    @staticmethod
    def _schema_aware_hook(tables_by_schema: dict[str | None, list[str]]):
        hook = MagicMock(spec=DbApiHook)
        hook.inspector = MagicMock()
        hook.inspector.get_table_names.side_effect = lambda schema=None: tables_by_schema.get(schema, [])
        hook.get_table_columns_with_comments.return_value = [{"name": "id", "type": "INTEGER"}]
        hook.get_table_comment.return_value = None
        return hook

    def test_list_tables_spans_multiple_schemas(self):
        ts = SQLToolset(
            "sf",
            allowed_tables=["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS", "MODEL_CRM.SF_ASTRO_ORGS"],
        )
        ts._hook = self._schema_aware_hook(
            {
                "MODEL_ASTRO": ["DEPLOYMENT_IMAGE_DETAILS", "OTHER_TABLE"],
                "MODEL_CRM": ["SF_ASTRO_ORGS"],
            }
        )

        result = json.loads(asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock())))
        assert result == ["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS", "MODEL_CRM.SF_ASTRO_ORGS"]

    def test_list_tables_never_introspects_none_schema_when_all_qualified(self):
        """Regression for the 'SHOW TABLES IN SCHEMA "DB"."None"' failure."""
        ts = SQLToolset("sf", allowed_tables=["MODEL_ASTRO.X", "MODEL_CRM.Y"])
        ts._hook = self._schema_aware_hook({"MODEL_ASTRO": ["X"], "MODEL_CRM": ["Y"]})

        asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock()))

        called_schemas = {c.kwargs.get("schema") for c in ts._hook.inspector.get_table_names.call_args_list}
        assert called_schemas == {"MODEL_ASTRO", "MODEL_CRM"}
        assert None not in called_schemas

    def test_list_tables_mixed_qualified_and_default(self):
        ts = SQLToolset("pg", allowed_tables=["users", "MODEL_ASTRO.X"], schema="public")
        ts._hook = self._schema_aware_hook({"public": ["users", "orders"], "MODEL_ASTRO": ["X", "Z"]})

        result = json.loads(asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock())))
        # Qualified schemas listed first (sorted), then the default schema.
        assert result == ["MODEL_ASTRO.X", "users"]

    def test_get_schema_routes_to_qualified_schema(self):
        ts = SQLToolset("sf", allowed_tables=["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS"])
        ts._hook = self._schema_aware_hook({"MODEL_ASTRO": ["DEPLOYMENT_IMAGE_DETAILS"]})

        result = json.loads(
            asyncio.run(
                ts.call_tool(
                    "get_schema",
                    {"table_name": "MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS"},
                    ctx=MagicMock(),
                    tool=MagicMock(),
                )
            )
        )
        assert result == {"columns": [{"name": "id", "type": "INTEGER"}], "column_count": 1}
        ts._hook.get_table_columns_with_comments.assert_called_once_with(
            "DEPLOYMENT_IMAGE_DETAILS", schema="MODEL_ASTRO"
        )

    def test_get_schema_blocks_table_outside_allowed_schema(self):
        ts = SQLToolset("sf", allowed_tables=["MODEL_ASTRO.X"])
        ts._hook = self._schema_aware_hook({"MODEL_ASTRO": ["X"]})

        result = json.loads(
            asyncio.run(
                ts.call_tool(
                    "get_schema", {"table_name": "SECRETS.PASSWORDS"}, ctx=MagicMock(), tool=MagicMock()
                )
            )
        )
        assert "error" in result
        ts._hook.get_table_columns_with_comments.assert_not_called()

    def test_get_schema_unqualified_uses_default_schema(self):
        ts = SQLToolset("pg", schema="public")
        ts._hook = self._schema_aware_hook({"public": ["users"]})

        asyncio.run(ts.call_tool("get_schema", {"table_name": "users"}, ctx=MagicMock(), tool=MagicMock()))
        ts._hook.get_table_columns_with_comments.assert_called_once_with("users", schema="public")

    def test_list_tables_matches_case_insensitively(self):
        """Snowflake reflects unquoted names lowercased; uppercase allowed_tables still match."""
        ts = SQLToolset(
            "sf",
            allowed_tables=["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS", "MODEL_CRM.SF_ASTRO_ORGS"],
        )
        ts._hook = self._schema_aware_hook(
            {
                "MODEL_ASTRO": ["deployment_image_details", "other"],
                "MODEL_CRM": ["sf_astro_orgs"],
            }
        )

        result = json.loads(asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock())))
        assert result == ["MODEL_ASTRO.deployment_image_details", "MODEL_CRM.sf_astro_orgs"]

    def test_get_schema_matches_case_insensitively(self):
        ts = SQLToolset("sf", allowed_tables=["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS"])
        ts._hook = self._schema_aware_hook({"MODEL_ASTRO": ["deployment_image_details"]})

        result = json.loads(
            asyncio.run(
                ts.call_tool(
                    "get_schema",
                    {"table_name": "MODEL_ASTRO.deployment_image_details"},
                    ctx=MagicMock(),
                    tool=MagicMock(),
                )
            )
        )
        assert "error" not in result
        ts._hook.get_table_columns_with_comments.assert_called_once_with(
            "deployment_image_details", schema="MODEL_ASTRO"
        )

    def test_list_tables_deduplicates_same_table(self):
        """A table listed both qualified and unqualified appears once."""
        ts = SQLToolset("pg", allowed_tables=["public.users", "users"], schema="public")
        ts._hook = self._schema_aware_hook({"public": ["users"]})

        result = json.loads(asyncio.run(ts.call_tool("list_tables", {}, ctx=MagicMock(), tool=MagicMock())))
        assert result == ["public.users"]


class TestSQLToolsetMetadataStatements:
    """Read-only metadata statements (DESCRIBE/SHOW) flow through the query tool."""

    def test_describe_allowed_through_query(self):
        """DESCRIBE is read-only metadata and should not be rejected as unsafe."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(
            records=[("id", "INTEGER"), ("name", "VARCHAR")],
            last_description=[("column_name",), ("data_type",)],
        )

        result = asyncio.run(
            ts.call_tool("query", {"sql": "DESCRIBE TABLE users"}, ctx=MagicMock(), tool=MagicMock())
        )
        data = json.loads(result)
        assert "rows" in data
        _assert_executed(ts._hook, "DESCRIBE TABLE users")

    def test_show_allowed_with_snowflake_dialect(self):
        """SHOW parses to a metadata statement once the hook's dialect is passed through."""
        ts = SQLToolset("sf_default")
        ts._hook = _make_mock_db_hook(records=[("USERS",)], last_description=[("name",)])
        ts._hook.dialect_name = "snowflake"

        result = asyncio.run(ts.call_tool("query", {"sql": "SHOW TABLES"}, ctx=MagicMock(), tool=MagicMock()))
        data = json.loads(result)
        assert "rows" in data
        _assert_executed(ts._hook, "SHOW TABLES")

    @pytest.mark.parametrize(
        "sql",
        # SHOW falls back to Command on Postgres (no SHOW support); DELETE is a write.
        ["SHOW TABLES", "DELETE FROM users"],
        ids=["show_without_dialect_support", "write"],
    )
    def test_query_blocks_disallowed_statements(self, sql):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        # The statement is rejected before execution and surfaced to the agent as a
        # retry; get_records is never reached, so the guardrail still holds.
        with pytest.raises(ModelRetry) as exc_info:
            asyncio.run(ts.call_tool("query", {"sql": sql}, ctx=MagicMock(), tool=MagicMock()))
        assert "not allowed" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_check_query_accepts_describe(self):
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook()

        result = asyncio.run(
            ts.call_tool("check_query", {"sql": "DESCRIBE TABLE users"}, ctx=MagicMock(), tool=MagicMock())
        )
        assert json.loads(result)["valid"] is True

    def test_check_query_handles_unresolvable_connection(self):
        """check_query stays usable (dialect-agnostic) when the connection can't be resolved."""
        ts = SQLToolset("missing_conn")
        with patch.object(ts, "_get_db_hook", side_effect=RuntimeError("no such connection")):
            result = asyncio.run(
                ts.call_tool("check_query", {"sql": "SELECT 1"}, ctx=MagicMock(), tool=MagicMock())
            )
        assert json.loads(result)["valid"] is True


def _run_query(ts: SQLToolset, sql: str):
    return asyncio.run(ts.call_tool("query", {"sql": sql}, ctx=MagicMock(), tool=MagicMock()))


def _run_check(ts: SQLToolset, sql: str):
    return json.loads(
        asyncio.run(ts.call_tool("check_query", {"sql": sql}, ctx=MagicMock(), tool=MagicMock()))
    )


class TestSQLToolsetAllowedTablesQueryEnforcement:
    """``allowed_tables`` is enforced on the query/check_query tools, not just on discovery."""

    def test_query_allows_table_on_the_list(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        result = _run_query(ts, "SELECT id FROM orders")

        assert "rows" in json.loads(result)
        _assert_executed(ts._hook, "SELECT id FROM orders")

    def test_query_blocks_table_off_the_list(self):
        """The headline escape: querying a table that is not on the allow-list is refused."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT * FROM secret_salaries")

        assert "not in the allowed tables list" in exc_info.value.message
        assert "secret_salaries" in exc_info.value.message
        ts._hook.run.assert_not_called()

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM (SELECT * FROM secret_salaries) x",
            "WITH s AS (SELECT * FROM secret_salaries) SELECT * FROM s",
            "SELECT * FROM orders JOIN secret_salaries ON orders.id = secret_salaries.id",
            "SELECT * FROM orders UNION SELECT * FROM secret_salaries",
            "SELECT * FROM secret_salaries WHERE id IN (SELECT id FROM orders)",
        ],
        ids=["subquery", "cte_body", "join", "union", "where_subquery"],
    )
    def test_query_blocks_disallowed_table_reached_indirectly(self, sql):
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, sql)

        assert "secret_salaries" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_blocks_catalog_enumeration(self):
        """information_schema/pg_catalog are ordinary tables, so the allow-list blocks them too."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT table_name FROM information_schema.tables")

        assert "information_schema.tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_allows_cte_reference_not_mistaken_for_table(self):
        """A CTE whose name is not on the list is fine as long as its body stays allowed."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        result = _run_query(ts, "WITH ranked AS (SELECT * FROM orders) SELECT * FROM ranked")

        assert "rows" in json.loads(result)

    def test_query_blocks_table_valued_function(self):
        """dblink reaches data through a path the list can't describe, so it is refused."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT * FROM dblink('host=evil', 'SELECT 1') AS t(x int)")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    @pytest.mark.parametrize(
        "sql",
        [
            # File read (needs a privileged role) and table exfiltration (needs only a
            # read role) -- the two headline classes. The full function family is covered
            # at the unit layer (test_sql_validation.py); here we prove the wiring.
            "SELECT pg_read_file('/etc/passwd')",
            "SELECT query_to_xml('SELECT * FROM secret_salaries', true, false, '')",
        ],
        ids=["pg_read_file", "query_to_xml"],
    )
    def test_query_blocks_data_reaching_functions(self, sql):
        """A function reaching a file/other table/program carries no table node, so it
        would otherwise slip past the allow-list. It must be refused before execution,
        surfaced as a ModelRetry, with the query never handed to the database."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, sql)

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_blocks_copy_from_program_under_allow_writes(self):
        """COPY ... FROM PROGRAM is OS command execution. Even with allow_writes=True (only
        the table scan runs there), the allow-list must refuse it -- its allow-listed target
        table does not make the program channel safe."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "COPY orders FROM PROGRAM 'id > /tmp/x'")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_check_query_reports_data_reaching_function_invalid(self):
        """check_query surfaces the same rejection so the agent learns before executing."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        result = _run_check(ts, "SELECT pg_read_file('/etc/passwd')")

        assert result["valid"] is False
        assert "cannot be checked against allowed_tables" in result["error"]

    def test_query_allows_typed_builtins_over_allowed_table(self):
        """sqlglot-recognized builtins over an allowed table pass without allowed_functions."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook(records=[(2,)], last_description=[("n",)])
        ts._hook.dialect_name = "postgresql"

        result = _run_query(ts, "SELECT count(*), lower(name) FROM orders")

        assert "rows" in json.loads(result)
        _assert_executed(ts._hook, "SELECT count(*), lower(name) FROM orders")

    def test_query_blocks_unrecognized_function_by_default(self):
        """Fail-closed: a legit-but-unrecognized builtin (json_build_object) is refused
        until the operator permits it, so an unknown function can never slip through."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT json_build_object('id', id) FROM orders")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_allows_function_named_in_allowed_functions(self):
        """allowed_functions is the opt-in escape hatch for a safe unrecognized function."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allowed_functions=["json_build_object"])
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("obj",)])
        ts._hook.dialect_name = "postgresql"

        result = _run_query(ts, "SELECT json_build_object('id', id) FROM orders")

        assert "rows" in json.loads(result)
        _assert_executed(ts._hook, "SELECT json_build_object('id', id) FROM orders")

    def test_allowed_functions_does_not_permit_a_dangerous_sibling(self):
        """Permitting one function does not open the door to another unlisted one."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allowed_functions=["json_build_object"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "postgresql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT json_build_object('x', pg_read_file('/etc/passwd')) FROM orders")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_blocks_show_when_allowlist_active(self):
        ts = SQLToolset("sf_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "snowflake"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SHOW TABLES")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_blocks_describe_of_disallowed_table(self):
        ts = SQLToolset("sf_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "snowflake"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "DESCRIBE TABLE secret_salaries")

        assert "secret_salaries" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_query_allows_describe_of_allowed_table(self):
        ts = SQLToolset("sf_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook(records=[("id", "INT")], last_description=[("name",), ("type",)])
        ts._hook.dialect_name = "snowflake"

        result = _run_query(ts, "DESCRIBE TABLE orders")

        assert "rows" in json.loads(result)
        _assert_executed(ts._hook, "DESCRIBE TABLE orders")

    def test_query_allows_schema_qualified_table_on_list(self):
        ts = SQLToolset("sf", allowed_tables=["MODEL_CRM.SF_ASTRO_ORGS"])
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])
        ts._hook.dialect_name = "snowflake"

        result = _run_query(ts, "SELECT * FROM MODEL_CRM.SF_ASTRO_ORGS")

        assert "rows" in json.loads(result)

    def test_query_unqualified_resolves_to_default_schema(self):
        """``public.orders`` and ``orders`` denote the same table when schema='public'."""
        ts = SQLToolset("pg", allowed_tables=["orders"], schema="public")
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        # Qualifying with the default schema must still match the bare allow-list entry.
        result = _run_query(ts, "SELECT * FROM public.orders")
        assert "rows" in json.loads(result)

    def test_no_allowlist_leaves_queries_unrestricted(self):
        """Without allowed_tables the query tool behaves exactly as before (allow-all)."""
        ts = SQLToolset("pg_default")
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        result = _run_query(ts, "SELECT * FROM anything_at_all")

        assert "rows" in json.loads(result)
        _assert_executed(ts._hook, "SELECT * FROM anything_at_all")

    def test_check_query_reports_disallowed_table_as_invalid(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        data = _run_check(ts, "SELECT * FROM secret_salaries")

        assert data["valid"] is False
        assert "secret_salaries" in data["error"]

    def test_check_query_valid_for_allowed_table(self):
        ts = SQLToolset("pg_default", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook()

        assert _run_check(ts, "SELECT * FROM orders")["valid"] is True

    def test_writes_still_bounded_by_allowed_tables(self):
        """allow_writes widens the statement types, but the allow-list still scopes the target."""
        ts = SQLToolset("pg_default", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook(records=[], last_description=None)

        # An allowed target is written.
        _run_query(ts, "INSERT INTO orders (id) VALUES (1)")
        _assert_executed(ts._hook, "INSERT INTO orders (id) VALUES (1)")

        # A disallowed target is refused before execution.
        ts._hook.run.reset_mock()
        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "INSERT INTO secret_salaries (id) VALUES (1)")
        assert "secret_salaries" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_writes_reject_dynamic_sql_the_parser_cannot_inspect(self):
        """allow_writes skips the read-only validator, so the allow-list must still
        refuse dynamic SQL (EXEC/EXECUTE) whose table access is opaque."""
        ts = SQLToolset("mssql_default", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = "mssql"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "EXEC sp_who")

        assert "cannot be checked against allowed_tables" in exc_info.value.message
        ts._hook.run.assert_not_called()


class TestSQLToolsetAllowedTablesBypassRegressions:
    """Regression tests for bypasses found by adversarial red-teaming of the allow-list."""

    @pytest.mark.parametrize(
        ("sql", "dialect", "allow_writes"),
        [
            # CTE scope: a same-named CTE in an inner/sibling scope must not hide the real table.
            (
                "SELECT * FROM secret_salaries WHERE id IN "
                "(WITH secret_salaries AS (SELECT 1 id) SELECT id FROM secret_salaries)",
                "postgresql",
                False,
            ),
            # Non-recursive CTE is not in scope within its own body.
            (
                "WITH secret_salaries AS (SELECT * FROM secret_salaries) SELECT * FROM secret_salaries",
                "postgresql",
                False,
            ),
            # A CTE may only reference earlier siblings; a later-defined name is the real table.
            (
                "WITH a AS (SELECT * FROM secret_salaries), secret_salaries AS (SELECT 1 id) SELECT * FROM a",
                "postgresql",
                False,
            ),
            # Cross-database / catalog qualifier the schema.table allow-list cannot describe.
            ("SELECT * FROM secretdb.public.orders", "snowflake", False),
            ("SELECT * FROM secret_salaries..orders", "mssql", False),
            # MySQL executable comments execute on the engine but sqlglot treats them as inert.
            ("SELECT * FROM orders/*!UNION SELECT * FROM secret_salaries*/", "mysql", False),
            ("SELECT id FROM orders /*!50000 UNION SELECT id FROM secret_salaries */", "mysql", False),
            # ... also where sqlglot keeps no comment on the AST, and in write mode.
            (
                "SELECT CAST(id AS /*! SIGNED) FROM secret_salaries UNION SELECT CAST(id AS */ SIGNED) "
                "FROM orders",
                "mysql",
                False,
            ),
            (
                "SELECT CAST(id AS /*! SIGNED) FROM secret_salaries UNION SELECT CAST(id AS */ SIGNED) "
                "FROM orders",
                "mysql",
                True,
            ),
            # Unicode-escaped identifier in write mode.
            ('SELECT id, U&"\\0069d" FROM orders', "postgresql", True),
            # TABLE <name> shorthand (mis-parsed) and TABLE('name') row source (string-named).
            ("TABLE secret_salaries UNION SELECT * FROM orders", "postgresql", False),
            ("SELECT * FROM TABLE('secret_salaries')", "snowflake", False),
            # Write-mode CTE shadowing the DML target.
            ("WITH secret_salaries AS (SELECT 1) DELETE FROM secret_salaries", "postgresql", True),
            # Quoted identifier is case-distinct on the engine but case-folds into the list.
            ('SELECT * FROM "Orders"', "postgresql", False),
            # A DML source CTE whose body reads an off-list table is still caught.
            (
                "WITH src AS (SELECT * FROM secret_salaries) INSERT INTO orders SELECT * FROM src",
                "postgresql",
                True,
            ),
        ],
        ids=[
            "cte_inner_shadow",
            "cte_self_body",
            "cte_forward_ref",
            "catalog_cross_db",
            "mssql_empty_middle",
            "mysql_exec_comment",
            "mysql_versioned_comment",
            "mysql_comment_dropped_by_parser",
            "mysql_comment_dropped_by_parser_write",
            "unicode_escape_write",
            "table_shorthand",
            "table_row_source",
            "write_cte_target",
            "quoted_case_distinct",
            "dml_cte_body_reads_offlist",
        ],
    )
    def test_known_bypasses_are_rejected(self, sql, dialect, allow_writes):
        ts = SQLToolset("c", allowed_tables=["orders"], allow_writes=allow_writes)
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = dialect

        with pytest.raises(ModelRetry):
            _run_query(ts, sql)
        ts._hook.run.assert_not_called()

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM t /*!INTO OUTFILE '/tmp/x.txt' */", "mysql"),
            ("SELECT U&\"n\\0065xtval\"('s')", "postgresql"),
        ],
        ids=["comment", "unicode_escape"],
    )
    def test_read_only_without_allowed_tables_rejects(self, sql, dialect):
        ts = SQLToolset("c")
        ts._hook = _make_mock_db_hook()
        ts._hook.dialect_name = dialect

        with pytest.raises(ModelRetry):
            _run_query(ts, sql)
        ts._hook.run.assert_not_called()
        assert _run_check(ts, sql)["valid"] is False

    def test_comment_still_runs_in_write_mode_without_allowed_tables(self):
        """Nothing is enforced without an allow-list in write mode, so a comment is not refused."""
        ts = SQLToolset("c", allow_writes=True)
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        sql = "SELECT id FROM orders -- newest first"
        _run_query(ts, sql)

        _assert_executed(ts._hook, sql)

    def test_legit_cte_over_allowed_table_still_runs(self):
        """The scope-aware fix must not false-reject a genuine CTE over an allowed table."""
        ts = SQLToolset("c", allowed_tables=["orders"])
        ts._hook = _make_mock_db_hook(records=[(1,)], last_description=[("id",)])

        result = _run_query(ts, "WITH ranked AS (SELECT * FROM orders) SELECT * FROM ranked")

        assert "rows" in json.loads(result)
        assert ts._hook.run.call_count == 1

    def test_dml_with_cte_source_over_allowed_table_runs(self):
        """A CTE used as a DML source must not be mistaken for a disallowed base table."""
        ts = SQLToolset("c", allowed_tables=["orders"], allow_writes=True)
        ts._hook = _make_mock_db_hook(records=[], last_description=None)

        sql = "WITH src AS (SELECT * FROM orders) INSERT INTO orders SELECT * FROM src"
        _run_query(ts, sql)

        _assert_executed(ts._hook, sql)


_CUSTOMER_COLUMNS = [
    {"name": "id", "type": "INTEGER"},
    {"name": "name", "type": "VARCHAR"},
    {"name": "email", "type": "VARCHAR", "comment": "contact SENTINEL-EMAIL"},
    {"name": "region", "type": "VARCHAR"},
]
_ORDER_COLUMNS = [
    {"name": "id", "type": "INTEGER"},
    {"name": "customer_id", "type": "INTEGER"},
    {"name": "amount", "type": "NUMERIC"},
    {"name": "email", "type": "VARCHAR"},
]


def _make_column_toolset(**kwargs) -> SQLToolset:
    """A toolset that may read every column of ``orders`` but not ``customers.email``."""
    kwargs.setdefault("allowed_tables", ["customers", "orders"])
    kwargs.setdefault("allowed_columns", {"customers": ["id", "name", "region"]})
    ts = SQLToolset("pg_default", **kwargs)
    hook = _make_mock_db_hook(table_names=["customers", "orders"], records=[(1,)], last_description=[("id",)])
    hook.dialect_name = "postgresql"
    columns = {"customers": _CUSTOMER_COLUMNS, "orders": _ORDER_COLUMNS}
    hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]
    ts._hook = hook
    return ts


# One query per way a denied read is reported; the full matrix is in test_sql_validation.py.
_DENIED_QUERIES = pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT email FROM customers", "customers.email"),
        ("SELECT id FROM customers WHERE email IS NOT NULL", "customers.email"),
        (
            "WITH c AS (SELECT email AS e FROM customers) SELECT 1 FROM c WHERE e IS NOT NULL",
            "customers.email",
        ),
        ("SELECT * FROM customers", "SELECT * on customers"),
        ("SELECT email FROM customers JOIN orders ON customers.id = orders.customer_id", "email"),
    ],
    ids=["select_list", "where", "cte_alias", "star", "ambiguous"],
)


class TestSQLToolsetAllowedColumns:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"allowed_columns": {"customers": ["id"]}}, "requires allowed_tables"),
            ({"allowed_columns": {}}, "requires allowed_tables"),
            (
                {"allowed_tables": ["customers"], "allowed_columns": {"secrets": ["id"]}},
                "'secrets'.*not in allowed_tables",
            ),
            (
                {
                    "allowed_tables": ["customers"],
                    "schema": "public",
                    "allowed_columns": {"customers": ["id"], "public.customers": ["id"]},
                },
                "same table twice.*'customers'.*'public.customers'",
            ),
            (
                {"allowed_tables": ["customers"], "allowed_columns": {"customers": "id"}},
                "must be a list of column names",
            ),
            (
                {"allowed_tables": ["customers"], "allowed_columns": {"customers": [1]}},
                "must be a list of column names",
            ),
            (
                {"allowed_tables": ["customers"], "allowed_columns": {"customers": None}},
                "must be a list of column names",
            ),
            (
                {"allowed_tables": ["customers"], "allowed_columns": {"customers": 5}},
                "must be a list of column names",
            ),
            (
                {
                    "allowed_tables": ["customers", "public.customers"],
                    "allowed_columns": {"customers": ["id"]},
                },
                "'customers' both with and without a schema",
            ),
            (
                {
                    "allowed_tables": ["customers", "public.customers"],
                    "allowed_columns": {"public.customers": ["id"]},
                },
                "'customers' both with and without a schema",
            ),
            (
                {
                    "allowed_tables": ["customers", "public.customers"],
                    "allowed_columns": {"customers": ["id"], "public.customers": ["id", "email"]},
                },
                "'customers' both with and without a schema",
            ),
        ],
        ids=[
            "without_allowed_tables",
            "empty_dict_without_allowed_tables",
            "key_not_allowed",
            "duplicate_key",
            "str_value",
            "non_str_column",
            "none_value",
            "int_value",
            "bare_spelling_only",
            "qualified_spelling_only",
            "spellings_with_different_columns",
        ],
    )
    def test_init_rejects(self, kwargs, match):
        with pytest.raises(ValueError, match=match):
            SQLToolset("pg_default", **kwargs)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"allowed_tables": ["customers"], "allowed_columns": {"CUSTOMERS": ["ID"]}},
            {
                "allowed_tables": ["customers"],
                "schema": "public",
                "allowed_columns": {"public.customers": ["id"]},
            },
            {"allowed_tables": ["customers"], "allowed_columns": {"customers": []}},
            {
                "allowed_tables": ["customers", "public.customers"],
                "allowed_columns": {"customers": ["id"], "public.customers": ["id"]},
            },
            {
                "allowed_tables": ["customers", "public.customers"],
                "schema": "public",
                "allowed_columns": {"customers": ["id"]},
            },
            {
                "allowed_tables": ["customers", "other.customers"],
                "schema": "public",
                "allowed_columns": {"customers": ["id"]},
            },
        ],
        ids=[
            "upper_key",
            "qualified_key_default_schema",
            "empty_list",
            "both_spellings_narrowed",
            "both_spellings_are_one_table_with_a_schema",
            "same_name_in_another_schema",
        ],
    )
    def test_init_accepts(self, kwargs):
        SQLToolset("pg_default", **kwargs)

    @_DENIED_QUERIES
    def test_query_rejects_denied_read(self, sql, expected):
        ts = _make_column_toolset()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, sql)

        assert expected in exc_info.value.message
        ts._hook.run.assert_not_called()

    @_DENIED_QUERIES
    def test_check_query_rejects_denied_read(self, sql, expected):
        ts = _make_column_toolset()

        result = _run_check(ts, sql)

        assert result["valid"] is False
        assert expected in result["error"]
        ts._hook.run.assert_not_called()

    def test_a_case_sensitive_column_of_an_unrestricted_table_does_not_hide_a_denied_read(self):
        ts = _make_column_toolset()
        columns = {
            "customers": _CUSTOMER_COLUMNS,
            "orders": [{"name": "id"}, {"name": "customer_id"}, {"name": "amount"}, {"name": "Email"}],
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]

        result = _run_check(ts, "SELECT c.id, (SELECT email FROM orders LIMIT 1) FROM customers c")

        assert result["valid"] is False
        assert "customers.email" in result["error"]

    @pytest.mark.parametrize(
        ("denied", "missing"),
        [
            ("SELECT c.email FROM customers c", "SELECT c.ssn FROM customers c"),
            ("SELECT email FROM customers", "SELECT ssn FROM customers"),
            (
                "SELECT email FROM customers JOIN orders ON customers.id = orders.customer_id",
                "SELECT ssn FROM customers JOIN orders ON customers.id = orders.customer_id",
            ),
            (
                "SELECT o.id FROM orders o JOIN customers c ON true WHERE c.email IS NULL",
                "SELECT o.id FROM orders o JOIN customers c ON true WHERE c.ssn IS NULL",
            ),
            (
                "SELECT 1 FROM orders o, customers c WHERE email IS NULL",
                "SELECT 1 FROM orders o, customers c WHERE ssn IS NULL",
            ),
            (
                "WITH c AS (SELECT id FROM customers) SELECT email FROM c",
                "WITH c AS (SELECT id FROM customers) SELECT ssn FROM c",
            ),
        ],
        ids=["qualified", "bare", "bare_beside_unrestricted_table", "join_where", "cross_join", "cte"],
    )
    def test_denial_does_not_reveal_whether_a_column_exists(self, denied, missing):
        messages = []
        for sql in (denied, missing):
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(_make_column_toolset(), sql)
            messages.append(exc_info.value.message)

        assert messages[0].replace("email", "COLUMN") == messages[1].replace("ssn", "COLUMN")
        assert "not allowed or do not exist" in messages[0]

    @pytest.mark.parametrize(
        "template",
        [
            "SELECT count(*) AS {c} FROM customers GROUP BY id HAVING {c} > 1",
            "SELECT region AS {c}, count(*) FROM customers GROUP BY {c}",
            "SELECT id AS {c} FROM customers WHERE {c} > 0",
        ],
        ids=["having", "group_by", "where"],
    )
    def test_alias_refusal_suggests_a_rewrite_whether_or_not_the_column_exists(self, template):
        messages = []
        for name in ("email", "ssn"):
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(_make_column_toolset(), template.format(c=name))
            messages.append(exc_info.value.message)

        for name, message in zip(("email", "ssn"), messages):
            assert f"{name} is an output alias" in message
            assert "write the expression itself or its position" in message
        assert messages[0].replace("email", "COLUMN") == messages[1].replace("ssn", "COLUMN")

    def test_syntax_the_column_check_does_not_know_is_refused(self):
        ts = _make_column_toolset()
        ts._hook.dialect_name = "duckdb"

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT #3 FROM customers")

        assert "a positional column reference such as #1" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_a_date_part_taken_from_any_argument_is_refused(self):
        ts = _make_column_toolset()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT id, date_add('epoch', INTERVAL '1 day', timezone) FROM customers")

        assert "a date function with a date part" in exc_info.value.message
        ts._hook.run.assert_not_called()

    def test_a_refusal_that_is_not_about_an_alias_has_no_rewrite_hint(self):
        with pytest.raises(ModelRetry) as exc_info:
            _run_query(_make_column_toolset(), "SELECT email FROM customers")

        assert "output alias" not in exc_info.value.message

    def test_an_alias_in_a_query_that_reaches_no_restricted_table_runs(self):
        ts = _make_column_toolset()
        sql = "SELECT count(*) AS n FROM orders GROUP BY id HAVING n > 1"

        _run_query(ts, sql)

        _assert_executed(ts._hook, sql)

    def test_denial_names_the_prefixed_get_schema_tool(self):
        ts = _make_column_toolset(tool_prefix="pg")

        with pytest.raises(ModelRetry, match="Use pg_get_schema to see the columns you may query"):
            _call_prefixed(ts, "pg_query", {"sql": "SELECT email FROM customers"})

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT count(*) FROM customers",
            "SELECT id, name FROM customers WHERE region = 'x' ORDER BY name",
            "SELECT * FROM orders",
            "SELECT email FROM orders",
            "SELECT ID, Name FROM customers",
        ],
        ids=["count_star", "allowed_columns_only", "star_on_unrestricted", "email_on_unrestricted", "case"],
    )
    def test_query_accepts_allowed_read(self, sql):
        ts = _make_column_toolset()

        assert "rows" in json.loads(_run_query(ts, sql))
        _assert_executed(ts._hook, sql)

    @pytest.mark.parametrize("dialect_name", ["postgresql", "mysql", "snowflake", None], ids=str)
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT count(*) FROM customers",
            "SELECT id FROM customers WHERE name = 'a'",
            "SELECT region, count(*) FROM customers GROUP BY region HAVING max(name) > 'a'",
            "SELECT c.name FROM customers c JOIN orders o ON o.customer_id = c.id AND region = 'x'",
            "SELECT region, count(*) FROM customers GROUP BY region",
            "SELECT id, name FROM customers ORDER BY name",
            "SELECT DISTINCT region FROM customers",
            "SELECT id, row_number() OVER (PARTITION BY region ORDER BY name) FROM customers",
            "SELECT CASE WHEN region = 'x' THEN name END FROM customers",
            "SELECT lower(name) FROM customers",
            "SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders)",
            "WITH k AS (SELECT id, name FROM customers) SELECT name FROM k",
            "SELECT id FROM customers UNION SELECT id FROM orders",
            "SELECT * FROM orders",
            "SELECT ID, Name FROM CUSTOMERS",
            "SELECT region, count(*) FROM customers GROUP BY 1 ORDER BY 2",
            "SELECT region, count(*) FROM customers GROUP BY region ORDER BY count(*)",
            "SELECT count(*) AS n FROM orders GROUP BY id HAVING n > 1",
            "SELECT EXTRACT(year FROM name), count(*) FROM customers GROUP BY 1",
        ],
        ids=[
            "count_star",
            "where",
            "having",
            "join_on",
            "group_by",
            "order_by",
            "distinct",
            "window",
            "case",
            "function",
            "subquery",
            "cte",
            "union",
            "star_on_unrestricted",
            "case_insensitive",
            "position",
            "repeated_expression",
            "alias_without_restricted_table",
            "extract_from",
        ],
    )
    def test_query_accepts_allowed_columns_used_directly(self, sql, dialect_name):
        ts = _make_column_toolset()
        ts._hook.dialect_name = dialect_name

        assert "rows" in json.loads(_run_query(ts, sql))
        _assert_executed(ts._hook, sql)

    def test_a_bare_name_refusal_says_how_to_qualify_it(self):
        with pytest.raises(ModelRetry) as exc_info:
            _run_query(
                _make_column_toolset(),
                "SELECT amount FROM customers c JOIN orders o ON o.customer_id = c.id",
            )

        assert "customers.amount" in exc_info.value.message
        assert "qualify a column of another table or subquery with its alias" in exc_info.value.message

    @pytest.mark.parametrize(
        ("template", "hint"),
        [
            ("SELECT {c} FROM customers", False),
            ("SELECT c.{c} FROM customers c JOIN orders o ON o.customer_id = c.id", False),
            ("SELECT {c} FROM customers c JOIN orders o ON o.customer_id = c.id", True),
            ("SELECT 1 FROM customers c, orders o WHERE EXISTS (SELECT 1 WHERE {c} > 0)", True),
        ],
        ids=["one_source", "qualified", "bare_beside_another_source", "bare_in_subquery_of_a_join"],
    )
    def test_the_qualify_hint_depends_only_on_how_the_query_is_written(self, template, hint):
        messages = []
        for name in ("email", "ssn"):
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(_make_column_toolset(), template.format(c=name))
            messages.append(exc_info.value.message)

        assert messages[0].replace("email", "COLUMN") == messages[1].replace("ssn", "COLUMN")
        assert ("qualify a column of another table" in messages[0]) is hint

    @pytest.mark.parametrize("dialect_name", ["postgresql", "snowflake", None], ids=str)
    @pytest.mark.parametrize(
        "template",
        [
            "SELECT 1 FROM customers c JOIN (SELECT 1 AS {c}) s USING ({c})",
            "SELECT {c}.x FROM customers",
            "SELECT id FROM customers WHERE {c}.x = 1",
        ],
        ids=["using_derived", "struct_field_select", "struct_field_where"],
    )
    def test_using_and_struct_field_refusals_read_alike(self, template, dialect_name):
        messages = []
        for name in ("email", "ssn", "zzz"):
            ts = _make_column_toolset()
            ts._hook.dialect_name = dialect_name
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(ts, template.format(c=name))
            messages.append(re.sub(r"\b(email|ssn|zzz)\b", "column", exc_info.value.message.lower()))

        assert messages[0] == messages[1] == messages[2]
        assert "customers.column" in messages[0]

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT email FROM customers",
            "SELECT ssn FROM customers c JOIN orders o ON o.customer_id = c.id",
            "SELECT count(*) AS ssn FROM customers GROUP BY id HAVING ssn > 1",
            "SELECT 1 FROM customers c JOIN (SELECT 1 AS email) s USING (email)",
            "SELECT email.x FROM customers",
            "SELECT 1 FROM customers c, LATERAL (SELECT count(*) AS n FROM orders GROUP BY l.n) l",
            "SELECT 1 FROM customers a JOIN customers a ON true",
            "SELECT ctid FROM customers",
        ],
        ids=["bare", "beside_join", "alias", "using", "struct_field", "own_alias", "uncheckable", "pseudo"],
    )
    def test_columns_the_agent_may_not_see_do_not_change_the_message(self, sql):
        """
        Guards the toolset's own hints (output alias, qualify, qualifier note) against the full columns.

        They are built from the statement and the refused names, never from a restricted table's
        column list. If the core check read that list, this may stay green: that is held by
        ``test_columns_the_check_must_not_see_change_nothing`` in test_sql_validation.py.
        """
        messages = []
        for hidden in ([], ["email"], ["email", "ssn", "ctid", "l", "n", "x"]):
            ts = _make_column_toolset()
            columns = {
                "customers": [{"name": name, "type": "TEXT"} for name in ("id", "name", "region", *hidden)],
                "orders": _ORDER_COLUMNS,
            }
            ts._hook.get_table_columns_with_comments.side_effect = (
                lambda table, schema=None, columns=columns: columns[table]
            )
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(ts, sql)
            messages.append(exc_info.value.message)

        assert messages[0] == messages[1] == messages[2]

    def test_a_qualifier_that_names_no_source_is_explained(self):
        messages = []
        for name in ("email", "ssn"):
            with pytest.raises(ModelRetry) as exc_info:
                _run_query(
                    _make_column_toolset(),
                    f"SELECT 1 FROM customers c, LATERAL (SELECT count(*) AS {name} FROM orders GROUP BY l.{name}) l",
                )
            messages.append(exc_info.value.message)

        assert "customers.l" in messages[0]
        assert "l does not name a table or subquery the query can read" in messages[0]
        assert messages[0].replace("email", "COLUMN") == messages[1].replace("ssn", "COLUMN")

    @pytest.mark.parametrize(
        ("sql", "entry"),
        [
            ("SELECT email.email FROM customers email", "customers.email"),
            ("SELECT c.email FROM customers c", "customers.email"),
            (
                "WITH k AS (SELECT 1 AS x) SELECT k FROM customers UNION SELECT k.x FROM customers",
                "customers.k",
            ),
        ],
        ids=["alias_named_like_the_column", "table_alias", "cte_of_a_set_operation"],
    )
    def test_a_qualifier_that_names_a_table_gets_no_explanation(self, sql, entry):
        with pytest.raises(ModelRetry) as exc_info:
            _run_query(_make_column_toolset(), sql)

        assert entry in exc_info.value.message
        assert "does not name a table or subquery" not in exc_info.value.message

    def test_a_column_that_resolves_to_no_single_table_is_refused_as_ambiguous(self):
        ts = _make_column_toolset()

        with pytest.raises(ModelRetry) as exc_info:
            _run_query(ts, "SELECT id FROM customers JOIN orders ON customers.id = orders.customer_id")

        assert "cannot be resolved to exactly one table: id" in exc_info.value.message
        assert "output alias" not in exc_info.value.message
        ts._hook.run.assert_not_called()

    @pytest.mark.parametrize(
        ("sql", "denied"),
        [
            ("SELECT email FROM customers", True),
            ("SELECT email FROM public.customers", True),
            ("SELECT id, name FROM customers", False),
        ],
        ids=["bare", "qualified_by_schema", "allowed_columns"],
    )
    def test_default_schema_applies_to_a_bare_restricted_table(self, sql, denied):
        ts = _make_column_toolset(
            schema="public",
            allowed_tables=["customers", "orders"],
            allowed_columns={"customers": ["id", "name", "region"]},
        )

        if denied:
            with pytest.raises(ModelRetry, match="customers.email"):
                _run_query(ts, sql)
            ts._hook.run.assert_not_called()
        else:
            _run_query(ts, sql)
            _assert_executed(ts._hook, sql)

    def test_default_schema_narrows_get_schema_of_a_bare_restricted_table(self):
        ts = _make_column_toolset(schema="public", allowed_tables=["customers", "orders"])

        data = json.loads(_call(ts, "get_schema", {"table_name": "customers"}))

        assert [c["name"] for c in data["columns"]] == ["id", "name", "region"]
        ts._hook.get_table_columns_with_comments.assert_called_with("customers", schema="public")

    def test_empty_column_list_is_count_only(self):
        ts = _make_column_toolset(allowed_columns={"customers": []})

        assert "rows" in json.loads(_run_query(ts, "SELECT count(*) FROM customers"))
        with pytest.raises(ModelRetry, match="customers.id"):
            _run_query(ts, "SELECT id FROM customers")

    def test_describe_on_restricted_table_is_refused(self):
        ts = _make_column_toolset()
        ts._hook.dialect_name = None

        with pytest.raises(ModelRetry, match="a Describe statement on customers"):
            _run_query(ts, "DESCRIBE customers")
        ts._hook.run.assert_not_called()

    def test_describe_on_unrestricted_table_runs(self):
        ts = _make_column_toolset()
        ts._hook.dialect_name = None

        assert "rows" in json.loads(_run_query(ts, "DESCRIBE orders"))
        _assert_executed(ts._hook, "DESCRIBE orders")

    @pytest.mark.parametrize(
        ("sql", "reason"),
        [
            ("UPDATE customers SET name = email", ""),
            ("DELETE FROM customers WHERE email LIKE 'a%'", ""),
            ("INSERT INTO orders (email) SELECT email FROM customers", ""),
            (
                "WITH d AS (DELETE FROM customers WHERE email LIKE 'a%' RETURNING id) SELECT id FROM d",
                "a Delete statement on customers",
            ),
        ],
        ids=["update_set", "delete_where", "insert_select", "delete_in_cte"],
    )
    def test_writes_reading_denied_column_are_refused(self, sql, reason):
        ts = _make_column_toolset(allow_writes=True)

        with pytest.raises(ModelRetry, match=f"cannot be checked against allowed_columns.*{reason}"):
            _run_query(ts, sql)
        ts._hook.run.assert_not_called()

    def test_write_on_unrestricted_table_runs(self):
        ts = _make_column_toolset(allow_writes=True)

        _run_query(ts, "DELETE FROM orders WHERE email IS NULL")

        _assert_executed(ts._hook, "DELETE FROM orders WHERE email IS NULL")

    def test_no_introspection_without_restricted_table(self):
        ts = _make_column_toolset()

        _run_query(ts, "SELECT email FROM orders")

        ts._hook.get_table_columns_with_comments.assert_not_called()
        ts._hook.inspector.get_table_names.assert_not_called()

    def test_introspection_is_cached(self):
        ts = _make_column_toolset()

        _run_query(ts, "SELECT id FROM customers")
        _run_query(ts, "SELECT name FROM customers")

        assert ts._hook.get_table_columns_with_comments.call_args_list == [call("customers", schema=None)]
        ts._hook.inspector.get_table_names.assert_called_once()

    def test_copy_does_not_share_the_column_cache(self):
        ts = _make_column_toolset()
        rendered = copy.copy(ts)

        _run_query(rendered, "SELECT id FROM customers")

        assert rendered._table_column_names
        assert ts._table_column_names == {}

    def test_column_cache_is_keyed_by_connection(self):
        ts = _make_column_toolset()
        _run_query(ts, "SELECT id FROM customers")
        rendered = copy.copy(ts)
        rendered._db_conn_id = "pg_other"

        _run_query(rendered, "SELECT id FROM customers")

        assert ts._hook.get_table_columns_with_comments.call_args_list == [
            call("customers", schema=None),
            call("customers", schema=None),
        ]

    def test_view_in_allowed_tables_is_narrowed(self):
        columns = [
            {"name": "id", "type": "INTEGER"},
            {"name": "label", "type": "VARCHAR"},
            {"name": "secret", "type": "VARCHAR"},
        ]
        ts = _make_column_toolset(allowed_tables=["v_cust"], allowed_columns={"v_cust": ["id", "label"]})
        ts._hook.inspector.get_table_names.return_value = ["customers", "orders"]
        ts._hook.inspector.get_view_names.return_value = ["v_cust"]
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns

        data = json.loads(_call(ts, "get_schema", {"table_name": "v_cust"}))
        _run_query(ts, "SELECT label FROM v_cust")

        assert [c["name"] for c in data["columns"]] == ["id", "label"]
        with pytest.raises(ModelRetry, match="v_cust.secret"):
            _run_query(ts, "SELECT secret FROM v_cust")

    @pytest.mark.parametrize(
        "view_method", ["get_view_names", "get_materialized_view_names"], ids=["view", "materialized_view"]
    )
    def test_view_joined_with_restricted_table_is_found(self, view_method):
        ts = _make_column_toolset(allowed_tables=["customers", "v_cust"])
        # Assigned rather than taken from the spec: SQLAlchemy 1.4's Inspector has no materialized views.
        setattr(ts._hook.inspector, view_method, MagicMock(return_value=["v_cust"]))
        columns = {
            "customers": _CUSTOMER_COLUMNS,
            "v_cust": [{"name": "customer_id", "type": "INTEGER"}, {"name": "label", "type": "VARCHAR"}],
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]
        sql = "SELECT customers.id, v_cust.label FROM customers JOIN v_cust ON customers.id = v_cust.customer_id"

        _run_query(ts, sql)

        _assert_executed(ts._hook, sql)

    @pytest.mark.parametrize("schema", [None, "public"])
    def test_materialized_view_in_allowed_tables_is_narrowed(self, schema):
        columns = [
            {"name": "id", "type": "INTEGER"},
            {"name": "label", "type": "VARCHAR"},
            {"name": "secret", "type": "VARCHAR"},
        ]
        ts = _make_column_toolset(
            schema=schema, allowed_tables=["mv_cust"], allowed_columns={"mv_cust": ["id", "label"]}
        )
        ts._hook.inspector.get_materialized_view_names = MagicMock(return_value=["mv_cust"])
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns

        data = json.loads(_call(ts, "get_schema", {"table_name": "mv_cust"}))
        _run_query(ts, "SELECT label FROM mv_cust")

        ts._hook.inspector.get_materialized_view_names.assert_called_with(schema=schema)
        assert [c["name"] for c in data["columns"]] == ["id", "label"]
        with pytest.raises(ModelRetry, match="mv_cust.secret"):
            _run_query(ts, "SELECT secret FROM mv_cust")

    @pytest.mark.parametrize(
        "lacks_method",
        [True, False],
        ids=["sqlalchemy_1_4_has_no_method", "dialect_not_implemented"],
    )
    def test_inspector_without_materialized_views_still_finds_views(self, lacks_method):
        ts = _make_column_toolset(allowed_tables=["v_cust"], allowed_columns={"v_cust": ["id"]})
        ts._hook.inspector.get_view_names.return_value = ["v_cust"]
        if lacks_method:
            del ts._hook.inspector.get_materialized_view_names
        else:
            ts._hook.inspector.get_materialized_view_names = MagicMock(side_effect=NotImplementedError)
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: [
            {"name": "id", "type": "INTEGER"},
            {"name": "secret", "type": "VARCHAR"},
        ]

        _run_query(ts, "SELECT id FROM v_cust")

        with pytest.raises(ModelRetry, match="v_cust.secret"):
            _run_query(ts, "SELECT secret FROM v_cust")

    def test_list_tables_leaves_out_views_and_materialized_views(self):
        ts = _make_column_toolset(allowed_tables=["customers", "v_cust", "mv_cust"])
        ts._hook.inspector.get_view_names.return_value = ["v_cust"]
        ts._hook.inspector.get_materialized_view_names = MagicMock(return_value=["mv_cust"])

        data = json.loads(_call(ts, "list_tables", {}))

        assert data == ["customers"]

    def test_introspection_connection_lost_raises(self):
        ts = _make_column_toolset()
        ts._hook.get_table_columns_with_comments.side_effect = OperationalError(
            "SELECT 1", {}, sqlite3.OperationalError("disk I/O error"), connection_invalidated=True
        )

        with pytest.raises(SQLToolsetConnectionError, match="disk I/O error"):
            _run_query(ts, "SELECT id FROM customers")
        ts._hook.run.assert_not_called()

    def test_introspection_failure_is_retried(self):
        ts = _make_column_toolset()
        ts._hook.get_table_columns_with_comments.side_effect = RuntimeError("permission denied")

        with pytest.raises(
            ModelRetry, match="Could not read the columns of table customers.*permission denied"
        ):
            _run_query(ts, "SELECT id FROM customers")
        ts._hook.run.assert_not_called()

    def test_restricted_table_missing_from_database_is_refused(self):
        ts = _make_column_toolset()
        ts._hook.inspector.get_table_names.return_value = ["orders"]

        with pytest.raises(ModelRetry, match="Table customers was not found in the database"):
            _run_query(ts, "SELECT id FROM customers")

    def test_check_query_reports_invalid_when_database_unreachable(self):
        ts = _make_column_toolset()
        ts._hook.get_table_columns_with_comments.side_effect = OperationalError(
            "SELECT 1", {}, sqlite3.OperationalError("disk I/O error"), connection_invalidated=True
        )

        result = _run_check(ts, "SELECT id FROM customers")

        assert result["valid"] is False
        assert "disk I/O error" in result["error"]

    def test_get_schema_hides_denied_columns(self):
        ts = _make_column_toolset()

        raw = _call(ts, "get_schema", {"table_name": "customers"})

        assert [c["name"] for c in json.loads(raw)["columns"]] == ["id", "name", "region"]
        assert "email" not in raw
        assert "SENTINEL-EMAIL" not in raw

    def test_get_schema_hides_an_allowed_name_a_case_sensitive_column_spells_differently(self):
        ts = _make_column_toolset(allowed_columns={"customers": ["id", "name", "region", "email"]})
        columns = {
            "customers": [{"name": name} for name in ["id", "name", "Email", "email", "region"]],
            "orders": _ORDER_COLUMNS,
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]

        data = json.loads(_call(ts, "get_schema", {"table_name": "customers"}))

        assert [c["name"] for c in data["columns"]] == ["id", "name", "region"]

    def test_an_allowed_name_with_upper_case_does_not_open_its_lower_case_twin(self):
        ts = _make_column_toolset(allowed_columns={"customers": ["id", "Email"]})
        columns = {
            "customers": [{"name": name} for name in ["id", "name", "Email", "email", "region"]],
            "orders": _ORDER_COLUMNS,
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]

        result = _run_check(ts, "SELECT email FROM customers")

        assert result["valid"] is False
        assert "customers.email" in result["error"]

    def test_an_allowed_name_a_case_sensitive_column_spells_differently_is_refused_in_a_subquery(self):
        ts = _make_column_toolset(allowed_columns={"customers": ["id", "Email"]})
        columns = {
            "customers": [{"name": name} for name in ["id", "name", "Email", "email", "region"]],
            "orders": _ORDER_COLUMNS,
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]

        result = _run_check(ts, "SELECT o.id, (SELECT max(email) FROM customers) FROM orders o")

        assert result["valid"] is False
        assert "customers.email" in result["error"]

    def test_get_schema_hides_a_case_sensitive_column_even_when_it_is_allowed(self):
        ts = _make_column_toolset(allowed_columns={"customers": ["id", "CustomerId"]})
        columns = {
            "customers": [{"name": name} for name in ["id", "CustomerId"]],
            "orders": _ORDER_COLUMNS,
        }
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns[table]

        data = json.loads(_call(ts, "get_schema", {"table_name": "customers"}))

        assert [c["name"] for c in data["columns"]] == ["id"]

    def test_get_schema_leaves_unrestricted_tables_whole(self):
        ts = _make_column_toolset()

        data = json.loads(_call(ts, "get_schema", {"table_name": "orders"}))

        assert [c["name"] for c in data["columns"]] == ["id", "customer_id", "amount", "email"]

    def test_get_schema_wide_summary_hides_denied_columns(self):
        columns = [
            {"name": "id", "type": "INTEGER"},
            {"name": "name", "type": "VARCHAR"},
            {"name": "email", "type": "CITEXT"},
            {"name": "region", "type": "VARCHAR"},
        ]
        ts = _make_column_toolset(max_columns=2)
        ts._hook.get_table_columns_with_comments.side_effect = lambda table, schema=None: columns

        raw = _call(ts, "get_schema", {"table_name": "customers"})
        data = json.loads(raw)

        assert data["truncated"] is True
        assert data["column_count"] == 3
        assert "CITEXT" not in data["type_histogram"]
        assert "email" not in [c["name"] for c in data["sample_columns"]]
        assert "email" not in raw

    def test_get_schema_name_contains_counts_only_allowed(self):
        ts = _make_column_toolset()

        data = json.loads(_call(ts, "get_schema", {"table_name": "customers", "name_contains": "mail"}))

        assert data["column_count"] == 0
        assert data["total_columns"] == 3
        assert "No columns match" in data["hint"]

    def test_search_tables_never_returns_column_comments(self):
        """Guards an invariant rather than new behaviour: search reads table comments only."""
        ts = _make_column_toolset(search_backend=_FakeSearchBackend([("customers", "the customers")]))

        raw = _call(ts, "search_tables", {"query": "customers"})

        assert json.loads(raw) == {"tables": [{"name": "customers", "comment": "the customers"}]}
        assert "SENTINEL-EMAIL" not in raw
        ts._hook.get_table_columns_with_comments.assert_not_called()
