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

#
from __future__ import annotations

import inspect
import logging
import sqlite3
from contextlib import asynccontextmanager, closing
from unittest.mock import MagicMock, PropertyMock, create_autospec, patch

import pandas as pd
import polars as pl
import pytest
from sqlalchemy import event
from sqlalchemy.engine import Inspector

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import Connection
from airflow.providers.common.sql.dialects.dialect import Dialect
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.common.sql.hooks.sql import DbApiHook, apply_database_override, resolve_dialects

from tests_common.test_utils.common_sql import mock_db_hook
from tests_common.test_utils.providers import get_provider_min_airflow_version

TASK_ID = "sql-operator"
HOST = "host"
DEFAULT_CONN_ID = "sqlite_default"
PASSWORD = "password"


class DBApiHookForTests(DbApiHook):
    conn_name_attr = "conn_id"
    get_conn = MagicMock(name="conn")


@pytest.fixture(autouse=True)
def create_connection(create_connection_without_db):
    create_connection_without_db(
        Connection(
            conn_id=DEFAULT_CONN_ID,
            conn_type="sqlite",
            host=HOST,
            login=None,
            password=PASSWORD,
            extra=None,
        )
    )


def get_cursor_descriptions(fields: list[str]) -> list[tuple[str]]:
    return [(field,) for field in fields]


class _AsyncCursorSpec:
    """Shape of the async DB-API cursor ``DbApiHook.arun`` talks to (psycopg3-style)."""

    rowcount = -1
    description = None

    async def execute(self, *args, **kwargs): ...

    def fetchall(self): ...


class _AsyncConnectionSpec:
    """Shape of the async DB-API connection ``DbApiHook.arun`` talks to."""

    autocommit = False

    def cursor(self): ...

    async def commit(self): ...

    async def rollback(self): ...


def _make_cursor_mock(rowcount=-1):
    cur = create_autospec(_AsyncCursorSpec, instance=True)
    cur.rowcount = rowcount
    return cur


def _make_connection_mock():
    return create_autospec(_AsyncConnectionSpec, instance=True)


def _async_cursor_cm(cur):
    """Return a ``conn.cursor`` replacement that yields ``cur`` from an async context manager."""

    @asynccontextmanager
    async def _cursor():
        yield cur

    return _cursor


def _make_async_cursor(descriptions_per_call, fetchall_results):
    """Cursor mock whose description advances on each async execute call."""
    cur = _make_cursor_mock(rowcount=2)
    call_idx = 0

    async def _execute(*args, **kwargs):
        nonlocal call_idx
        cur.description = descriptions_per_call[call_idx]
        call_idx += 1

    cur.execute = _execute
    cur.fetchall.side_effect = fetchall_results
    return cur


@pytest.mark.db_test
@pytest.mark.parametrize(
    (
        "return_last",
        "split_statements",
        "sql",
        "cursor_calls",
        "cursor_descriptions",
        "cursor_results",
        "hook_descriptions",
        "hook_results",
    ),
    [
        pytest.param(
            True,
            False,
            "select * from test.test",
            ["select * from test.test"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[1, 2], [11, 12]],
            id="The return_last set and no split statements set on single query in string",
        ),
        pytest.param(
            False,
            False,
            "select * from test.test;",
            ["select * from test.test;"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[1, 2], [11, 12]],
            id="The return_last not set and no split statements set on single query in string",
        ),
        pytest.param(
            True,
            True,
            "select * from test.test;",
            ["select * from test.test;"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[1, 2], [11, 12]],
            id="The return_last set and split statements set on single query in string",
        ),
        pytest.param(
            False,
            True,
            "select * from test.test;",
            ["select * from test.test;"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[[1, 2], [11, 12]]],
            id="The return_last not set and split statements set on single query in string",
        ),
        pytest.param(
            True,
            True,
            "select * from test.test;select * from test.test2;",
            ["select * from test.test;", "select * from test.test2;"],
            [["id", "value"], ["id2", "value2"]],
            ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
            [[("id2",), ("value2",)]],
            [[3, 4], [13, 14]],
            id="The return_last set and split statements set on multiple queries in string",
        ),  # Failing
        pytest.param(
            False,
            True,
            "select * from test.test;select * from test.test2;",
            ["select * from test.test;", "select * from test.test2;"],
            [["id", "value"], ["id2", "value2"]],
            ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
            [[("id",), ("value",)], [("id2",), ("value2",)]],
            [[[1, 2], [11, 12]], [[3, 4], [13, 14]]],
            id="The return_last not set and split statements set on multiple queries in string",
        ),
        pytest.param(
            True,
            True,
            ["select * from test.test;"],
            ["select * from test.test"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[[1, 2], [11, 12]]],
            id="The return_last set on single query in list",
        ),
        pytest.param(
            False,
            True,
            ["select * from test.test;"],
            ["select * from test.test"],
            [["id", "value"]],
            ([[1, 2], [11, 12]],),
            [[("id",), ("value",)]],
            [[[1, 2], [11, 12]]],
            id="The return_last not set on single query in list",
        ),
        pytest.param(
            True,
            True,
            "select * from test.test;select * from test.test2;",
            ["select * from test.test", "select * from test.test2"],
            [["id", "value"], ["id2", "value2"]],
            ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
            [[("id2",), ("value2",)]],
            [[3, 4], [13, 14]],
            id="The return_last set on multiple queries in list",
        ),
        pytest.param(
            False,
            True,
            "select * from test.test;select * from test.test2;",
            ["select * from test.test", "select * from test.test2"],
            [["id", "value"], ["id2", "value2"]],
            ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
            [[("id",), ("value",)], [("id2",), ("value2",)]],
            [[[1, 2], [11, 12]], [[3, 4], [13, 14]]],
            id="The return_last not set on multiple queries not set",
        ),
    ],
)
def test_query(
    return_last,
    split_statements,
    sql,
    cursor_calls,
    cursor_descriptions,
    cursor_results,
    hook_descriptions,
    hook_results,
):
    modified_descriptions = [
        get_cursor_descriptions(cursor_description) for cursor_description in cursor_descriptions
    ]
    dbapi_hook = DBApiHookForTests()
    dbapi_hook.get_conn.return_value.cursor.return_value.rowcount = 2
    dbapi_hook.get_conn.return_value.cursor.return_value._description_index = 0

    def mock_execute(*args, **kwargs):
        # the run method accesses description property directly, and we need to modify it after
        # every execute, to make sure that different descriptions are returned. I could not find easier
        # method with mocking
        dbapi_hook.get_conn.return_value.cursor.return_value.description = modified_descriptions[
            dbapi_hook.get_conn.return_value.cursor.return_value._description_index
        ]
        dbapi_hook.get_conn.return_value.cursor.return_value._description_index += 1

    dbapi_hook.get_conn.return_value.cursor.return_value.execute = mock_execute
    dbapi_hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = cursor_results
    results = dbapi_hook.run(
        sql=sql, handler=fetch_all_handler, return_last=return_last, split_statements=split_statements
    )

    assert dbapi_hook.descriptions == hook_descriptions
    assert dbapi_hook.last_description == hook_descriptions[-1]
    assert results == hook_results

    dbapi_hook.get_conn.return_value.cursor.return_value.close.assert_called()


class TestDbApiHook:
    def setup_method(self, **kwargs):
        logging.root.disabled = True

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "empty_statement",
        [
            pytest.param([], id="Empty list"),
            pytest.param("", id="Empty string"),
            pytest.param("\n", id="Only EOL"),
        ],
    )
    def test_no_query(self, empty_statement):
        dbapi_hook = mock_db_hook(DbApiHook)
        with pytest.raises(ValueError, match="List of SQL statements is empty"):
            dbapi_hook.run(sql=empty_statement)

    @pytest.mark.db_test
    def test_placeholder_config_from_extra(self):
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"extra": {"placeholder": "?"}})
        assert dbapi_hook.placeholder == "?"

    @pytest.mark.db_test
    def test_placeholder_config_from_extra_when_not_in_default_sql_placeholders(self, caplog):
        with caplog.at_level(logging.WARNING, logger="airflow.providers.common.sql.hooks.test_sql"):
            dbapi_hook = mock_db_hook(DbApiHook, conn_params={"extra": {"placeholder": "!"}})
            assert dbapi_hook.placeholder == "%s"
            assert (
                "Placeholder '!' defined in Connection 'default_conn_id' is not listed in 'DEFAULT_SQL_PLACEHOLDERS' "
                f"and got ignored. Falling back to the default placeholder '{DbApiHook._placeholder}'."
                in caplog.text
            )

    @pytest.mark.db_test
    def test_placeholder_multiple_times_and_make_sure_connection_is_only_invoked_once(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        for _ in range(10):
            assert dbapi_hook.placeholder == "%s"
        assert dbapi_hook.connection_invocations == 1

    @pytest.mark.db_test
    def test_escape_column_names(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        assert not dbapi_hook.escape_column_names

    @pytest.mark.db_test
    def test_dialect_name(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        assert dbapi_hook.dialect_name == "default"

    @pytest.mark.db_test
    def test_dialect(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        assert isinstance(dbapi_hook.dialect, Dialect)

    @pytest.mark.db_test
    def test_when_provider_min_airflow_version_is_3_0_or_higher_remove_obsolete_code(self):
        """
        Once this test starts failing due to the fact that the minimum Airflow version is now 3.0.0 or higher
        for this provider, you should remove the obsolete code in the get_dialects method of the DbApiHook
        and remove this test.  This test was added to make sure to not forget to remove the fallback code
        for backward compatibility with Airflow 2.8.x which isn't need anymore once this provider depends on
        Airflow 3.0.0 or higher.
        """
        min_airflow_version = get_provider_min_airflow_version("apache-airflow-providers-common-sql")

        # Check if the current Airflow version is 3.0.0 or higher
        if min_airflow_version[0] >= 3:
            method_source = inspect.getsource(resolve_dialects)
            raise AirflowProviderDeprecationWarning(
                f"Check TODO's to remove obsolete code in resolve_dialects method:\n\r\n\r\t\t\t{method_source}"
            )

    @pytest.mark.db_test
    def test_uri(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        assert dbapi_hook.get_uri() == "//login:password@host:1234/schema"

    @pytest.mark.db_test
    def test_uri_with_schema(self):
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"schema": "other_schema"})
        assert dbapi_hook.get_uri() == "//login:password@host:1234/other_schema"

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("df_type", "expected_type"),
        [
            ("test_default_df_type", pd.DataFrame),
            ("pandas", pd.DataFrame),
            ("polars", pl.DataFrame),
        ],
    )
    def test_get_df_with_df_type(db, df_type, expected_type):
        dbapi_hook = mock_db_hook(DbApiHook)
        if df_type == "test_default_df_type":
            df = dbapi_hook.get_df("SQL")
            assert isinstance(df, pd.DataFrame)
        else:
            df = dbapi_hook.get_df("SQL", df_type=df_type)
            assert isinstance(df, expected_type)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_aget_conn_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement aget_conn"):
            await hook.aget_conn()

    @pytest.mark.db_test
    def test_async_capability_flags_false_by_default(self):
        hook = mock_db_hook(DbApiHook)
        assert hook.supports_async_execution is False
        assert hook.supports_readonly_execution is False

    @pytest.mark.db_test
    def test_async_capability_flags_are_declared_by_the_hook(self):
        class AsyncDbApiHook(DbApiHook):
            supports_async_execution = True
            supports_readonly_execution = True

        hook = mock_db_hook(AsyncDbApiHook)
        assert hook.supports_async_execution is True
        assert hook.supports_readonly_execution is True

    @pytest.mark.db_test
    def test_overriding_aget_conn_does_not_enable_async_execution(self):
        class AsyncDbApiHook(DbApiHook):
            async def aget_conn(self):
                return _make_connection_mock()

        hook = mock_db_hook(AsyncDbApiHook)
        assert hook.supports_async_execution is False

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_acreate_connection_yields_conn(self):
        hook = mock_db_hook(DbApiHook)
        mock_conn = _make_connection_mock()
        with (
            patch.object(hook, "aget_conn", autospec=True, return_value=mock_conn),
            patch.object(hook, "_aclose_conn", autospec=True),
        ):
            async with hook._acreate_autocommit_connection() as conn:
                assert conn is mock_conn

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_aclose_conn_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement _aclose_conn"):
            await hook._aclose_conn(_make_connection_mock())

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_aset_autocommit_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement _aset_autocommit"):
            await hook._aset_autocommit(_make_connection_mock(), True)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_aget_autocommit_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement _aget_autocommit"):
            await hook._aget_autocommit(_make_connection_mock())

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_acommit_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement _acommit"):
            await hook._acommit(_make_connection_mock())

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arollback_not_implemented_by_default(self):
        hook = mock_db_hook(DbApiHook)
        with pytest.raises(NotImplementedError, match="does not implement _arollback"):
            await hook._arollback(_make_connection_mock())

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_aget_db_log_messages_logs_debug_by_default(self):
        hook = mock_db_hook(DbApiHook)
        mock_log = create_autospec(logging.Logger, instance=True)
        with patch.object(hook, "_log", mock_log):
            await hook._aget_db_log_messages(_make_connection_mock())
        mock_log.debug.assert_called_once_with(
            "%s does not implement _aget_db_log_messages; skipping database message logging.",
            type(hook).__name__,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize("supports_autocommit", [True, False])
    async def test_acreate_connection_sets_autocommit_only_when_supported(self, supports_autocommit):
        hook = mock_db_hook(DbApiHook)
        hook.supports_autocommit = supports_autocommit
        mock_conn = _make_connection_mock()
        with (
            patch.object(hook, "aget_conn", autospec=True, return_value=mock_conn),
            patch.object(hook, "_aset_autocommit", autospec=True) as mock_set,
            patch.object(hook, "_aclose_conn", autospec=True),
        ):
            async with hook._acreate_autocommit_connection(autocommit=True):
                pass
        if supports_autocommit:
            mock_set.assert_awaited_once_with(mock_conn, True)
        else:
            mock_set.assert_not_awaited()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_acreate_connection_closes_on_error(self):
        hook = mock_db_hook(DbApiHook)
        mock_conn = _make_connection_mock()
        with (
            patch.object(hook, "aget_conn", autospec=True, return_value=mock_conn),
            patch.object(hook, "_aclose_conn", autospec=True) as mock_close,
        ):
            with pytest.raises(RuntimeError, match="boom"):
                async with hook._acreate_autocommit_connection():
                    raise RuntimeError("boom")
        mock_close.assert_awaited_once_with(mock_conn)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_command_no_params(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=0)
        await hook._arun_command(cur, "SELECT 1", None)
        cur.execute.assert_awaited_once_with("SELECT 1")

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_command_with_params(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=3)
        await hook._arun_command(cur, "SELECT * FROM t WHERE id=%s", (42,))
        cur.execute.assert_awaited_once_with("SELECT * FROM t WHERE id=%s", (42,))

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_command_logs_rowcount(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=5)
        mock_log = create_autospec(logging.Logger, instance=True)
        with patch.object(hook, "_log", mock_log):
            await hook._arun_command(cur, "DELETE FROM t", None)
        mock_log.info.assert_any_call("Rows affected: %s", 5)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_command_skips_rowcount_when_negative(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=-1)
        mock_log = create_autospec(logging.Logger, instance=True)
        with patch.object(hook, "_log", mock_log):
            await hook._arun_command(cur, "SELECT 1", None)
        assert not any(call.args[0] == "Rows affected: %s" for call in mock_log.info.call_args_list)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize("empty_sql", [[], "", "\n"])
    async def test_arun_empty_sql_raises(self, empty_sql):
        hook = mock_db_hook(DbApiHook)
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(_make_cursor_mock())

        with patch.object(hook, "_acreate_autocommit_connection", _conn_cm):
            with pytest.raises(ValueError, match="List of SQL statements is empty"):
                await hook.arun(sql=empty_sql)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_no_handler_returns_none(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=0)
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(cur)

        with (
            patch.object(hook, "_acreate_autocommit_connection", _conn_cm),
            patch.object(hook, "_aget_autocommit", autospec=True, return_value=False),
            patch.object(hook, "_acommit", autospec=True),
        ):
            assert await hook.arun(sql="INSERT INTO t VALUES (1)") is None

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        (
            "return_last",
            "split_statements",
            "sql",
            "cursor_descriptions",
            "cursor_results",
            "hook_descriptions",
            "hook_results",
        ),
        [
            pytest.param(
                True,
                False,
                "select * from test.test",
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[1, 2], [11, 12]],
                id="The return_last set and no split statements set on single query in string",
            ),
            pytest.param(
                False,
                False,
                "select * from test.test;",
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[1, 2], [11, 12]],
                id="The return_last not set and no split statements set on single query in string",
            ),
            pytest.param(
                True,
                True,
                "select * from test.test;",
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[1, 2], [11, 12]],
                id="The return_last set and split statements set on single query in string",
            ),
            pytest.param(
                False,
                True,
                "select * from test.test;",
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[[1, 2], [11, 12]]],
                id="The return_last not set and split statements set on single query in string",
            ),
            pytest.param(
                True,
                True,
                "select * from test.test;select * from test.test2;",
                [["id", "value"], ["id2", "value2"]],
                ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
                [[("id2",), ("value2",)]],
                [[3, 4], [13, 14]],
                id="The return_last set and split statements set on multiple queries in string",
            ),
            pytest.param(
                False,
                True,
                "select * from test.test;select * from test.test2;",
                [["id", "value"], ["id2", "value2"]],
                ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
                [[("id",), ("value",)], [("id2",), ("value2",)]],
                [[[1, 2], [11, 12]], [[3, 4], [13, 14]]],
                id="The return_last not set and split statements set on multiple queries in string",
            ),
            pytest.param(
                True,
                True,
                ["select * from test.test;"],
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[[1, 2], [11, 12]]],
                id="The return_last set on single query in list",
            ),
            pytest.param(
                False,
                True,
                ["select * from test.test;"],
                [["id", "value"]],
                ([[1, 2], [11, 12]],),
                [[("id",), ("value",)]],
                [[[1, 2], [11, 12]]],
                id="The return_last not set on single query in list",
            ),
            pytest.param(
                True,
                True,
                "select * from test.test;select * from test.test2;",
                [["id", "value"], ["id2", "value2"]],
                ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
                [[("id2",), ("value2",)]],
                [[3, 4], [13, 14]],
                id="The return_last set on multiple queries in list",
            ),
            pytest.param(
                False,
                True,
                "select * from test.test;select * from test.test2;",
                [["id", "value"], ["id2", "value2"]],
                ([[1, 2], [11, 12]], [[3, 4], [13, 14]]),
                [[("id",), ("value",)], [("id2",), ("value2",)]],
                [[[1, 2], [11, 12]], [[3, 4], [13, 14]]],
                id="The return_last not set on multiple queries not set",
            ),
        ],
    )
    async def test_arun_query(
        self,
        return_last,
        split_statements,
        sql,
        cursor_descriptions,
        cursor_results,
        hook_descriptions,
        hook_results,
    ):
        modified = [get_cursor_descriptions(d) for d in cursor_descriptions]
        cur = _make_async_cursor(modified, cursor_results)
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False
        hook = mock_db_hook(DbApiHook)

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(cur)

        with (
            patch.object(hook, "_acreate_autocommit_connection", _conn_cm),
            patch.object(hook, "_aget_autocommit", autospec=True, return_value=False),
            patch.object(hook, "_acommit", autospec=True),
        ):
            results = await hook.arun(
                sql=sql,
                handler=fetch_all_handler,
                return_last=return_last,
                split_statements=split_statements,
            )

        assert hook.descriptions == hook_descriptions
        assert hook.last_description == hook_descriptions[-1]
        assert results == hook_results

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_commits_on_success(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock(rowcount=0)
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(cur)

        with (
            patch.object(hook, "_acreate_autocommit_connection", _conn_cm),
            patch.object(hook, "_aget_autocommit", autospec=True, return_value=False),
            patch.object(hook, "_acommit", autospec=True) as mock_commit,
        ):
            await hook.arun(sql="INSERT INTO t VALUES (1)")

        mock_commit.assert_awaited_once_with(mock_conn)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_rollback_on_exception(self):
        hook = mock_db_hook(DbApiHook)
        cur = _make_cursor_mock()
        cur.execute.side_effect = RuntimeError("DB error")
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(cur)

        with (
            patch.object(hook, "_acreate_autocommit_connection", _conn_cm),
            patch.object(hook, "_aget_autocommit", autospec=True, return_value=False),
            patch.object(hook, "_acommit", autospec=True) as mock_commit,
            patch.object(hook, "_arollback", autospec=True) as mock_rollback,
        ):
            with pytest.raises(RuntimeError, match="DB error"):
                await hook.arun(sql="SELECT fail")

        mock_rollback.assert_awaited_once_with(mock_conn)
        mock_commit.assert_not_awaited()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    async def test_arun_awaits_async_handler(self):
        hook = mock_db_hook(DbApiHook)
        rows = [(1, "a"), (2, "b")]
        cur = _make_cursor_mock(rowcount=2)
        cur.description = [("id",), ("name",)]
        mock_conn = _make_connection_mock()
        mock_conn.autocommit = False

        async def async_handler(cursor):
            return rows

        @asynccontextmanager
        async def _conn_cm(autocommit=False):
            yield mock_conn

        mock_conn.cursor = _async_cursor_cm(cur)

        with (
            patch.object(hook, "_acreate_autocommit_connection", _conn_cm),
            patch.object(hook, "_aget_autocommit", autospec=True, return_value=False),
            patch.object(hook, "_acommit", autospec=True),
        ):
            result = await hook.arun(sql="SELECT 1", handler=async_handler)

        assert result == rows


class TestDbApiHookGetSqlalchemyEngine:
    """SQLAlchemy resolves a bare ``postgresql`` scheme to the psycopg2 DB-API by default, which
    may not be installed now that it's an optional extra of apache-airflow-providers-postgres."""

    @pytest.mark.db_test
    @patch("airflow.providers.common.sql.hooks.sql._is_sqlalchemy_2", return_value=True)
    @patch("airflow.providers.common.sql.hooks.sql.find_spec")
    @patch("airflow.providers.common.sql.hooks.sql.create_engine")
    def test_falls_back_to_psycopg_when_psycopg2_import_fails(
        self, mock_create_engine, mock_find_spec, mock_is_sqlalchemy_2, caplog
    ):
        mock_find_spec.return_value = object()
        mock_create_engine.side_effect = [ModuleNotFoundError("No module named 'psycopg2'"), MagicMock()]
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"conn_type": "postgresql"})

        dbapi_hook.get_sqlalchemy_engine()

        assert mock_create_engine.call_count == 2
        retried_url = mock_create_engine.call_args.kwargs["url"]
        assert retried_url.drivername == "postgresql+psycopg"
        assert (
            "SQLAlchemy could not load a DB-API driver for the bare 'postgresql://' URL; "
            "retrying with psycopg (v3) ('postgresql+psycopg')."
        ) in caplog.text

    @pytest.mark.db_test
    @patch("airflow.providers.common.sql.hooks.sql._is_sqlalchemy_2", return_value=False)
    @patch("airflow.providers.common.sql.hooks.sql.find_spec")
    @patch("airflow.providers.common.sql.hooks.sql.create_engine")
    def test_falls_back_to_psycopg2_when_sqlalchemy_below_2(
        self, mock_create_engine, mock_find_spec, mock_is_sqlalchemy_2, caplog
    ):
        # SQLAlchemy 1.4 (shipped with Airflow 2.11) has no native "postgresql+psycopg" dialect,
        # so even when psycopg (v3) is importable the retry must use psycopg2, not psycopg.
        mock_find_spec.return_value = object()
        mock_create_engine.side_effect = [ModuleNotFoundError("No module named 'psycopg2'"), MagicMock()]
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"conn_type": "postgresql"})

        dbapi_hook.get_sqlalchemy_engine()

        assert mock_create_engine.call_count == 2
        retried_url = mock_create_engine.call_args.kwargs["url"]
        assert retried_url.drivername == "postgresql+psycopg2"
        assert (
            "SQLAlchemy could not load a DB-API driver for the bare 'postgresql://' URL; "
            "retrying with 'postgresql+psycopg2'."
        ) in caplog.text

    @pytest.mark.db_test
    @patch("airflow.providers.common.sql.hooks.sql.find_spec")
    @patch("airflow.providers.common.sql.hooks.sql.create_engine")
    def test_falls_back_to_psycopg2_when_psycopg_unavailable(
        self, mock_create_engine, mock_find_spec, caplog
    ):
        mock_find_spec.side_effect = lambda name: None if name == "psycopg" else object()
        mock_create_engine.side_effect = [ModuleNotFoundError("No module named 'psycopg2'"), MagicMock()]
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"conn_type": "postgresql"})

        dbapi_hook.get_sqlalchemy_engine()

        assert mock_create_engine.call_count == 2
        retried_url = mock_create_engine.call_args.kwargs["url"]
        assert retried_url.drivername == "postgresql+psycopg2"
        assert (
            "SQLAlchemy could not load a DB-API driver for the bare 'postgresql://' URL; "
            "retrying with 'postgresql+psycopg2'."
        ) in caplog.text

    @pytest.mark.db_test
    @patch("airflow.providers.common.sql.hooks.sql.find_spec", return_value=None)
    @patch("airflow.providers.common.sql.hooks.sql.create_engine")
    def test_reraises_when_no_postgres_driver_is_available(self, mock_create_engine, mock_find_spec):
        original_error = ModuleNotFoundError("No module named 'psycopg2'")
        mock_create_engine.side_effect = original_error
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"conn_type": "postgresql"})

        with pytest.raises(ModuleNotFoundError, match="psycopg2"):
            dbapi_hook.get_sqlalchemy_engine()
        mock_create_engine.assert_called_once()

    @pytest.mark.db_test
    @patch("airflow.providers.common.sql.hooks.sql.create_engine")
    def test_does_not_retry_for_non_postgres_schemes(self, mock_create_engine):
        original_error = ModuleNotFoundError("No module named 'some_other_driver'")
        mock_create_engine.side_effect = original_error
        dbapi_hook = mock_db_hook(DbApiHook, conn_params={"conn_type": "mysql"})

        with pytest.raises(ModuleNotFoundError, match="some_other_driver"):
            dbapi_hook.get_sqlalchemy_engine()
        mock_create_engine.assert_called_once()


class TestDbApiHookGetTableSchema:
    @pytest.mark.db_test
    def test_get_table_schema(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        mock_inspector = MagicMock()
        mock_inspector.get_columns.return_value = [
            {"name": "id", "type": "INTEGER", "nullable": True},
            {"name": "name", "type": "VARCHAR(255)", "nullable": False},
        ]
        with patch.object(
            type(dbapi_hook), "inspector", new_callable=PropertyMock, return_value=mock_inspector
        ):
            result = dbapi_hook.get_table_schema("users")

        assert result == [
            {"name": "id", "type": "INTEGER"},
            {"name": "name", "type": "VARCHAR(255)"},
        ]
        mock_inspector.get_columns.assert_called_once_with("users", schema=None)

    @pytest.mark.db_test
    def test_get_table_schema_with_schema(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        mock_inspector = MagicMock()
        mock_inspector.get_columns.return_value = [
            {"name": "col1", "type": "TEXT"},
        ]
        with patch.object(
            type(dbapi_hook), "inspector", new_callable=PropertyMock, return_value=mock_inspector
        ):
            dbapi_hook.get_table_schema("my_table", schema="my_schema")

        mock_inspector.get_columns.assert_called_once_with("my_table", schema="my_schema")


class TestDbApiHookGetTableComments:
    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("inspector_result", "expected"),
        [
            pytest.param({"text": "Customer orders"}, "Customer orders", id="has-comment"),
            pytest.param({"text": None}, None, id="comment-is-none"),
            pytest.param({}, None, id="no-text-key"),
            pytest.param(NotImplementedError(), None, id="dialect-unsupported"),
        ],
    )
    def test_get_table_comment(self, inspector_result, expected):
        dbapi_hook = mock_db_hook(DbApiHook)
        mock_inspector = MagicMock(spec=Inspector)
        if isinstance(inspector_result, Exception):
            mock_inspector.get_table_comment.side_effect = inspector_result
        else:
            mock_inspector.get_table_comment.return_value = inspector_result
        with patch.object(
            type(dbapi_hook), "inspector", new_callable=PropertyMock, return_value=mock_inspector
        ):
            result = dbapi_hook.get_table_comment("orders", schema="sales")

        assert result == expected
        mock_inspector.get_table_comment.assert_called_once_with("orders", schema="sales")

    @pytest.mark.db_test
    def test_get_table_columns_with_comments(self):
        dbapi_hook = mock_db_hook(DbApiHook)
        mock_inspector = MagicMock(spec=Inspector)
        mock_inspector.get_columns.return_value = [
            {"name": "id", "type": "INTEGER", "comment": "Primary key"},
            {"name": "name", "type": "VARCHAR(255)", "comment": None},
            {"name": "note", "type": "TEXT", "comment": ""},
            {"name": "created", "type": "TIMESTAMP"},
        ]
        with patch.object(
            type(dbapi_hook), "inspector", new_callable=PropertyMock, return_value=mock_inspector
        ):
            result = dbapi_hook.get_table_columns_with_comments("users", schema="s")

        assert result == [
            {"name": "id", "type": "INTEGER", "comment": "Primary key"},
            {"name": "name", "type": "VARCHAR(255)"},
            {"name": "note", "type": "TEXT"},
            {"name": "created", "type": "TIMESTAMP"},
        ]
        mock_inspector.get_columns.assert_called_once_with("users", schema="s")

    def test_comment_methods_on_dialect_without_comment_support(self, tmp_path):
        db_path = tmp_path / "plain.db"
        with closing(sqlite3.connect(db_path)) as conn:
            conn.execute("CREATE TABLE users (id INTEGER)")
        hook = DBApiHookForTests(conn_id=DEFAULT_CONN_ID)
        with patch.object(hook, "get_uri", autospec=True, return_value=f"sqlite:///{db_path}"):
            assert hook.get_table_comment("users") is None
            assert hook.get_table_columns_with_comments("users") == [{"name": "id", "type": "INTEGER"}]


def test_inspector_is_cached():
    """inspector should return the same object on repeated access (not create N engines)."""
    hook = DBApiHookForTests(conn_id=DEFAULT_CONN_ID)
    mock_engine = MagicMock()
    with patch.object(hook, "get_sqlalchemy_engine", return_value=mock_engine) as mock_get_engine:
        inspector1 = hook.inspector
        inspector2 = hook.inspector
        assert inspector1 is inspector2
        mock_get_engine.assert_called_once()


def test_inspector_closes_its_dbapi_connections_after_each_inspection(tmp_path):
    """A cached inspector must not hold a pooled DBAPI connection open for the hook's lifetime."""
    db_path = tmp_path / "inspect.db"
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute("CREATE TABLE users (id INTEGER, name TEXT)")
    hook = DBApiHookForTests(conn_id=DEFAULT_CONN_ID)
    opened, closed = [], []
    real_get_sqlalchemy_engine = hook.get_sqlalchemy_engine

    def get_sqlalchemy_engine_with_listeners(engine_kwargs=None):
        engine = real_get_sqlalchemy_engine(engine_kwargs)
        event.listen(engine, "connect", lambda dbapi_conn, _record: opened.append(dbapi_conn))
        event.listen(engine, "close", lambda dbapi_conn, _record: closed.append(dbapi_conn))
        return engine

    with (
        patch.object(hook, "get_uri", autospec=True, return_value=f"sqlite:///{db_path}"),
        patch.object(
            hook, "get_sqlalchemy_engine", autospec=True, side_effect=get_sqlalchemy_engine_with_listeners
        ),
    ):
        columns = hook.get_table_schema("users")
        table_names = hook.inspector.get_table_names()

    assert columns == [{"name": "id", "type": "INTEGER"}, {"name": "name", "type": "TEXT"}]
    assert table_names == ["users"]
    assert opened
    assert closed == opened


@pytest.mark.parametrize(
    ("conn_type", "database", "expected"),
    [
        pytest.param("postgres", "reporting", {"database": "reporting", "schema": "default"}, id="postgres"),
        pytest.param("mysql", "reporting", {"database": "default", "schema": "reporting"}, id="other"),
        pytest.param("postgres", None, {"database": "default", "schema": "default"}, id="none"),
        pytest.param("mysql", "", {"database": "default", "schema": "default"}, id="empty"),
    ],
)
def test_apply_database_override(conn_type, database, expected):
    hook = MagicMock(spec=DbApiHook, conn_type=conn_type, database="default", schema="default")

    apply_database_override(hook, database)

    assert {"database": hook.database, "schema": hook.schema} == expected
