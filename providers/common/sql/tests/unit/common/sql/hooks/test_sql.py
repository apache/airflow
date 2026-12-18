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
import re
import sqlite3
from contextlib import closing, suppress
from unittest.mock import MagicMock, PropertyMock, patch

import pandas as pd
import polars as pl
import pytest
from sqlalchemy import event
from sqlalchemy.engine import Inspector

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowTaskTimeout
from airflow.providers.common.sql.dialects.dialect import Dialect
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.common.sql.hooks.sql import DbApiHook, resolve_dialects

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


index = 0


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


CURSOR_SPEC = ["execute", "fetchall", "close", "description", "rowcount"]

VERTICA_CURSOR_CANCEL_MESSAGE = (
    "Cursor.cancel() is deprecated. Call Connection.cancel() to cancel the current database operation."
)


class NotSupportedError(Exception):
    """Stand-in for ``vertica_python.errors.NotSupportedError``, which ``Cursor.cancel()`` always raises."""


class TestDbApiHookCancelQuery:
    @staticmethod
    def _hook_with_cursor(cursor: MagicMock) -> DbApiHook:
        hook = mock_db_hook(DbApiHook)
        hook.get_conn().cursor.return_value = cursor
        return hook

    @staticmethod
    def _cancel_during(hook: DbApiHook, method: MagicMock, error: Exception | None = None) -> list[bool]:
        """
        Record what ``cancel_query`` returns when it is called from inside ``method``.

        ``method`` then raises ``error`` like ``psycopg`` does, or returns normally like ``trino`` does.
        """
        outcome: list[bool] = []

        def cancel(*args, **kwargs):
            outcome.append(hook.cancel_query())
            if error is not None:
                raise error
            return []

        method.side_effect = cancel
        return outcome

    def test_nothing_to_cancel_when_no_statement_is_running(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)

        assert hook.cancel_query() is False

        cursor.cancel.assert_not_called()

    @pytest.mark.parametrize(
        ("cursor_spec", "tracked", "expected"),
        [
            pytest.param([*CURSOR_SPEC, "cancel"], False, False, id="no-statement-tracked"),
            pytest.param([*CURSOR_SPEC, "cancel"], True, True, id="cancel-sent"),
            pytest.param(CURSOR_SPEC, True, False, id="driver-cannot-cancel"),
        ],
    )
    def test_cancel_query_does_not_log(self, cursor_spec, tracked, expected):
        # ``on_kill`` calls it from the ``SIGTERM`` handler, where a log call can wait forever for the lock
        # of the log output held by the log call it interrupted
        cursor = MagicMock(spec=cursor_spec)
        hook = self._hook_with_cursor(cursor)
        if tracked:
            hook._running_cursor = cursor
        with patch.object(type(hook), "log", autospec=True) as log:
            assert hook.cancel_query() is expected

        assert log.method_calls == []

    def test_cancel_through_cursor(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel", "connection"])
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.execute)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run("select pg_sleep(600)")

        assert outcome == [True]
        cursor.cancel.assert_called_once_with()
        cursor.connection.cancel.assert_not_called()
        assert hook._running_cursor is None

    def test_cancel_falls_back_to_connection(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "connection"])
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.execute)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run("select pg_sleep(600)")

        assert outcome == [True]
        cursor.connection.cancel.assert_called_once_with()
        assert hook._running_cursor is None

    def test_cancel_falls_back_to_connection_when_cursor_cancel_raises(self):
        # vertica-python: Cursor.cancel() always raises NotSupportedError, Connection.cancel() works
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel", "connection"])
        cursor.cancel.side_effect = NotSupportedError(VERTICA_CURSOR_CANCEL_MESSAGE)
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.execute)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run("select pg_sleep(600)")

        assert outcome == [True]
        cursor.connection.cancel.assert_called_once_with()

    def test_cancel_raises_cursor_error_when_connection_cannot_cancel(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel", "connection"])
        cursor.cancel.side_effect = NotSupportedError(VERTICA_CURSOR_CANCEL_MESSAGE)
        cursor.connection = MagicMock(spec=["commit", "close"])
        hook = self._hook_with_cursor(cursor)
        hook._running_cursor = cursor

        with pytest.raises(NotSupportedError, match=re.escape(VERTICA_CURSOR_CANCEL_MESSAGE)):
            hook.cancel_query()

    def test_cancel_raises_connection_error_caused_by_cursor_error_when_both_fail(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel", "connection"])
        cursor.cancel.side_effect = NotSupportedError(VERTICA_CURSOR_CANCEL_MESSAGE)
        cursor.connection.cancel.side_effect = ConnectionError("socket closed")
        hook = self._hook_with_cursor(cursor)
        hook._running_cursor = cursor

        with pytest.raises(ConnectionError, match="socket closed") as exc_info:
            hook.cancel_query()

        assert isinstance(exc_info.value.__cause__, NotSupportedError)

    def test_cancel_not_supported_by_driver(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "connection"])
        cursor.connection = MagicMock(spec=["commit", "close"])
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.execute)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run("select pg_sleep(600)")

        assert outcome == [False]

    def test_cancel_while_handler_fetches_results(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.fetchall)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run("select * from big_table", handler=fetch_all_handler)

        assert outcome == [True]
        cursor.cancel.assert_called_once_with()
        assert hook._running_cursor is None

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(None, id="statement-returns"),
            pytest.param(ValueError("canceling statement due to user request"), id="statement-fails"),
        ],
    )
    def test_cancel_when_run_command_is_called_directly(self, error):
        # Hooks with their own ``run`` (e.g. ``DatabricksSqlHook``) only call ``_run_command``
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        outcome = self._cancel_during(hook, cursor.execute, error)

        with pytest.raises(RuntimeError if error is None else ValueError):
            hook._run_command(cursor, "select pg_sleep(600)", None)

        assert outcome == [True]
        assert hook._running_cursor is None
        # The request ended with the cancelled statement, so the hook's next statement runs
        cursor.execute.side_effect = None
        hook._run_command(cursor, "select 1", None)
        cursor.execute.assert_called_with("select 1")

    def test_cancel_before_run_command_only_stops_one_statement(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        hook.cancel_query()

        with pytest.raises(RuntimeError, match="before the SQL statement started"):
            hook._run_command(cursor, "select pg_sleep(600)", None)
        hook._run_command(cursor, "select 1", None)

        cursor.execute.assert_called_once_with("select 1")

    def test_statement_that_returns_normally_after_cancel_stops_the_run(self):
        # ``trino``'s ``Cursor.cancel()`` only stops fetching: ``execute`` returns as if the statement had completed
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        self._cancel_during(hook, cursor.execute)

        with pytest.raises(RuntimeError, match="while the SQL statement was running"):
            hook.run(["insert into t select * from big_table", "insert into log values (1)"])

        cursor.execute.assert_called_once_with("insert into t select * from big_table")
        hook.get_conn().commit.assert_not_called()

    def test_statement_is_not_started_after_cancel_before_run(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        hook.cancel_query()

        with pytest.raises(RuntimeError, match="before the SQL statement started"):
            hook.run("select pg_sleep(600)")

        cursor.execute.assert_not_called()
        hook.get_conn().commit.assert_not_called()

    def test_statement_is_not_started_after_cancel_between_tracking_and_execute(self):
        # ``run`` tracks the cursor before ``_run_command`` logs the statement and executes it. A cancel in
        # between reaches a cursor that has nothing running yet, which does not stop the statement.
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)

        def cancel_while_logging_the_statement(msg, *args, **kwargs):
            if msg.startswith("Running statement"):
                hook.cancel_query()

        with patch.object(type(hook), "log", autospec=True) as log:
            log.info.side_effect = cancel_while_logging_the_statement
            with pytest.raises(RuntimeError, match="before the SQL statement started"):
                hook.run("select pg_sleep(600)")

        cursor.execute.assert_not_called()
        hook.get_conn().commit.assert_not_called()

    def test_next_statement_is_not_started_after_cancel_between_statements(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)

        def cancel_after_statement():
            hook.cancel_query()
            return None

        # ``run`` reads the description of a statement once the statement and its handler are done. The
        # handler does not read it, unlike ``fetch_all_handler``.
        type(cursor).description = PropertyMock(side_effect=cancel_after_statement)

        with pytest.raises(RuntimeError, match="before the SQL statement started"):
            hook.run(
                ["select 1", "select pg_sleep(600)"], handler=lambda cur: cur.fetchall(), return_last=False
            )

        cursor.execute.assert_called_once_with("select 1")

    @pytest.mark.parametrize(
        ("cancelled_method", "error"),
        [
            pytest.param("execute", None, id="statement-returns"),
            pytest.param(
                "execute", ValueError("canceling statement due to user request"), id="statement-fails"
            ),
            pytest.param("commit", None, id="after-the-last-statement"),
        ],
    )
    def test_cancel_does_not_stop_the_next_run(self, cancelled_method, error):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        hook = self._hook_with_cursor(cursor)
        method = cursor.execute if cancelled_method == "execute" else hook.get_conn().commit
        self._cancel_during(hook, method, error)
        with suppress(RuntimeError, ValueError):
            hook.run("select pg_sleep(600)")
        method.side_effect = None

        hook.run("select 1")

        cursor.execute.assert_called_with("select 1")

    def test_running_cursor_is_cleared_when_statement_fails(self):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        cursor.execute.side_effect = RuntimeError("boom")
        hook = self._hook_with_cursor(cursor)
        # A failing statement is not cancelled even when interruptions are
        hook.cancel_on_interrupt = True

        with pytest.raises(RuntimeError, match="boom"):
            hook.run("select 1")

        cursor.cancel.assert_not_called()
        assert hook._running_cursor is None

    @pytest.mark.parametrize("interrupted_method", ["execute", "fetchall"])
    def test_statement_is_cancelled_when_interrupted_by_timeout(self, interrupted_method):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        getattr(cursor, interrupted_method).side_effect = AirflowTaskTimeout()
        hook = self._hook_with_cursor(cursor)
        hook.cancel_on_interrupt = True

        with pytest.raises(AirflowTaskTimeout):
            hook.run("select pg_sleep(600)", handler=fetch_all_handler)

        cursor.cancel.assert_called_once_with()
        assert hook._running_cursor is None

    def test_statement_is_not_cancelled_on_timeout_by_default(self):
        # Callers of ``run`` other than ``SQLExecuteQueryOperator`` keep the statement running unless they opt in
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        cursor.execute.side_effect = AirflowTaskTimeout()
        hook = self._hook_with_cursor(cursor)
        assert hook.cancel_on_interrupt is False

        with pytest.raises(AirflowTaskTimeout):
            hook.run("select pg_sleep(600)")

        cursor.cancel.assert_not_called()
        assert hook._running_cursor is None

    def test_timeout_is_raised_when_cancelling_fails(self, caplog):
        cursor = MagicMock(spec=[*CURSOR_SPEC, "cancel"])
        cursor.execute.side_effect = AirflowTaskTimeout()
        cursor.cancel.side_effect = RuntimeError("connection is closed")
        hook = self._hook_with_cursor(cursor)
        hook.cancel_on_interrupt = True

        with caplog.at_level(logging.ERROR), pytest.raises(AirflowTaskTimeout):
            hook.run("select pg_sleep(600)")

        assert "Failed to cancel the SQL statement interrupted by AirflowTaskTimeout" in caplog.text
        assert hook._running_cursor is None

    @pytest.mark.parametrize(
        ("cursor_spec", "level", "message"),
        [
            pytest.param(
                [*CURSOR_SPEC, "cancel"],
                logging.INFO,
                "Cancelled the SQL statement interrupted by AirflowTaskTimeout",
                id="cancel-sent",
            ),
            pytest.param(
                CURSOR_SPEC,
                logging.WARNING,
                "could not cancel the SQL statement interrupted by AirflowTaskTimeout",
                id="driver-cannot-cancel",
            ),
        ],
    )
    def test_timeout_logs_whether_the_statement_was_cancelled(self, caplog, cursor_spec, level, message):
        cursor = MagicMock(spec=cursor_spec)
        cursor.execute.side_effect = AirflowTaskTimeout()
        hook = self._hook_with_cursor(cursor)
        hook.cancel_on_interrupt = True

        with caplog.at_level(logging.INFO), pytest.raises(AirflowTaskTimeout):
            hook.run("select pg_sleep(600)")

        assert [r.levelno for r in caplog.records if message in r.getMessage()] == [level]
