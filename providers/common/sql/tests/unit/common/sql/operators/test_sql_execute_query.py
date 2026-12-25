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

import sys
from typing import Any
from unittest import mock

import pytest

try:
    import sqlglot

    from airflow.providers.common.sql.sql_validation import SQLValidationError
except ImportError:
    sqlglot = None  # type: ignore[assignment]

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

needs_sqlglot = pytest.mark.skipif(sqlglot is None, reason="sqlglot is not installed")


def _make_mock_hook(
    dialect_name: Any = "postgres",
    conn_type: str | None = None,
    return_value: Any = None,
) -> mock.MagicMock:
    hook = mock.MagicMock(spec=DbApiHook, descriptions=[])
    hook.dialect_name = dialect_name
    if conn_type is not None:
        hook.conn_type = conn_type
    if return_value is not None:
        hook.run.return_value = return_value
    return hook


class TestSQLExecuteQueryOperatorValidation:
    def test_defaults_disable_validation(self):
        op = SQLExecuteQueryOperator(task_id="test_op", sql="SELECT 1")
        assert op.validate_sql is False
        assert op.dialect is None

    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_default_executes_without_validation(self, mock_get_hook):
        mock_hook = _make_mock_hook(return_value=[("result",)])
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(task_id="test_op", sql="SELECT * FROM table_without_filter")
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_validate_sql_success(self, mock_get_hook):
        mock_hook = _make_mock_hook(return_value=[("result",)])
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT id, name FROM users WHERE id = 1",
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_validate_sql_invalid_syntax_fails_before_hook(self, mock_get_hook):
        mock_hook = _make_mock_hook()
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT TOP 10 * FROM users",
            validate_sql=True,
        )
        with pytest.raises(SQLValidationError, match="SQL syntax error"):
            op.execute(context={})

        mock_hook.run.assert_not_called()

    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_missing_sqlglot_raises_feature_exception(self, mock_get_hook, monkeypatch):
        monkeypatch.setitem(sys.modules, "sqlglot", None)
        monkeypatch.delitem(sys.modules, "airflow.providers.common.sql.sql_validation", raising=False)

        mock_hook = _make_mock_hook(dialect_name=None)
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT 1",
            validate_sql=True,
        )
        with pytest.raises(AirflowOptionalProviderFeatureException, match="sqlglot is required"):
            op.execute(context={})

        mock_hook.run.assert_not_called()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_explicit_dialect_override(self, mock_get_hook):
        mock_hook = _make_mock_hook(return_value=[("result",)])
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT TOP 5 * FROM my_table WHERE id = 1",
            dialect="mssql",
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_conn_type_takes_precedence_over_dialect_name(self, mock_get_hook):
        mock_hook = _make_mock_hook(
            dialect_name="postgresql",
            conn_type="redshift",
            return_value=[("result",)],
        )
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT TOP 5 * FROM users",
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_unrecognized_conn_type_falls_back_to_dialect_name(self, mock_get_hook):
        mock_hook = _make_mock_hook(
            dialect_name="mssql",
            conn_type="odbc",
            return_value=[("result",)],
        )
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT TOP 5 * FROM users",
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_unrecognized_conn_type_and_broken_dialect_name_falls_back_to_generic(self, mock_get_hook):
        mock_hook = _make_mock_hook(
            conn_type="odbc",
            return_value=[("result",)],
        )
        type(mock_hook).dialect_name = mock.PropertyMock(side_effect=RuntimeError("no uri"))
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT 1",
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_conn_type_skips_failing_dialect_name(self, mock_get_hook):
        mock_hook = _make_mock_hook(
            conn_type="google_cloud_platform",
            return_value=[("result",)],
        )
        mock_dialect_name = mock.PropertyMock(side_effect=RuntimeError("no connection"))
        type(mock_hook).dialect_name = mock_dialect_name
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT * FROM `my_project.dataset.table` WHERE _PARTITIONDATE = DATE '2026-11-01'",
            validate_sql=True,
        )
        op.execute(context={})

        mock_dialect_name.assert_not_called()
        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_get_db_hook_error_propagates(self, mock_get_hook):
        mock_get_hook.side_effect = RuntimeError("missing connection")

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT * FROM `main`.`s`.`t`",
            validate_sql=True,
        )
        with pytest.raises(RuntimeError, match="missing connection"):
            op.execute(context={})

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_validate_sql_allows_escaped_percent_with_parameters(self, mock_get_hook):
        mock_hook = _make_mock_hook(dialect_name="postgresql", return_value=[(10, 1)])
        mock_get_hook.return_value = mock_hook

        op = SQLExecuteQueryOperator(
            task_id="test_op",
            sql="SELECT %s::int, 10 %% 3",
            parameters=(10,),
            validate_sql=True,
        )
        op.execute(context={})

        mock_hook.run.assert_called_once()

    @needs_sqlglot
    @mock.patch.object(SQLExecuteQueryOperator, "get_db_hook", autospec=True)
    def test_sql_task_decorator_validate_sql_rejects_invalid_syntax(self, mock_get_hook):
        from airflow.providers.common.sql.decorators.sql import sql_task

        mock_hook = _make_mock_hook()
        mock_get_hook.return_value = mock_hook

        @sql_task(validate_sql=True)
        def invalid_query():
            return "SELECT TOP 10 * FROM users"

        op = invalid_query().operator
        with pytest.raises(SQLValidationError, match="SQL syntax error"):
            op.execute(context={})

        mock_hook.run.assert_not_called()
