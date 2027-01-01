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
from __future__ import annotations

from unittest.mock import Mock

import pytest

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.databricks.hooks.databricks import DatabricksHook, SQLStatementState
from airflow.providers.databricks.utils.mixins import DatabricksSQLStatementsMixin


class DatabricksSQLStatements(DatabricksSQLStatementsMixin):
    def __init__(self):
        self.databricks_conn_id = "databricks_conn_id"
        self.databricks_retry_limit = 3
        self.databricks_retry_delay = 60
        self.databricks_retry_args = None
        self.polling_period_seconds = 10
        self.statement_id = "statement_id"
        self.task_id = "task_id"
        self.timeout = 60

        # Utilities
        self._hook = Mock(spec=DatabricksHook)
        self.defer = Mock(spec=["__call__"])
        self.log = Mock(spec=["info", "error"])


@pytest.fixture
def databricks_sql_statements():
    return DatabricksSQLStatements()


@pytest.fixture
def terminal_success_state():
    return SQLStatementState("SUCCEEDED")


@pytest.fixture
def terminal_failure_state():
    return SQLStatementState("FAILED", error_code="123", error_message="Query failed")


class TestDatabricksSQLStatementsMixin:
    """
    We'll provide tests for each of the following methods:

    - _handle_execution
    - _handle_deferrable_execution
    - execute_complete
    - on_kill
    """

    def test_handle_execution_success(self, databricks_sql_statements, terminal_success_state):
        # Test an immediate success of the SQL statement
        databricks_sql_statements._hook.get_sql_statement_state.return_value = terminal_success_state
        databricks_sql_statements._handle_execution()

        databricks_sql_statements._hook.cancel_sql_statement.assert_not_called()

    def test_handle_execution_failure(self, databricks_sql_statements, terminal_failure_state):
        # Test an immediate failure of the SQL statement
        databricks_sql_statements._hook.get_sql_statement_state.return_value = terminal_failure_state

        with pytest.raises(AirflowException):
            databricks_sql_statements._handle_execution()

        databricks_sql_statements._hook.cancel_sql_statement.assert_not_called()

    def test_handle_deferrable_execution_running(self, databricks_sql_statements):
        terminal_running_state = SQLStatementState("RUNNING")

        # Test an immediate success of the SQL statement
        databricks_sql_statements._hook.get_sql_statement_state.return_value = terminal_running_state
        databricks_sql_statements._handle_deferrable_execution()

        databricks_sql_statements.defer.assert_called_once()

    def test_handle_deferrable_execution_success(self, databricks_sql_statements, terminal_success_state):
        # Test an immediate success of the SQL statement
        databricks_sql_statements._hook.get_sql_statement_state.return_value = terminal_success_state
        databricks_sql_statements._handle_deferrable_execution()

        databricks_sql_statements.defer.assert_not_called()

    def test_handle_deferrable_execution_failure(self, databricks_sql_statements, terminal_failure_state):
        # Test an immediate failure of the SQL statement
        databricks_sql_statements._hook.get_sql_statement_state.return_value = terminal_failure_state

        with pytest.raises(AirflowException):
            databricks_sql_statements._handle_deferrable_execution()
