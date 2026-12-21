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
"""Tests for the MySQL downgrade of the try_id migration."""

from __future__ import annotations

from importlib import import_module
from unittest import mock

from sqlalchemy.dialects.mysql.pymysql import MySQLDialect_pymysql

_migration = import_module("airflow.migrations.versions.0060_3_0_0_add_try_id_to_ti_and_tih")


@mock.patch.object(_migration, "op", autospec=True)
def test_mysql_downgrade_submits_one_statement_per_execute(op):
    """PyMySQL does not enable CLIENT.MULTI_STATEMENTS, so it rejects a script of several statements."""
    connection = op.get_bind.return_value
    connection.dialect = MySQLDialect_pymysql()
    connection.execute.return_value.scalar.return_value = 4

    _migration.downgrade()

    statements = [" ".join(str(call.args[0]).split()) for call in op.execute.call_args_list]
    assert statements == [
        "SET @row_number = 0",
        "UPDATE task_instance_history SET id = (@row_number := @row_number + 1) ORDER BY try_id",
        "ALTER TABLE task_instance_history MODIFY COLUMN id INTEGER NOT NULL AUTO_INCREMENT, AUTO_INCREMENT = 4",
    ]
