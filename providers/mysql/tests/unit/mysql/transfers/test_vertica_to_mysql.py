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

import re
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

try:
    import MySQLdb

    from airflow.providers.mysql.transfers.vertica_to_mysql import VerticaToMySqlOperator
except (ImportError, RuntimeError):
    pytest.skip("MySQL not available", allow_module_level=True)

MODULE = "airflow.providers.mysql.transfers.vertica_to_mysql"
SQL = "SELECT a, b FROM finance.table_1"
ROWS = [(1, "x"), (2, "y z")]


@pytest.fixture
def vertica_hook():
    with mock.patch(f"{MODULE}.VerticaHook", autospec=True) as vertica_hook:
        cursor = vertica_hook.return_value.get_conn.return_value.cursor.return_value
        cursor.description = [SimpleNamespace(name="a"), SimpleNamespace(name="b")]
        cursor.fetchall.return_value = ROWS
        cursor.iterate.return_value = iter(ROWS)
        yield vertica_hook


@pytest.fixture
def vertica_cursor(vertica_hook):
    return vertica_hook.return_value.get_conn.return_value.cursor.return_value


@pytest.fixture
def mysql_hook():
    with mock.patch(f"{MODULE}.MySqlHook", autospec=True) as mysql_hook:
        yield mysql_hook


@pytest.fixture
def steps(vertica_cursor, mysql_hook):
    """Record the order in which the operator reads Vertica and writes MySQL."""
    steps: list[str] = []
    mysql = mysql_hook.return_value
    vertica_cursor.execute.side_effect = lambda sql: steps.append(f"vertica: {sql}")
    mysql.run.side_effect = lambda sql: steps.append(f"mysql: {sql}")
    mysql.insert_rows.side_effect = lambda **kwargs: steps.append("mysql: insert rows")
    load_cursor = mysql.get_conn.return_value.cursor.return_value
    load_cursor.execute.side_effect = lambda sql: steps.append("mysql: load data")
    return steps


def make_operator(**kwargs):
    return VerticaToMySqlOperator(
        task_id="test_task",
        sql=SQL,
        mysql_table="crm.table_2",
        vertica_conn_id="vertica_conn",
        mysql_conn_id="mysql_conn",
        **kwargs,
    )


@pytest.mark.parametrize(
    ("bulk_load", "load_step"),
    [
        pytest.param(False, "mysql: insert rows", id="insert"),
        pytest.param(True, "mysql: load data", id="bulk-load"),
    ],
)
def test_runs_preoperator_after_reading_vertica_and_postoperator_last(steps, bulk_load, load_step):
    make_operator(
        mysql_preoperator="TRUNCATE TABLE crm.table_2",
        mysql_postoperator="ANALYZE TABLE crm.table_2",
        bulk_load=bulk_load,
    ).execute(context={})

    assert steps == [
        f"vertica: {SQL}",
        "mysql: TRUNCATE TABLE crm.table_2",
        load_step,
        "mysql: ANALYZE TABLE crm.table_2",
    ]


@pytest.mark.parametrize("bulk_load", [False, True])
def test_runs_nothing_else_without_pre_and_postoperator(steps, mysql_hook, bulk_load):
    make_operator(bulk_load=bulk_load).execute(context={})

    mysql_hook.return_value.run.assert_not_called()
    assert len(steps) == 2


@pytest.mark.parametrize("bulk_load", [False, True])
def test_uses_the_given_connections(vertica_hook, mysql_hook, bulk_load):
    make_operator(bulk_load=bulk_load).execute(context={})

    vertica_hook.assert_called_once_with(vertica_conn_id="vertica_conn")
    mysql_hook.assert_called_once_with(mysql_conn_id="mysql_conn", local_infile=bulk_load)


def test_inserts_the_selected_rows_with_their_column_names(vertica_cursor, mysql_hook):
    make_operator().execute(context={})

    mysql_hook.return_value.insert_rows.assert_called_once_with(
        table="crm.table_2", rows=ROWS, target_fields=["a", "b"]
    )


def test_bulk_load_loads_a_tab_separated_file_and_commits(vertica_cursor, mysql_hook):
    mysql_conn = mysql_hook.return_value.get_conn.return_value
    load_cursor = mysql_conn.cursor.return_value
    loaded: dict[str, str] = {}

    def read_loaded_file(sql):
        loaded["sql"] = sql
        loaded["content"] = Path(re.search(r"INFILE '([^']+)'", sql).group(1)).read_bytes().decode()

    load_cursor.execute.side_effect = read_loaded_file

    make_operator(bulk_load=True).execute(context={})

    assert re.fullmatch(
        r"LOAD DATA LOCAL INFILE '[^']+' INTO TABLE crm\.table_2 LINES TERMINATED BY '\r\n' \(a, b\)",
        loaded["sql"],
    )
    assert loaded["content"] == "1\tx\r\n2\ty z\r\n"
    mysql_conn.commit.assert_called_once_with()
    mysql_hook.return_value.insert_rows.assert_not_called()


def test_bulk_load_reads_vertica_rows_one_by_one(vertica_cursor, mysql_hook):
    # The bulk path is meant for tables too big for memory: it must stream rows into the file.
    make_operator(bulk_load=True).execute(context={})

    vertica_cursor.iterate.assert_called_once_with()
    vertica_cursor.fetchall.assert_not_called()


@pytest.mark.parametrize("bulk_load", [False, True])
def test_failed_load_raises_and_skips_postoperator(steps, mysql_hook, bulk_load):
    mysql = mysql_hook.return_value
    error = MySQLdb.Error("Table 'crm.table_2' doesn't exist")
    mysql.insert_rows.side_effect = error
    mysql.get_conn.return_value.cursor.return_value.execute.side_effect = error

    with pytest.raises(MySQLdb.Error, match="doesn't exist"):
        make_operator(mysql_postoperator="ANALYZE TABLE crm.table_2", bulk_load=bulk_load).execute(context={})

    assert steps == [f"vertica: {SQL}"]
    mysql.run.assert_not_called()
