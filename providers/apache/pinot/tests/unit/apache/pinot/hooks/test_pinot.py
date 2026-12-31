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

import os
import stat
import subprocess
from io import BytesIO
from pathlib import Path
from unittest import mock

import pytest
from pinotdb.db import Connection as PinotConnection, Cursor

from airflow.models import Connection
from airflow.providers.apache.pinot.hooks.pinot import PinotAdminHook, PinotDbApiHook
from airflow.providers.common.compat.sdk import AirflowException


class TestPinotAdminHook:
    def setup_method(self):
        self.conn = conn = Connection(conn_type="pinot_admin", host="host", port=1000, login="", password="")

        class PinotAdminHookTest(PinotAdminHook):
            def get_connection(self, conn_id):
                return conn

        self.db_hook = PinotAdminHookTest()

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_add_schema(self, mock_run_cli):
        params = ["schema_file", False]
        self.db_hook.add_schema(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "AddSchema",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-schemaFile",
                params[0],
            ],
        )

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_add_table(self, mock_run_cli):
        params = ["config_file", False]
        self.db_hook.add_table(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "AddTable",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-filePath",
                params[0],
            ],
        )

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_create_segment(self, mock_run_cli):
        params = {
            "generator_config_file": "a",
            "data_dir": "b",
            "segment_format": "c",
            "out_dir": "d",
            "overwrite": True,
            "table_name": "e",
            "segment_name": "f",
            "time_column_name": "g",
            "schema_file": "h",
            "reader_config_file": "i",
            "enable_star_tree_index": False,
            "star_tree_index_spec_file": "j",
            "hll_size": 9,
            "hll_columns": "k",
            "hll_suffix": "l",
            "num_threads": 8,
            "post_creation_verification": True,
            "retry": 7,
        }

        self.db_hook.create_segment(**params)

        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "CreateSegment",
                "-generatorConfigFile",
                params["generator_config_file"],
                "-dataDir",
                params["data_dir"],
                "-format",
                params["segment_format"],
                "-outDir",
                params["out_dir"],
                "-overwrite",
                params["overwrite"],
                "-tableName",
                params["table_name"],
                "-segmentName",
                params["segment_name"],
                "-timeColumnName",
                params["time_column_name"],
                "-schemaFile",
                params["schema_file"],
                "-readerConfigFile",
                params["reader_config_file"],
                "-starTreeIndexSpecFile",
                params["star_tree_index_spec_file"],
                "-hllSize",
                params["hll_size"],
                "-hllColumns",
                params["hll_columns"],
                "-hllSuffix",
                params["hll_suffix"],
                "-numThreads",
                params["num_threads"],
                "-postCreationVerification",
                params["post_creation_verification"],
                "-retry",
                params["retry"],
            ],
        )

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_upload_segment(self, mock_run_cli):
        params = ["segment_dir", False]
        self.db_hook.upload_segment(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "UploadSegment",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-segmentDir",
                params[0],
            ],
        )

    @mock.patch("subprocess.Popen", autospec=True)
    def test_run_cli_success(self, mock_popen):
        mock_proc = mock_popen.return_value.__enter__.return_value
        mock_proc.returncode = 0
        mock_proc.stdout = BytesIO(b"")

        params = ["foo", "bar", "baz"]
        self.db_hook.run_cli(params)
        params.insert(0, "pinot-admin.sh")
        mock_popen.assert_called_once_with(
            params, stderr=subprocess.STDOUT, stdout=subprocess.PIPE, close_fds=True, env=None
        )

    @mock.patch("subprocess.Popen", autospec=True)
    def test_run_cli_failure_error_message(self, mock_popen):
        msg = b"Exception caught"
        mock_proc = mock_popen.return_value.__enter__.return_value
        mock_proc.returncode = 0
        mock_proc.stdout = BytesIO(msg)
        params = ["foo", "bar", "baz"]
        with pytest.raises(AirflowException):
            self.db_hook.run_cli(params)
        params.insert(0, "pinot-admin.sh")
        mock_popen.assert_called_once_with(
            params, stderr=subprocess.STDOUT, stdout=subprocess.PIPE, close_fds=True, env=None
        )

    @mock.patch("subprocess.Popen", autospec=True)
    def test_run_cli_failure_status_code(self, mock_popen):
        mock_proc = mock_popen.return_value.__enter__.return_value
        mock_proc.returncode = 1
        mock_proc.stdout = BytesIO(b"")

        self.db_hook.pinot_admin_system_exit = True
        params = ["foo", "bar", "baz"]
        with pytest.raises(AirflowException):
            self.db_hook.run_cli(params)
        params.insert(0, "pinot-admin.sh")
        env = os.environ.copy()
        env.update({"JAVA_OPTS": "-Dpinot.admin.system.exit=true "})
        mock_popen.assert_called_once_with(
            params, stderr=subprocess.STDOUT, stdout=subprocess.PIPE, close_fds=True, env=env
        )


@pytest.mark.db_test
class TestPinotAdminHookCreation:
    def test_exception_when_overriding_cmd_path(self):
        with pytest.raises(RuntimeError):
            PinotAdminHook(cmd_path="some_path.sh")

    def test_exception_when_keeping_cmd_path(self):
        PinotAdminHook(cmd_path="pinot-admin.sh")


class TestPinotDbApiHook:
    def setup_method(self):
        self.conn = conn = mock.MagicMock(spec=PinotConnection)
        self.conn.host = "host"
        self.conn.port = "1000"
        self.conn.login = ""
        self.conn.password = ""
        self.conn.conn_type = "http"
        self.conn.extra_dejson = {"endpoint": "query/sql"}
        self.cur = mock.MagicMock(spec=Cursor, rowcount=0, description=None)
        self.conn.cursor.return_value = self.cur
        self.conn.__enter__.return_value = self.cur
        self.conn.__exit__.return_value = None

        class TestPinotDBApiHook(PinotDbApiHook):
            def get_conn(self):
                return conn

            def get_connection(self, conn_id):
                return conn

        self.db_hook = TestPinotDBApiHook

    def test_get_uri(self):
        """
        Test on getting a pinot connection uri
        """
        db_hook = self.db_hook()
        assert db_hook.get_uri() == "http://host:1000/query/sql"

    def test_get_conn(self):
        """
        Test on getting a pinot connection
        """
        conn = self.db_hook().get_conn()
        assert conn.host == "host"
        assert conn.port == "1000"
        assert conn.conn_type == "http"
        assert conn.extra_dejson.get("endpoint") == "query/sql"

    def test_get_records(self):
        statement = "SQL"
        result_sets = [("row1",), ("row2",)]
        self.cur.fetchall.return_value = result_sets
        assert result_sets == self.db_hook().get_records(statement)

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.send_sql_hook_lineage", autospec=True)
    def test_get_records_hook_lineage(self, mock_send_lineage):
        statement = "SQL"
        hook = self.db_hook()
        hook.get_records(statement)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    def test_get_first(self):
        statement = "SQL"
        result_sets = [("row1",), ("row2",)]
        self.cur.fetchone.return_value = result_sets[0]
        assert result_sets[0] == self.db_hook().get_first(statement)

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.send_sql_hook_lineage", autospec=True)
    def test_get_first_hook_lineage(self, mock_send_lineage):
        statement = "SQL"
        hook = self.db_hook()
        hook.get_first(statement)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    def test_run_hook_lineage(self, mock_send_lineage):
        statement = "SELECT 1"
        hook = self.db_hook()
        self.cur.fetchall.return_value = []

        hook.run(statement)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df", autospec=True)
    def test_get_df_hook_lineage(self, mock_get_pandas_df, mock_send_lineage):
        statement = "SELECT 1"
        parameters = ("x",)
        hook = self.db_hook()
        hook.get_df(statement, parameters=parameters)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks", autospec=True)
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        statement = "SELECT 1"
        parameters = ("x",)
        hook = self.db_hook()
        list(hook.get_df_by_chunks(statement, parameters=parameters, chunksize=1))

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] == parameters

    def test_get_df_pandas(self):
        statement = "SQL"
        column = "col"
        result_sets = [("row1",), ("row2",)]
        self.cur.description = [(column,)]
        self.cur.fetchall.return_value = result_sets
        df = self.db_hook().get_df(statement, df_type="pandas")
        assert column == df.columns[0]
        for i, item in enumerate(result_sets):
            assert item[0] == df.values.tolist()[i][0]

    def test_get_df_polars(self):
        statement = "SQL"
        column = "col"
        result_sets = [("row1",), ("row2",)]
        mock_execute = mock.MagicMock(spec=Cursor)
        mock_execute.description = [(column, None, None, None, None, None, None)]
        mock_execute.fetchall.return_value = result_sets
        self.cur.execute.return_value = mock_execute
        df = self.db_hook().get_df(statement, df_type="polars")
        assert column == df.columns[0]
        assert result_sets[0][0] == df.row(0)[0]
        assert result_sets[1][0] == df.row(1)[0]


class TestPinotAdminHookWithAuth:
    def setup_method(self):
        self.conn = conn = Connection(
            conn_type="pinot_admin", host="host", port=1000, login="user", password="S3cret"
        )

        class PinotAdminHookTest(PinotAdminHook):
            def get_connection(self, conn_id):
                return conn

        self.db_hook = PinotAdminHookTest()

    def record_args_file(self, hook, cmd, verbose=True):
        """Record the argument file as it is while the command runs."""
        self.cmd = cmd
        assert "-password" not in cmd
        [arg] = [arg for arg in cmd if str(arg).startswith("@")]
        self.args_file = Path(arg[1:])
        self.args_file_content = self.args_file.read_bytes()
        self.args_file_mode = stat.S_IMODE(self.args_file.stat().st_mode)

    def assert_password_only_in_args_file(self, password, content):
        assert not any(password in str(arg) for arg in self.cmd)
        assert self.args_file_content == b"-password\n" + content + b"\n"
        assert self.args_file_mode == 0o600
        assert self.args_file.name.startswith("pinot_admin_")
        assert not self.args_file.exists()

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_add_schema_with_auth(self, mock_run_cli):
        mock_run_cli.side_effect = self.record_args_file
        params = ["schema_file", False]
        self.db_hook.add_schema(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "AddSchema",
                "-user",
                self.conn.login,
                f"@{self.args_file}",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-schemaFile",
                params[0],
            ],
        )
        self.assert_password_only_in_args_file("S3cret", b"S3cret")

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_add_table_with_auth(self, mock_run_cli):
        mock_run_cli.side_effect = self.record_args_file
        params = ["config_file", False]
        self.db_hook.add_table(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "AddTable",
                "-user",
                self.conn.login,
                f"@{self.args_file}",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-filePath",
                params[0],
            ],
        )
        self.assert_password_only_in_args_file("S3cret", b"S3cret")

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_create_segment_with_auth(self, mock_run_cli):
        params = {
            "generator_config_file": "a",
            "data_dir": "b",
            "segment_format": "c",
            "out_dir": "d",
            "overwrite": True,
            "table_name": "e",
            "segment_name": "f",
            "time_column_name": "g",
            "schema_file": "h",
            "reader_config_file": "i",
            "enable_star_tree_index": False,
            "star_tree_index_spec_file": "j",
            "hll_size": 9,
            "hll_columns": "k",
            "hll_suffix": "l",
            "num_threads": 8,
            "post_creation_verification": True,
            "retry": 7,
        }

        self.db_hook.create_segment(**params)

        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "CreateSegment",
                "-generatorConfigFile",
                params["generator_config_file"],
                "-dataDir",
                params["data_dir"],
                "-format",
                params["segment_format"],
                "-outDir",
                params["out_dir"],
                "-overwrite",
                params["overwrite"],
                "-tableName",
                params["table_name"],
                "-segmentName",
                params["segment_name"],
                "-timeColumnName",
                params["time_column_name"],
                "-schemaFile",
                params["schema_file"],
                "-readerConfigFile",
                params["reader_config_file"],
                "-starTreeIndexSpecFile",
                params["star_tree_index_spec_file"],
                "-hllSize",
                params["hll_size"],
                "-hllColumns",
                params["hll_columns"],
                "-hllSuffix",
                params["hll_suffix"],
                "-numThreads",
                params["num_threads"],
                "-postCreationVerification",
                params["post_creation_verification"],
                "-retry",
                params["retry"],
            ],
        )

    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_upload_segment_with_auth(self, mock_run_cli):
        mock_run_cli.side_effect = self.record_args_file
        params = ["segment_dir", False]
        self.db_hook.upload_segment(*params)
        mock_run_cli.assert_called_once_with(
            mock.ANY,
            [
                "UploadSegment",
                "-user",
                self.conn.login,
                f"@{self.args_file}",
                "-controllerHost",
                self.conn.host,
                "-controllerPort",
                str(self.conn.port),
                "-segmentDir",
                params[0],
            ],
        )
        self.assert_password_only_in_args_file("S3cret", b"S3cret")

    @pytest.mark.parametrize(
        ("password", "content"),
        [
            pytest.param(r"a\b$c@d=e", rb"a\b$c@d=e", id="nothing-to-quote"),
            pytest.param("@a", b"@a", id="at-first"),
            pytest.param("pässwörd", "pässwörd".encode(), id="non-ascii"),
            pytest.param("a b", b'"a b"', id="space"),
            pytest.param(" a ", b'" a "', id="space-around"),
            pytest.param("a\tb", b'"a\tb"', id="tab"),
            pytest.param("a\x1fb", b'"a\x1fb"', id="control-character"),
            pytest.param("a#b", b'"a#b"', id="comment"),
            pytest.param("a'b", b'"a\'b"', id="single-quote"),
            pytest.param('a"b', rb'"a\042b"', id="double-quote"),
            pytest.param("a \\b", rb'"a \134b"', id="space-and-backslash"),
            pytest.param("a\r\nb", rb'"a\015\012b"', id="line-break"),
        ],
    )
    @mock.patch("airflow.providers.apache.pinot.hooks.pinot.PinotAdminHook.run_cli", autospec=True)
    def test_password_in_args_file(self, mock_run_cli, password, content):
        mock_run_cli.side_effect = self.record_args_file
        self.db_hook.password = password
        self.db_hook.add_schema("schema_file")
        self.assert_password_only_in_args_file(password, content)

    @mock.patch("subprocess.Popen", autospec=True)
    def test_args_file_exists_only_while_process_runs(self, mock_popen):
        mock_proc = mock_popen.return_value.__enter__.return_value
        mock_proc.stdout = BytesIO(b"Error")
        mock_proc.wait.side_effect = lambda: self.record_args_file(self.db_hook, mock_popen.call_args.args[0])
        with pytest.raises(AirflowException, match="Error"):
            self.db_hook.add_schema("schema_file")
        self.assert_password_only_in_args_file("S3cret", b"S3cret")


class TestPinotDbApiHookWithAuth:
    def setup_method(self):
        self.conn = conn = mock.MagicMock(spec=PinotConnection)
        self.conn.host = "host"
        self.conn.port = "1000"
        self.conn.conn_type = "http"
        self.conn.login = "user"
        self.conn.password = "pwd"
        self.conn.extra_dejson = {"endpoint": "query/sql"}
        self.cur = mock.MagicMock(spec=Cursor, rowcount=0, description=None)
        self.conn.cursor.return_value = self.cur
        self.conn.__enter__.return_value = self.cur
        self.conn.__exit__.return_value = None

        class TestPinotDBApiHook(PinotDbApiHook):
            def get_conn(self):
                return conn

            def get_connection(self, conn_id):
                return conn

        self.db_hook = TestPinotDBApiHook

    def test_get_uri_with_auth(self):
        """
        Test on getting a pinot connection uri
        """
        db_hook = self.db_hook()
        assert db_hook.get_uri() == "http://user:pwd@host:1000/query/sql"

    def test_get_conn_with_auth(self):
        """
        Test on getting a pinot connection
        """
        conn = self.db_hook().get_conn()
        assert conn.host == "host"
        assert conn.port == "1000"
        assert conn.login == "user"
        assert conn.password == "pwd"
        assert conn.conn_type == "http"
        assert conn.extra_dejson.get("endpoint") == "query/sql"
