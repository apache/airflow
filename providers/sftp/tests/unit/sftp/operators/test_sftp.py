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

import contextlib
import errno
import logging
import os
import socket
import stat
from base64 import b64encode
from unittest import mock

import paramiko
import pytest

from airflow.exceptions import TaskDeferred
from airflow.models import DAG, Connection
from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.compat.sdk import AirflowException, timezone
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.sftp.operators.sftp import SFTPOperation, SFTPOperator
from airflow.providers.sftp.triggers.sftp import SFTPTransferTrigger
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

pytestmark = pytest.mark.db_test


DEFAULT_DATE = timezone.datetime(2017, 1, 1)
TEST_CONN_ID = "conn_id_for_testing"

LOCAL_FILEPATH = "/path/local"
REMOTE_FILEPATH = "/path/remote"
LOCAL_DATASET = [
    Dataset(namespace=f"file://{socket.gethostbyname(socket.gethostname())}:22", name=LOCAL_FILEPATH)
]
REMOTE_DATASET = [Dataset(namespace="file://remotehost:22", name=REMOTE_FILEPATH)]

TEST_GET_PUT_PARAMS = [
    (SFTPOperation.GET, (REMOTE_DATASET, LOCAL_DATASET)),
    (SFTPOperation.PUT, (LOCAL_DATASET, REMOTE_DATASET)),
]


class TestSFTPOperator:
    def setup_method(self):
        hook = SSHHook(ssh_conn_id="ssh_default")
        hook.no_host_key_check = True
        self.hook = hook
        sftp_hook = SFTPHook(ssh_conn_id="ssh_default")
        sftp_hook.no_host_key_check = True
        self.sftp_hook = sftp_hook
        self.test_dir = "/tmp"
        self.test_local_dir = "/tmp/tmp2"
        self.test_remote_dir = "/tmp/tmp1"
        self.test_local_filename = "test_local_file"
        self.test_remote_filename = "test_remote_file"
        self.test_remote_file_content = (
            b"This is remote file content \n which is also multiline "
            b"another line here \n this is last line. EOF"
        )
        self.test_local_filepath = f"{self.test_dir}/{self.test_local_filename}"
        # Local Filepath with Intermediate Directory
        self.test_local_filepath_int_dir = f"{self.test_local_dir}/{self.test_local_filename}"
        self.test_remote_filepath = f"{self.test_dir}/{self.test_remote_filename}"
        # Remote Filepath with Intermediate Directory
        self.test_remote_filepath_int_dir = f"{self.test_remote_dir}/{self.test_remote_filename}"

    def teardown_method(self):
        if os.path.exists(self.test_local_filepath):
            os.remove(self.test_local_filepath)
        if os.path.exists(self.test_local_filepath_int_dir):
            os.remove(self.test_local_filepath_int_dir)
        if os.path.exists(self.test_local_dir):
            os.rmdir(self.test_local_dir)
        if os.path.exists(self.test_remote_filepath):
            os.remove(self.test_remote_filepath)
        if os.path.exists(self.test_remote_filepath_int_dir):
            os.remove(self.test_remote_filepath_int_dir)
        if os.path.exists(self.test_remote_dir):
            os.rmdir(self.test_remote_dir)

    def test_default_args(self):
        operator = SFTPOperator(
            task_id="test_default_args",
            remote_filepath="/tmp/remote_file",
        )
        assert operator.operation == SFTPOperation.PUT
        assert operator.confirm is True
        assert operator.create_intermediate_dirs is False
        assert operator.concurrency == 1
        assert operator.prefetch is True
        assert operator.local_filepath is None
        assert operator.sftp_hook is None
        assert operator.ssh_conn_id is None
        assert operator.remote_host is None

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_pickle_file_transfer_put(self, dag_maker):
        test_local_file_content = (
            b"This is local file content \n which is multiline "
            b"continuing....with other character\nanother line here \n this is last line"
        )
        # create a test file locally
        with open(self.test_local_filepath, "wb") as file:
            file.write(test_local_file_content)

        with dag_maker(dag_id="unit_tests_sftp_op_pickle_file_transfer_put", start_date=DEFAULT_DATE):
            SFTPOperator(  # Put test file to remote.
                task_id="put_test_task",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.PUT,
                create_intermediate_dirs=True,
            )
            SSHOperator(  # Check the remote file content.
                task_id="check_file_task",
                ssh_hook=self.hook,
                command=f"cat {self.test_remote_filepath}",
                do_xcom_push=True,
            )

        dr = dag_maker.create_dagrun()
        dag_maker.run_ti("put_test_task", dr)
        check_file_task_ti = dag_maker.run_ti("check_file_task", dr)

        pulled = check_file_task_ti.xcom_pull(task_ids="check_file_task", key="return_value")
        assert pulled.strip() == test_local_file_content

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_file_transfer_no_intermediate_dir_error_put(self, dag_maker):
        test_local_file_content = (
            b"This is local file content \n which is multiline "
            b"continuing....with other character\nanother line here \n this is last line"
        )
        # create a test file locally
        with open(self.test_local_filepath, "wb") as file:
            file.write(test_local_file_content)

        # Try to put test file to remote. This should raise an error with
        # "No such file" as the directory does not exist.
        with dag_maker(dag_id="unit_tests_sftp_op_file_transfer_no_intermediate_dir_error_put"):
            SFTPOperator(
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath_int_dir,
                operation=SFTPOperation.PUT,
                create_intermediate_dirs=False,
            )
        with pytest.raises(AirflowException) as ctx:
            dag_maker.run_ti("test_sftp")
        assert "No such file" in str(ctx.value)

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_file_transfer_with_intermediate_dir_put(self, dag_maker):
        test_local_file_content = (
            b"This is local file content \n which is multiline "
            b"continuing....with other character\nanother line here \n this is last line"
        )
        # create a test file locally
        with open(self.test_local_filepath, "wb") as file:
            file.write(test_local_file_content)

        with dag_maker(dag_id="unit_tests_sftp_op_file_transfer_with_intermediate_dir_put"):
            SFTPOperator(  # Put test file to remote.
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath_int_dir,
                operation=SFTPOperation.PUT,
                create_intermediate_dirs=True,
            )
            SSHOperator(  # Check the remote file content.
                task_id="test_check_file",
                ssh_hook=self.hook,
                command=f"cat {self.test_remote_filepath_int_dir}",
                do_xcom_push=True,
            )
        dagrun = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        dag_maker.run_ti("test_sftp", dagrun)
        test_check_file_ti = dag_maker.run_ti("test_check_file", dagrun)
        pulled = test_check_file_ti.xcom_pull(task_ids="test_check_file", key="return_value")
        assert pulled.strip() == test_local_file_content

    @conf_vars({("core", "enable_xcom_pickling"): "False"})
    def test_json_file_transfer_put(self, dag_maker):
        test_local_file_content = (
            b"This is local file content \n which is multiline "
            b"continuing....with other character\nanother line here \n this is last line"
        )
        # create a test file locally
        with open(self.test_local_filepath, "wb") as file:
            file.write(test_local_file_content)

        with dag_maker(dag_id="unit_tests_sftp_op_json_file_transfer_put"):
            SFTPOperator(  # Put test file to remote.
                task_id="put_test_task",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.PUT,
            )
            SSHOperator(  # Check the remote file content.
                task_id="check_file_task",
                ssh_hook=self.hook,
                command=f"cat {self.test_remote_filepath}",
                do_xcom_push=True,
            )
        dagrun = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        dag_maker.run_ti("put_test_task", dagrun)
        check_file_task_ti = dag_maker.run_ti("check_file_task", dagrun)

        pulled = check_file_task_ti.xcom_pull(task_ids="check_file_task", key="return_value")
        assert pulled.strip() == b64encode(test_local_file_content).decode("utf-8")

    @pytest.fixture
    def create_remote_file_and_cleanup(self):
        with open(self.test_remote_filepath, "wb") as file:
            file.write(self.test_remote_file_content)
        yield
        os.remove(self.test_remote_filepath)

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_pickle_file_transfer_get(self, dag_maker, create_remote_file_and_cleanup):
        with dag_maker(dag_id="unit_tests_sftp_op_pickle_file_transfer_get"):
            SFTPOperator(  # Get remote file to local.
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.GET,
            )
        dag_maker.run_ti("test_sftp")

        # Test the received content.
        with open(self.test_local_filepath, "rb") as file:
            content_received = file.read()
        assert content_received == self.test_remote_file_content

    @conf_vars({("core", "enable_xcom_pickling"): "False"})
    def test_json_file_transfer_get(self, dag_maker, create_remote_file_and_cleanup):
        with dag_maker(dag_id="unit_tests_sftp_op_json_file_transfer_get"):
            SFTPOperator(  # Get remote file to local.
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.GET,
            )
        dag_maker.run_ti("test_sftp")

        # Test the received content.
        content_received = None
        with open(self.test_local_filepath, "rb") as file:
            content_received = file.read()
        assert content_received == self.test_remote_file_content

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_file_transfer_no_intermediate_dir_error_get(self, dag_maker, create_remote_file_and_cleanup):
        with dag_maker(dag_id="unit_tests_sftp_op_file_transfer_no_intermediate_dir_error_get"):
            SFTPOperator(  # Try to GET test file from remote.
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath_int_dir,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.GET,
            )

        # This should raise an error with "No such file" as the directory
        # does not exist.
        with pytest.raises(AirflowException) as ctx:
            dag_maker.run_ti("test_sftp")
        assert "No such file" in str(ctx.value)

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Pickle support is removed in Airflow 3")
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_file_transfer_with_intermediate_dir_error_get(self, dag_maker, create_remote_file_and_cleanup):
        with dag_maker(dag_id="unit_tests_sftp_op_file_transfer_with_intermediate_dir_error_get"):
            SFTPOperator(  # Get remote file to local.
                task_id="test_sftp",
                sftp_hook=self.sftp_hook,
                local_filepath=self.test_local_filepath_int_dir,
                remote_filepath=self.test_remote_filepath,
                operation=SFTPOperation.GET,
                create_intermediate_dirs=True,
            )
        dag_maker.run_ti("test_sftp")

        # Test the received content.
        content_received = None
        with open(self.test_local_filepath_int_dir, "rb") as file:
            content_received = file.read()
        assert content_received == self.test_remote_file_content

    @mock.patch.dict("os.environ", {"AIRFLOW_CONN_" + TEST_CONN_ID.upper(): "ssh://test_id@localhost"})
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_directory")
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_file")
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.create_directory")
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.store_file")
    def test_arg_checking(self, mock_store_file, mock_create_dir, mock_retrieve_file, mock_retrieve_dir):
        dag = DAG(
            dag_id="unit_tests_sftp_op_arg_checking",
            schedule=None,
            default_args={"start_date": DEFAULT_DATE},
        )
        # Exception should be raised if ssh_conn_id is not provided
        task_0 = SFTPOperator(
            task_id="test_sftp_0",
            local_filepath=self.test_local_filepath,
            remote_filepath=self.test_remote_filepath,
            operation=SFTPOperation.PUT,
            dag=dag,
        )
        with pytest.raises(AirflowException, match="Cannot operate without sftp_hook or ssh_conn_id."):
            task_0.execute(None)

        # use ssh_conn_id to create SSHHook
        task_1 = SFTPOperator(
            task_id="test_sftp_1",
            ssh_conn_id=TEST_CONN_ID,
            local_filepath=self.test_local_filepath,
            remote_filepath=self.test_remote_filepath,
            operation=SFTPOperation.PUT,
            dag=dag,
        )
        with contextlib.suppress(Exception):
            task_1.execute(None)
        assert task_1.sftp_hook.ssh_conn_id == TEST_CONN_ID

        task_2 = SFTPOperator(
            task_id="test_sftp_2",
            ssh_conn_id=TEST_CONN_ID,
            local_filepath=self.test_local_filepath,
            remote_filepath=self.test_remote_filepath,
            operation=SFTPOperation.PUT,
            dag=dag,
        )
        with contextlib.suppress(Exception):
            task_2.execute(None)
        assert task_2.sftp_hook.ssh_conn_id == TEST_CONN_ID

        task_3 = SFTPOperator(
            task_id="test_sftp_3",
            ssh_conn_id=TEST_CONN_ID,
            remote_host="remotehost",
            local_filepath=self.test_local_filepath,
            remote_filepath=self.test_remote_filepath,
            operation=SFTPOperation.PUT,
            dag=dag,
        )
        with contextlib.suppress(Exception):
            task_3.execute(None)
        assert task_3.sftp_hook.remote_host == "remotehost"

    def test_unequal_local_remote_file_paths(self):
        with pytest.raises(ValueError, match="1 paths in local_filepath != 2 paths in remote_filepath"):
            SFTPOperator(
                task_id="test_sftp_unequal_paths",
                local_filepath="/tmp/test",
                remote_filepath=["/tmp/test1", "/tmp/test2"],
            ).execute(None)

    @pytest.mark.parametrize(
        "operation", ["GET", "Get", "get", "PUT", "Put", "put", "DELETE", "Delete", "delete"]
    )
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.transfer", autospec=True)
    def test_operation_is_case_insensitive(self, mock_transfer, operation):
        """Mixed-case operation values must not raise, matching the pre-refactor behavior."""
        local_filepath = None if operation.lower() == SFTPOperation.DELETE else "/tmp/test"
        SFTPOperator(
            task_id="test_sftp_case_insensitive_operation",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath="/tmp/remotetest",
            operation=operation,
        ).execute(None)
        assert mock_transfer.call_count == 1
        assert mock_transfer.call_args.kwargs["operation"] == operation

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_file")
    def test_str_filepaths_get(self, mock_get):
        local_filepath = "/tmp/test"
        remote_filepath = "/tmp/remotetest"
        SFTPOperator(
            task_id="test_str_to_list",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.GET,
        ).execute(None)
        assert mock_get.call_count == 1
        args, _ = mock_get.call_args_list[0]
        assert args == (remote_filepath, local_filepath)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_file")
    def test_multiple_paths_get(self, mock_get):
        local_filepath = ["/tmp/ltest1", "/tmp/ltest2"]
        remote_filepath = ["/tmp/rtest1", "/tmp/rtest2"]
        sftp_op = SFTPOperator(
            task_id="test_multiple_paths_get",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.GET,
        )
        sftp_op.execute(None)
        assert mock_get.call_count == 2
        args0, _ = mock_get.call_args_list[0]
        args1, _ = mock_get.call_args_list[1]
        assert args0 == (remote_filepath[0], local_filepath[0])
        assert args1 == (remote_filepath[1], local_filepath[1])

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_directory")
    def test_str_dirpaths_get(self, mock_get):
        local_dirpath = "/tmp_local"
        remote_dirpath = "/tmp"
        SFTPOperator(
            task_id="test_str_to_list",
            sftp_hook=self.sftp_hook,
            local_filepath=local_dirpath,
            remote_filepath=remote_dirpath,
            operation=SFTPOperation.GET,
        ).execute(None)
        assert mock_get.call_count == 1
        args, _ = mock_get.call_args_list[0]
        assert args == (remote_dirpath, local_dirpath)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_directory_concurrently")
    def test_str_dirpaths_get_concurrently(self, mock_get):
        local_dirpath = "/tmp_local"
        remote_dirpath = "/tmp"
        SFTPOperator(
            task_id="test_str_to_list",
            sftp_hook=self.sftp_hook,
            local_filepath=local_dirpath,
            remote_filepath=remote_dirpath,
            operation=SFTPOperation.GET,
            concurrency=2,
        ).execute(None)
        assert mock_get.call_count == 1
        assert mock_get.call_args == mock.call(remote_dirpath, local_dirpath, workers=2, prefetch=True)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.store_file")
    def test_str_filepaths_put(self, mock_get):
        local_filepath = "/tmp/test"
        remote_filepath = "/tmp/remotetest"
        SFTPOperator(
            task_id="test_str_to_list",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.PUT,
        ).execute(None)
        assert mock_get.call_count == 1
        args, _ = mock_get.call_args_list[0]
        assert args == (remote_filepath, local_filepath)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.store_file")
    def test_multiple_paths_put(self, mock_put):
        local_filepath = ["/tmp/ltest1", "/tmp/ltest2"]
        remote_filepath = ["/tmp/rtest1", "/tmp/rtest2"]
        sftp_op = SFTPOperator(
            task_id="test_multiple_paths_get",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.PUT,
        )
        sftp_op.execute(None)
        assert mock_put.call_count == 2
        args0, _ = mock_put.call_args_list[0]
        args1, _ = mock_put.call_args_list[1]
        assert args0 == (remote_filepath[0], local_filepath[0])
        assert args1 == (remote_filepath[1], local_filepath[1])

    @pytest.mark.parametrize("operation", [SFTPOperation.GET, SFTPOperation.PUT, SFTPOperation.DELETE])
    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn", autospec=True)
    def test_multiple_paths_share_one_connection(self, mock_get_conn, operation, tmp_path):
        sftp_client = mock_get_conn.return_value.open_sftp.return_value
        sftp_client.stat.return_value.st_mode = stat.S_IFREG
        local_filepath = [str(tmp_path / name) for name in ("a", "b", "c")]
        remote_filepath = ["/remote/a", "/remote/b", "/remote/c"]

        SFTPOperator(
            task_id="test_multiple_paths_share_one_connection",
            sftp_hook=SFTPHook(ssh_conn_id="ssh_default"),
            local_filepath=None if operation == SFTPOperation.DELETE else local_filepath,
            remote_filepath=remote_filepath,
            operation=operation,
        ).execute(None)

        transfer = {
            SFTPOperation.GET: sftp_client.get,
            SFTPOperation.PUT: sftp_client.put,
            SFTPOperation.DELETE: sftp_client.remove,
        }[operation]
        assert transfer.call_count == 3
        mock_get_conn.assert_called_once()
        sftp_client.close.assert_called_once_with()

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.store_directory")
    def test_str_dirpaths_put(self, mock_get):
        local_dirpath = "/tmp"
        remote_dirpath = "/tmp_remote"
        SFTPOperator(
            task_id="test_str_dirpaths_put",
            sftp_hook=self.sftp_hook,
            local_filepath=local_dirpath,
            remote_filepath=remote_dirpath,
            operation=SFTPOperation.PUT,
        ).execute(None)
        assert mock_get.call_count == 1
        args, _ = mock_get.call_args_list[0]
        assert args == (remote_dirpath, local_dirpath)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.store_directory_concurrently")
    def test_str_dirpaths_put_concurrently(self, mock_get):
        local_dirpath = "/tmp"
        remote_dirpath = "/tmp_remote"
        SFTPOperator(
            task_id="test_str_dirpaths_put",
            sftp_hook=self.sftp_hook,
            local_filepath=local_dirpath,
            remote_filepath=remote_dirpath,
            operation=SFTPOperation.PUT,
            concurrency=2,
        ).execute(None)
        assert mock_get.call_count == 1
        args, _ = mock_get.call_args_list[0]
        assert args == (remote_dirpath, local_dirpath)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.retrieve_file")
    def test_return_str_when_local_filepath_was_str(self, mock_get):
        local_filepath = "/tmp/ltest1"
        remote_filepath = "/tmp/rtest1"
        sftp_op = SFTPOperator(
            task_id="test_returns_str",
            sftp_hook=self.sftp_hook,
            local_filepath=local_filepath,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.GET,
        )
        return_value = sftp_op.execute(None)
        assert isinstance(return_value, str)
        assert return_value == local_filepath

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_file")
    def test_str_filepaths_delete(self, mock_delete):
        remote_filepath = "/tmp/test"
        SFTPOperator(
            task_id="test_str_filepaths_delete",
            sftp_hook=self.sftp_hook,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.DELETE,
        ).execute(None)
        assert mock_delete.call_count == 1
        args, _ = mock_delete.call_args_list[0]
        assert args == (remote_filepath,)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_file")
    def test_multiple_filepaths_delete(self, mock_delete):
        remote_filepath = ["/tmp/rtest1", "/tmp/rtest2"]
        SFTPOperator(
            task_id="test_multiple_filepaths_delete",
            sftp_hook=self.sftp_hook,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.DELETE,
        ).execute(None)
        assert mock_delete.call_count == 2
        args0, _ = mock_delete.call_args_list[0]
        args1, _ = mock_delete.call_args_list[1]
        assert args0 == (remote_filepath[0],)
        assert args1 == (remote_filepath[1],)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_directory")
    def test_str_dirpaths_delete(self, mock_delete):
        remote_filepath = "/tmp"
        SFTPOperator(
            task_id="test_str_dirpaths_delete",
            sftp_hook=self.sftp_hook,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.DELETE,
        ).execute(None)
        assert mock_delete.call_count == 1
        args, _ = mock_delete.call_args_list[0]
        assert args == (remote_filepath,)

    @pytest.mark.parametrize(
        "missing_error",
        [
            pytest.param(FileNotFoundError("missing"), id="file_not_found"),
            pytest.param(OSError(errno.ENOENT, "No such file"), id="paramiko_enoent_ioerror"),
        ],
    )
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_file")
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.isdir")
    def test_delete_missing_file_warns(self, mock_isdir, mock_delete, missing_error, caplog):
        mock_isdir.return_value = False
        mock_delete.side_effect = missing_error
        remote_filepath = "/tmp/missing"
        sftp_op = SFTPOperator(
            task_id="test_missing_file_delete_warns",
            sftp_hook=self.sftp_hook,
            remote_filepath=remote_filepath,
            operation=SFTPOperation.DELETE,
        )

        with caplog.at_level(logging.WARNING):
            sftp_op.execute(None)

        assert "does not exist. Skipping delete." in caplog.text

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_file")
    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.isdir")
    def test_delete_permission_error_raises(self, mock_isdir, mock_delete):
        mock_isdir.return_value = False
        mock_delete.side_effect = PermissionError(errno.EACCES, "denied")
        remote_filepath = "/tmp/protected"

        with pytest.raises(AirflowException):
            SFTPOperator(
                task_id="test_permission_error_delete_raises",
                sftp_hook=self.sftp_hook,
                remote_filepath=remote_filepath,
                operation=SFTPOperation.DELETE,
            ).execute(None)

    @mock.patch("airflow.providers.sftp.operators.sftp.SFTPHook.delete_file")
    def test_local_filepath_exists_error_delete(self, mock_delete):
        local_filepath = "/tmp"
        remote_filepath = "/tmp_remote"
        with pytest.raises(ValueError, match="local_filepath should not be provided for delete operation"):
            SFTPOperator(
                task_id="test_local_filepath_exists_error_delete",
                sftp_hook=self.sftp_hook,
                local_filepath=local_filepath,
                remote_filepath=remote_filepath,
                operation=SFTPOperation.DELETE,
            ).execute(None)

    @pytest.mark.parametrize(
        ("operation", "expected"),
        TEST_GET_PUT_PARAMS,
    )
    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn", spec=paramiko.SSHClient)
    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_connection", spec=Connection)
    def test_extract_ssh_conn_id(self, get_connection, get_conn, operation, expected):
        get_connection.return_value = Connection(
            conn_id="sftp_conn_id",
            conn_type="sftp",
            host="remotehost",
            port=22,
        )

        dag_id = "sftp_dag"
        task_id = "sftp_task"

        task = SFTPOperator(
            task_id=task_id,
            ssh_conn_id="sftp_conn_id",
            dag=DAG(dag_id, schedule=None),
            start_date=timezone.utcnow(),
            local_filepath="/path/local",
            remote_filepath="/path/remote",
            operation=operation,
        )
        lineage = task.get_openlineage_facets_on_start()

        assert lineage.inputs == expected[0]
        assert lineage.outputs == expected[1]

    @pytest.mark.parametrize(
        ("operation", "expected"),
        TEST_GET_PUT_PARAMS,
    )
    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn", spec=paramiko.SSHClient)
    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_connection", spec=Connection)
    def test_extract_sftp_hook(self, get_connection, get_conn, operation, expected):
        get_connection.return_value = Connection(
            conn_id="sftp_conn_id",
            conn_type="sftp",
            host="remotehost",
            port=22,
        )

        dag_id = "sftp_dag"
        task_id = "sftp_task"

        task = SFTPOperator(
            task_id=task_id,
            sftp_hook=SFTPHook(ssh_conn_id="sftp_conn_id"),
            dag=DAG(dag_id, schedule=None),
            start_date=timezone.utcnow(),
            local_filepath="/path/local",
            remote_filepath="/path/remote",
            operation=operation,
        )
        lineage = task.get_openlineage_facets_on_start()

        assert lineage.inputs == expected[0]
        assert lineage.outputs == expected[1]


class TestSFTPOperatorDeferrable:
    """Tests for SFTPOperator deferrable mode."""

    def test_sftp_operator_defers_when_deferrable_true(self):
        """Test that SFTPOperator defers when deferrable=True."""
        operator = SFTPOperator(
            task_id="test_sftp_defer",
            ssh_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc:
            operator.execute(context={})
        assert isinstance(exc.value.trigger, SFTPTransferTrigger)
        assert exc.value.method_name == "execute_complete"

    @mock.patch.dict("os.environ", {"AIRFLOW_CONN_MY_PROD_SFTP": "sftp://user@example.com"})
    def test_sftp_operator_defer_uses_sftp_hook_conn_id_when_ssh_conn_id_unset(self):
        """
        Assert that deferring honors a supplied sftp_hook's connection id.

        Regression test: previously, when only ``sftp_hook`` (not ``ssh_conn_id``) was
        provided, the trigger silently fell back to ``SFTPHookAsync.default_conn_name``
        ("sftp_default") instead of the hook's actual connection, redirecting the
        deferred transfer to the wrong server.
        """
        operator = SFTPOperator(
            task_id="test_sftp_defer_hook_conn_id",
            sftp_hook=SFTPHook(ssh_conn_id="my_prod_sftp"),
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc:
            operator.execute(context={})
        assert exc.value.trigger.sftp_conn_id == "my_prod_sftp"

    @mock.patch("asyncssh.connect", new_callable=mock.AsyncMock)
    @mock.patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @mock.patch.dict("os.environ", {"AIRFLOW_CONN_MY_PROD_SFTP": "sftp://user@example.com"})
    @pytest.mark.asyncio
    async def test_sftp_operator_defer_keeps_hook_no_host_key_check(self, mock_get_connection, mock_connect):
        """A host key opt-out set on the supplied hook survives deferral into the trigger's async hook."""
        mock_get_connection.return_value = Connection(
            conn_id="my_prod_sftp", conn_type="sftp", host="example.com", login="user"
        )
        operator = SFTPOperator(
            task_id="test_sftp_defer_no_host_key_check",
            sftp_hook=SFTPHook(ssh_conn_id="my_prod_sftp", no_host_key_check=True),
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc:
            operator.execute(context={})

        trigger = exc.value.trigger
        assert trigger.serialize()[1]["no_host_key_check"] is True
        await trigger._get_async_hook()._get_conn()
        assert mock_connect.call_args.kwargs["known_hosts"] is None

    def test_sftp_operator_defer_without_any_conn_id_raises(self):
        operator = SFTPOperator(
            task_id="test_sftp_defer_no_conn_id",
            sftp_hook=SFTPHook(ssh_conn_id=None, remote_host="example.com"),
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        with pytest.raises(ValueError, match="requires a connection id"):
            operator.execute(context={})

    def test_sftp_operator_execute_complete_success(self):
        """Test execute_complete returns local_filepath on success."""
        operator = SFTPOperator(
            task_id="test_sftp_complete",
            ssh_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        event = {"status": "success", "local_filepath": "/tmp/test.txt"}
        result = operator.execute_complete(context={}, event=event)
        assert result == "/tmp/test.txt"

    def test_sftp_operator_execute_complete_raises_on_error(self):
        """Test execute_complete raises AirflowException on error."""
        operator = SFTPOperator(
            task_id="test_sftp_error",
            ssh_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation=SFTPOperation.PUT,
            deferrable=True,
        )
        event = {"status": "error", "message": "Connection refused"}
        with pytest.raises(AirflowException, match="Connection refused"):
            operator.execute_complete(context={}, event=event)


class TestSFTPTransferTrigger:
    """Tests for SFTPTransferTrigger."""

    def test_serialize_roundtrip(self):
        """Test that serialize() produces correct output for reconstruction."""
        trigger = SFTPTransferTrigger(
            sftp_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation="put",
            confirm=True,
            create_intermediate_dirs=False,
            remote_host=None,
            concurrency=1,
            prefetch=True,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.sftp.triggers.sftp.SFTPTransferTrigger"
        assert kwargs["sftp_conn_id"] == "ssh_default"
        assert kwargs["local_filepath"] == "/tmp/test.txt"
        assert kwargs["remote_filepath"] == "/remote/test.txt"
        assert kwargs["operation"] == "put"
        assert kwargs["confirm"] is True
        assert kwargs["remote_host"] is None
        assert kwargs["concurrency"] == 1
        assert kwargs["prefetch"] is True

    @mock.patch("airflow.providers.sftp.triggers.sftp.SFTPHookAsync", autospec=True)
    def test_get_async_hook_forwards_remote_host(self, mock_hook_async):
        """Test that an explicit remote_host override reaches SFTPHookAsync, not just the conn_id."""
        trigger = SFTPTransferTrigger(
            sftp_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation="put",
            remote_host="explicit-host.example.com",
        )
        trigger._get_async_hook()
        mock_hook_async.assert_called_once_with(
            sftp_conn_id="ssh_default", host="explicit-host.example.com", no_host_key_check=None
        )

    @mock.patch("airflow.providers.sftp.triggers.sftp.SFTPHookAsync", autospec=True)
    def test_get_async_hook_defaults_remote_host_to_none(self, mock_hook_async):
        """Test that omitting remote_host does not force an unexpected host onto the hook."""
        trigger = SFTPTransferTrigger(
            sftp_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation="put",
        )
        trigger._get_async_hook()
        mock_hook_async.assert_called_once_with(sftp_conn_id="ssh_default", host=None, no_host_key_check=None)

    def test_run_success(self):
        """Test run() yields TriggerEvent with status success."""
        import asyncio

        trigger = SFTPTransferTrigger(
            sftp_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation="put",
        )
        with mock.patch("airflow.providers.sftp.triggers.sftp.SFTPHookAsync.transfer", return_value=None):
            events = []

            async def collect():
                async for event in trigger.run():
                    events.append(event)

            asyncio.run(collect())
        assert len(events) == 1
        assert events[0].payload["status"] == "success"

    def test_run_error(self):
        """Test run() yields TriggerEvent with status error on exception."""
        import asyncio

        trigger = SFTPTransferTrigger(
            sftp_conn_id="ssh_default",
            local_filepath="/tmp/test.txt",
            remote_filepath="/remote/test.txt",
            operation="put",
        )
        with mock.patch(
            "airflow.providers.sftp.triggers.sftp.SFTPHookAsync.transfer",
            side_effect=Exception("Connection failed"),
        ):
            events = []

            async def collect():
                async for event in trigger.run():
                    events.append(event)

            asyncio.run(collect())
        assert len(events) == 1
        assert events[0].payload["status"] == "error"
        assert "Connection failed" in events[0].payload["message"]
