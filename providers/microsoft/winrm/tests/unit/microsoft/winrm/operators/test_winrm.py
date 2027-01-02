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

from base64 import b64encode
from unittest import mock
from unittest.mock import MagicMock

import pytest
from winrm.protocol import Protocol

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.microsoft.winrm.hooks.winrm import WinRMHook
from airflow.providers.microsoft.winrm.operators.winrm import WinRMOperator
from airflow.triggers.base import TriggerEvent

from tests_common.test_utils.operators.run_deferrable import execute_operator


class TestWinRMOperator:
    def test_no_winrm_hook_no_ssh_conn_id(self):
        op = WinRMOperator(task_id="test_task_id", winrm_hook=None, ssh_conn_id=None, command="not_empty")
        exception_msg = "Cannot operate without winrm_hook."
        with pytest.raises(AirflowException, match=exception_msg):
            op.execute(None)

    def test_no_command(self):
        winrm_hook = WinRMHook(transport="ntml", remote_host="localhost", password="secret")
        op = WinRMOperator(task_id="test_task_id", winrm_hook=winrm_hook, command=None)
        exception_msg = "No command specified so nothing to execute here."
        with pytest.raises(AirflowException, match=exception_msg):
            op.execute(None)

    def test_default_returning_0_command(self):
        mock_hook = mock.create_autospec(WinRMHook, instance=True)
        stdout = [b"O", b"K"]
        command = "not_empty"
        working_dir = "c:\\temp"
        mock_hook.run.return_value = (0, stdout, [])
        op = WinRMOperator(
            task_id="test_task_id", winrm_hook=mock_hook, command=command, working_directory=working_dir
        )
        execute_result = op.execute(None)
        assert execute_result == b64encode(b"".join(stdout)).decode("utf-8")
        mock_hook.run.assert_called_once_with(
            command=command,
            ps_path=None,
            output_encoding="utf-8",
            return_output=True,
            working_directory=working_dir,
        )

    def test_default_returning_1_command(self):
        mock_hook = mock.create_autospec(WinRMHook, instance=True)
        stderr = [b"K", b"O"]
        command = "not_empty"
        mock_hook.run.return_value = (1, [], stderr)
        op = WinRMOperator(task_id="test_task_id", winrm_hook=mock_hook, command=command)
        exception_msg = f"Error running cmd: {command}, return code: 1, error: KO"
        with pytest.raises(AirflowException, match=exception_msg):
            op.execute(None)

    def test_failed_command_reports_stderr_that_cannot_be_decoded(self):
        mock_hook = mock.create_autospec(WinRMHook, instance=True)
        mock_hook.run.return_value = (1, [], ["No se encontró".encode("cp850")])
        op = WinRMOperator(task_id="test_task_id", winrm_hook=mock_hook, command="dir")
        with pytest.raises(AirflowException, match=r"return code: 1, error: No se encontr\\xa2"):
            op.execute(None)

    @pytest.mark.parametrize("expected_return_code", [1, [1, 2], range(1, 3)])
    @pytest.mark.parametrize("real_return_code", [0, 1, 2])
    def test_expected_return_code_command(self, expected_return_code, real_return_code):
        mock_hook = mock.create_autospec(WinRMHook, instance=True)
        stdout = [b"O", b"K"]
        stderr = [b"K", b"O"]
        command = "not_empty"
        mock_hook.run.return_value = (real_return_code, stdout, stderr)
        op = WinRMOperator(
            task_id="test_task_id",
            winrm_hook=mock_hook,
            command=command,
            expected_return_code=expected_return_code,
        )

        should_task_succeed = op.validate_return_code(real_return_code)

        if should_task_succeed:
            execute_result = op.execute(None)
            assert execute_result == b64encode(b"".join(stdout)).decode("utf-8")
            mock_hook.run.assert_called_once_with(
                command=command,
                ps_path=None,
                output_encoding="utf-8",
                return_output=True,
                working_directory=None,
            )
        else:
            exception_msg = f"Error running cmd: {command}, return code: {real_return_code}, error: KO"
            with pytest.raises(AirflowException, match=exception_msg):
                op.execute(None)

    @mock.patch("airflow.providers.microsoft.winrm.operators.winrm.WinRMHook", autospec=True)
    @mock.patch("airflow.providers.microsoft.winrm.triggers.winrm.WinRMHook", autospec=True)
    def test_execute_deferrable_success(self, mock_operator_hook, mock_trigger_hook):
        mock_hook_instance = MagicMock(spec=WinRMHook)
        mock_hook_instance.ssh_conn_id = "winrm_default"
        mock_operator_hook.return_value = mock_hook_instance
        mock_trigger_hook.return_value = mock_hook_instance
        mock_conn = MagicMock(spec=Protocol)
        mock_hook_instance.get_async_conn.return_value = mock_conn
        mock_hook_instance.get_conn.return_value = mock_conn
        mock_hook_instance.get_command_output.return_value = (b"hello", b"", 0, True)
        mock_hook_instance.run_command.return_value = (
            "043E496C-A9E5-4284-AFCC-78A90E2BCB65",
            "E4C36903-E59F-43AB-9374-ABA87509F46D",
        )

        operator = WinRMOperator(
            task_id="test_task",
            winrm_hook=mock_hook_instance,
            command="dir",
            deferrable=True,
        )

        result, events = execute_operator(operator)

        assert len(events) == 1
        assert isinstance(events[0], TriggerEvent)
        assert events[0].payload == {
            "command_id": "E4C36903-E59F-43AB-9374-ABA87509F46D",
            "return_code": 0,
            "shell_id": "043E496C-A9E5-4284-AFCC-78A90E2BCB65",
            "status": "success",
            "stderr": [],
            "stdout": ["aGVsbG8="],
        }
        assert result == "aGVsbG8="

    @mock.patch("airflow.providers.microsoft.winrm.operators.winrm.WinRMHook", autospec=True)
    @mock.patch("airflow.providers.microsoft.winrm.triggers.winrm.WinRMHook", autospec=True)
    def test_execute_deferrable_with_utf16le_output(self, mock_operator_hook, mock_trigger_hook):
        # Simulate a command that produces UTF-16-LE encoded output (e.g., PowerShell)
        mock_hook_instance = MagicMock(spec=WinRMHook)
        mock_hook_instance.ssh_conn_id = "winrm_default"
        mock_operator_hook.return_value = mock_hook_instance
        mock_trigger_hook.return_value = mock_hook_instance
        mock_conn = MagicMock(spec=Protocol)
        mock_hook_instance.get_async_conn.return_value = mock_conn
        mock_hook_instance.get_conn.return_value = mock_conn

        original_text = "Hello, 世界"
        original_bytes = original_text.encode("utf-16-le")
        mock_hook_instance.get_command_output.return_value = (original_bytes, b"", 0, True)
        mock_hook_instance.run_command.return_value = (
            "043E496C-A9E5-4284-AFCC-78A90E2BCB65",
            "E4C36903-E59F-43AB-9374-ABA87509F46D",
        )

        operator = WinRMOperator(
            task_id="test_task",
            winrm_hook=mock_hook_instance,
            command="dir",
            deferrable=True,
            output_encoding="utf-16-le",
        )

        result, events = execute_operator(operator)

        assert len(events) == 1
        assert isinstance(events[0], TriggerEvent)

        # Expect the trigger payload to contain ASCII base64 of the raw bytes
        expected_b64 = b64encode(original_bytes).decode("ascii")
        assert events[0].payload == {
            "command_id": "E4C36903-E59F-43AB-9374-ABA87509F46D",
            "return_code": 0,
            "shell_id": "043E496C-A9E5-4284-AFCC-78A90E2BCB65",
            "status": "success",
            "stderr": [],
            "stdout": [expected_b64],
        }

        # Operator should return the same ASCII base64 string
        assert result == expected_b64

        # Ensure the hook's log_output was called with the decoded bytes and the configured encoding
        assert mock_hook_instance.log_output.called
        logged_args, logged_kwargs = mock_hook_instance.log_output.call_args
        assert logged_args[0] == original_bytes
        assert logged_args[0].decode("utf-16-le") == original_text
        assert logged_kwargs.get("output_encoding") == "utf-16-le"
