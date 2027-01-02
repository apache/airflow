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

from unittest import mock

import paramiko
import pytest

from airflow.exceptions import TaskDeferred
from airflow.providers.common.compat.sdk import AirflowException, AirflowSkipException
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh_remote_job import SSHRemoteJobOperator
from airflow.providers.ssh.triggers.ssh_remote_job import SSHRemoteJobTrigger
from airflow.providers.ssh.utils.remote_job import RemoteJobPaths


def _make_ti(dag_id="d", task_id="t", run_id="r", try_number=1):
    return mock.MagicMock(
        spec=["dag_id", "task_id", "run_id", "try_number", "xcom_push"],
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        try_number=try_number,
    )


class TestSSHRemoteJobOperator:
    @pytest.fixture(autouse=True)
    def mock_ssh_hook(self):
        """Mock the SSHHook to avoid connection lookup."""
        mock_hook = mock.create_autospec(SSHHook, instance=True)
        mock_hook.remote_host = "test.host.com"
        mock_ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        mock_hook.get_conn.return_value.__enter__.return_value = mock_ssh_client
        mock_hook.get_conn.return_value.__exit__.return_value = None
        mock_hook.exec_ssh_client_command.return_value = (0, b"", b"")
        self.mock_hook = mock_hook
        with mock.patch.object(SSHRemoteJobOperator, "ssh_hook", new=mock_hook):
            yield

    def test_init_default_values(self):
        """Test operator initialization with default values."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )
        assert op.ssh_conn_id == "test_conn"
        assert op.command == "/path/to/script.sh"
        assert op.poll_interval == 5
        assert op.log_chunk_size == 65536
        assert op.cleanup == "never"
        assert op.remote_os == "auto"

    def test_init_custom_values(self):
        """Test operator initialization with custom values."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_host="custom.host.com",
            poll_interval=10,
            log_chunk_size=32768,
            timeout=3600,
            cleanup="on_success",
            remote_os="posix",
            skip_on_exit_code=[42, 43],
        )
        assert op.remote_host == "custom.host.com"
        assert op.poll_interval == 10
        assert op.log_chunk_size == 32768
        assert op.timeout == 3600
        assert op.cleanup == "on_success"
        assert op.remote_os == "posix"
        assert 42 in op.skip_on_exit_code
        assert 43 in op.skip_on_exit_code

    def test_template_fields(self):
        """Test that template fields are defined correctly."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )
        assert "command" in op.template_fields
        assert "environment" in op.template_fields
        assert "remote_host" in op.template_fields
        assert "remote_base_dir" in op.template_fields

    def test_execute_defers_to_trigger(self):
        """Test that execute submits job and defers to trigger."""
        self.mock_hook.exec_ssh_client_command.return_value = (
            0,
            b"af_test_dag_test_task_run1_try1_abc123",
            b"",
        )

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="posix",
        )

        mock_ti = _make_ti(dag_id="test_dag", task_id="test_task", run_id="run1")
        context = {"ti": mock_ti}

        with pytest.raises(TaskDeferred) as exc_info:
            op.execute(context)

        assert isinstance(exc_info.value.trigger, SSHRemoteJobTrigger)
        assert exc_info.value.method_name == "execute_complete"

    def test_execute_forwards_trigger_tuning_params(self):
        """command_timeout and max_reconnect_attempts must reach the deferred trigger."""
        self.mock_hook.exec_ssh_client_command.return_value = (0, b"job", b"")

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="posix",
            command_timeout=12.5,
            max_reconnect_attempts=9,
        )
        mock_ti = _make_ti()

        with pytest.raises(TaskDeferred) as exc_info:
            op.execute({"ti": mock_ti})

        trigger = exc_info.value.trigger
        assert trigger.command_timeout == 12.5
        assert trigger.max_reconnect_attempts == 9

    def test_execute_complete_re_defer_forwards_tuning_params(self):
        """The re-defer path must also forward the trigger-tuning params."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            command_timeout=7.0,
            max_reconnect_attempts=4,
        )
        event = {
            "done": False,
            "status": "running",
            "job_id": "j",
            "job_dir": "/tmp/airflow-ssh-jobs/j",
            "log_file": "/tmp/airflow-ssh-jobs/j/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/j/exit_code",
            "remote_os": "posix",
            "log_chunk": "",
            "log_offset": 0,
            "exit_code": None,
        }
        with pytest.raises(TaskDeferred) as exc_info:
            op.execute_complete({}, event)

        trigger = exc_info.value.trigger
        assert trigger.command_timeout == 7.0
        assert trigger.max_reconnect_attempts == 4

    def test_execute_connect_failure_is_reraised(self):
        """A connection failure during submit is re-raised unchanged (advisory is log-only)."""
        self.mock_hook.get_conn.side_effect = OSError("Error reading SSH protocol banner")

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="posix",
        )
        mock_ti = _make_ti()

        with pytest.raises(OSError, match="Error reading SSH protocol banner"):
            op.execute({"ti": mock_ti})

    def test_execute_raises_if_no_command(self):
        """Test that execute raises if command is not specified."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="",
        )
        # Set command to empty after init
        op.command = ""

        with pytest.raises(AirflowException, match="command not specified"):
            op.execute({})

    def test_init_does_not_validate_remote_base_dir(self):
        """
        __init__ must not validate remote_base_dir: at construction time this is the raw,
        un-rendered Jinja expression (e.g. "{{ dag_run.conf['base_dir'] }}"), not the real path,
        so any validation performed here operates on the wrong value.
        """

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_base_dir="../etc",
        )
        assert op.remote_base_dir == "../etc"

    def test_execute_validates_remote_base_dir(self):
        """
        execute() must validate remote_base_dir using its final (post-templating) value, and
        must do so before any SSH connection is opened.
        """
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_base_dir="{{ dag_run.conf['base_dir'] }}",
        )
        # Simulate what Airflow's templating engine does between __init__ and execute():
        # the template field is overwritten in place with its rendered value.
        op.remote_base_dir = "/tmp/../etc"

        with pytest.raises(ValueError, match="path traversal not allowed"):
            op.execute({})

        self.mock_hook.get_conn.assert_not_called()

    def test_execute_accepts_valid_custom_remote_base_dir(self):
        """A valid, non-default remote_base_dir must pass validation and proceed normally."""
        self.mock_hook.exec_ssh_client_command.return_value = (
            0,
            b"af_test_dag_test_task_run1_try1_abc123",
            b"",
        )

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="posix",
            remote_base_dir="/opt/custom-airflow-jobs",
        )
        op.remote_base_dir = "/opt/custom-airflow-jobs"  # post-templating value

        mock_ti = _make_ti()

        with pytest.raises(TaskDeferred):
            op.execute({"ti": mock_ti})

        assert op._paths.job_dir.startswith("/opt/custom-airflow-jobs")

    @mock.patch.object(SSHRemoteJobOperator, "defer", autospec=True)
    def test_execute_complete_re_defers_if_not_done(self, mock_defer):
        """Test that execute_complete re-defers if job is not done."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        event = {
            "done": False,
            "status": "running",
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "remote_os": "posix",
            "log_chunk": "Some output\n",
            "log_offset": 100,
            "exit_code": None,
        }

        op.execute_complete({}, event)

        mock_defer.assert_called_once()
        call_kwargs = mock_defer.call_args[1]
        assert isinstance(call_kwargs["trigger"], SSHRemoteJobTrigger)
        assert call_kwargs["trigger"].log_offset == 100

    def test_execute_complete_success(self):
        """Test execute_complete with successful completion."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        event = {
            "done": True,
            "status": "success",
            "exit_code": 0,
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "log_chunk": "Final output\n",
            "log_offset": 200,
            "remote_os": "posix",
        }

        # Should complete without exception
        op.execute_complete({}, event)

    def test_execute_complete_failure(self):
        """Test execute_complete with non-zero exit code."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        event = {
            "done": True,
            "status": "failed",
            "exit_code": 1,
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "log_chunk": "Error output\n",
            "log_offset": 200,
            "remote_os": "posix",
        }

        with pytest.raises(AirflowException, match="exit code: 1"):
            op.execute_complete({}, event)

    def test_execute_complete_skip_on_exit_code(self):
        """Test execute_complete skips on configured exit code."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            skip_on_exit_code=42,
        )

        event = {
            "done": True,
            "status": "failed",
            "exit_code": 42,
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "log_chunk": "",
            "log_offset": 0,
            "remote_os": "posix",
        }

        with pytest.raises(AirflowSkipException):
            op.execute_complete({}, event)

    def test_execute_complete_with_cleanup(self):
        """Test execute_complete performs cleanup when configured."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            cleanup="on_success",
        )

        event = {
            "done": True,
            "status": "success",
            "exit_code": 0,
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "log_chunk": "",
            "log_offset": 0,
            "remote_os": "posix",
        }

        op.execute_complete({}, event)

        # Verify cleanup command was executed
        self.mock_hook.exec_ssh_client_command.assert_called_once()
        call_args = self.mock_hook.exec_ssh_client_command.call_args
        assert "rm -rf" in call_args[0][1]

    def test_on_kill(self):
        """Test on_kill attempts to kill remote process."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        # Simulate that execute was called
        op._job_id = "test_job_123"
        op._detected_os = "posix"
        op._paths = RemoteJobPaths(job_id="test_job_123", remote_os="posix")

        op.on_kill()

        # Verify kill command was executed
        self.mock_hook.exec_ssh_client_command.assert_called_once()
        call_args = self.mock_hook.exec_ssh_client_command.call_args
        assert "kill" in call_args[0][1]

    def test_on_kill_after_rehydration(self):
        """Test on_kill retrieves job info from XCom after operator rehydration."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        # Instance variables are None (simulating rehydration)
        # Don't set _job_id, _paths, _detected_os

        # Mock task_instance with XCom data
        mock_ti = mock.MagicMock(spec=["xcom_pull"])
        mock_ti.xcom_pull.return_value = {
            "job_id": "test_job_123",
            "pid_file": "/tmp/airflow-ssh-jobs/test_job_123/pid",
            "remote_os": "posix",
        }
        op.task_instance = mock_ti

        op.on_kill()

        # Verify XCom was called to get job info
        mock_ti.xcom_pull.assert_called_once_with(key="ssh_remote_job")

        # Verify kill command was executed
        self.mock_hook.exec_ssh_client_command.assert_called_once()
        call_args = self.mock_hook.exec_ssh_client_command.call_args
        assert "kill" in call_args[0][1]

    def test_on_kill_leaves_the_job_running_when_disabled(self):
        """cancel_on_kill=False also applies while the task is still on a worker."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            cancel_on_kill=False,
        )
        op._job_id = "test_job_123"
        op._detected_os = "posix"
        op._paths = RemoteJobPaths(job_id="test_job_123", remote_os="posix")

        op.on_kill()

        self.mock_hook.exec_ssh_client_command.assert_not_called()

    @pytest.mark.parametrize("cancel_on_kill", [True, False])
    def test_cancel_on_kill_reaches_the_trigger(self, cancel_on_kill):
        """Both the first deferral and a re-deferral pass the setting to the trigger."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="posix",
            cancel_on_kill=cancel_on_kill,
        )
        event = {
            "job_id": "test_job_123",
            "job_dir": "/tmp/airflow-ssh-jobs/test_job_123",
            "log_file": "/tmp/airflow-ssh-jobs/test_job_123/stdout.log",
            "exit_code_file": "/tmp/airflow-ssh-jobs/test_job_123/exit_code",
            "remote_os": "posix",
            "done": False,
        }

        with pytest.raises(TaskDeferred) as deferred:
            op.execute({"ti": _make_ti()})
        with pytest.raises(TaskDeferred) as redeferred:
            op.execute_complete({}, event)

        assert deferred.value.trigger.cancel_on_kill is cancel_on_kill
        assert redeferred.value.trigger.cancel_on_kill is cancel_on_kill

    def test_on_kill_no_active_job(self):
        """Test on_kill does nothing if no active job."""
        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
        )

        # Should not raise even without active job
        op.on_kill()

    def test_execute_uses_single_connection_for_detect_and_submit(self):
        """OS auto-detection and submission must share one SSH connection (one handshake)."""
        self.mock_hook.exec_ssh_client_command.side_effect = [
            (0, b"Linux", b""),  # OS detection
            (0, b"af_test_dag_test_task_run1_try1_abc123", b""),  # submission
        ]

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_os="auto",
        )

        mock_ti = _make_ti(dag_id="test_dag", task_id="test_task", run_id="run1")

        with pytest.raises(TaskDeferred):
            op.execute({"ti": mock_ti})

        # One handshake for the whole execute(): detection + submit reuse it.
        self.mock_hook.get_conn.assert_called_once()
        assert self.mock_hook.exec_ssh_client_command.call_count == 2
        assert op._detected_os == "posix"

    def test_cleanup_retries_then_succeeds(self):
        """Cleanup retries on a transient SSH failure and stops once it succeeds."""
        self.mock_hook.exec_ssh_client_command.side_effect = [
            Exception("Error reading SSH protocol banner"),
            (0, b"", b""),
        ]

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            cleanup_retries=3,
        )

        with mock.patch(
            "airflow.providers.ssh.operators.ssh_remote_job.time.sleep", autospec=True
        ) as mock_sleep:
            op._cleanup_remote_job("/tmp/airflow-ssh-jobs/test_job_123", "posix")

        assert self.mock_hook.exec_ssh_client_command.call_count == 2
        mock_sleep.assert_called_once()

    def test_cleanup_gives_up_after_retries_without_raising(self):
        """When every cleanup attempt fails the task is not failed; the dir is left in place."""
        self.mock_hook.exec_ssh_client_command.side_effect = Exception("connection refused")

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            cleanup_retries=3,
        )

        with mock.patch("airflow.providers.ssh.operators.ssh_remote_job.time.sleep", autospec=True):
            # Must not raise even though all attempts fail.
            op._cleanup_remote_job("/tmp/airflow-ssh-jobs/test_job_123", "posix")

        assert self.mock_hook.exec_ssh_client_command.call_count == 3

    def test_cleanup_with_custom_remote_base_dir(self):
        """Cleanup validates the job dir against the operator's remote_base_dir, not the default.

        Regression test for https://github.com/apache/airflow/issues/69813: with a custom
        remote_base_dir the job ran fine but cleanup raised ValueError because the job dir
        was validated against the default base directory.
        """
        self.mock_hook.exec_ssh_client_command.return_value = (0, b"", b"")

        op = SSHRemoteJobOperator(
            task_id="test_task",
            ssh_conn_id="test_conn",
            command="/path/to/script.sh",
            remote_base_dir="/tmp-data/airflow-ssh-jobs",
        )

        # Must not raise; before the fix this failed with "Invalid job directory".
        op._cleanup_remote_job("/tmp-data/airflow-ssh-jobs/test_job_123", "posix")

        assert self.mock_hook.exec_ssh_client_command.call_count == 1
        cleanup_cmd = self.mock_hook.exec_ssh_client_command.call_args.args[1]
        # shlex.quote leaves a path with no shell metacharacters unquoted.
        assert "rm -rf /tmp-data/airflow-ssh-jobs/test_job_123" in cleanup_cmd
