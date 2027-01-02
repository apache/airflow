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

import asyncio
import copy
import io
import logging
import os
import re
import subprocess
import sys
from importlib.metadata import version as importlib_version
from unittest import mock
from unittest.mock import ANY, MagicMock, call

import pytest

from airflow.providers.apache.beam.hooks.beam import (
    _APACHE_BEAM_VERSION_SCRIPT,
    BeamAsyncHook,
    BeamHook,
    beam_options_to_args,
    process_fd,
    run_beam_command,
)
from airflow.providers.common.compat.sdk import AirflowException

PY_FILE = "apache_beam.examples.wordcount"
JAR_FILE = "unitest.jar"
JOB_CLASS = "com.example.UnitTest"
PY_OPTIONS = ["-m"]
TEST_JOB_ID = "test-job-id"

GO_FILE = "/path/to/file.go"
DEFAULT_RUNNER = "DirectRunner"
BEAM_STRING = "airflow.providers.apache.beam.hooks.beam.{}"
BEAM_VARIABLES = {"output": "gs://test/output", "labels": {"foo": "bar"}}
BEAM_VARIABLES_PY = {"output": "gs://test/output", "labels": {"foo": "bar"}}
BEAM_VARIABLES_JAVA = {
    "output": "gs://test/output",
    "labels": {"foo": "bar"},
}
BEAM_VARIABLES_JAVA_STRING_LABELS = {
    "output": "gs://test/output",
    "labels": '{"foo":"bar"}',
}
BEAM_VARIABLES_GO = {"output": "gs://test/output", "labels": {"foo": "bar"}}
PIPELINE_COMMAND_PREFIX = ["a", "b", "c"]
WORKING_DIRECTORY = "test_wd"

APACHE_BEAM_V_2_14_0_JAVA_SDK_LOG = f""""\
Dataflow SDK version: 2.14.0
Jun 15, 2020 2:57:28 PM org.apache.beam.runners.dataflow.DataflowRunner run
INFO: To access the Dataflow monitoring console, please navigate to https://console.cloud.google.com/dataflow\
/jobsDetail/locations/europe-west3/jobs/{TEST_JOB_ID}?project=XXX
Submitted job: {TEST_JOB_ID}
Jun 15, 2020 2:57:28 PM org.apache.beam.runners.dataflow.DataflowRunner run
INFO: To cancel the job using the 'gcloud' tool, run:
> gcloud dataflow jobs --project=XXX cancel --region=europe-west3 {TEST_JOB_ID}
"""

try:
    APACHE_BEAM_VERSION: str | None = importlib_version("apache-beam")
except ImportError:
    APACHE_BEAM_VERSION = None

try:
    from airflow._shared.configuration import AirflowConfigException as ConfigException
except ImportError:
    # Compat for airflow < 3.2, where AirflowConfigException is in airflow.exceptions
    ConfigException = AirflowException  # type: ignore[assignment,misc]


class TestBeamHook:
    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.subprocess.check_output",
        return_value=b"2.39.0",
        autospec=True,
    )
    def test_start_python_pipeline(self, mock_check_output, mock_runner):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)
        is_dataflow_job_id_exist_callback = MagicMock(spec=callable)
        on_dataflow_job_id_found_callback = MagicMock(spec=callable)

        hook.start_python_pipeline(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
            process_line_callback=process_line_callback,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            on_dataflow_job_id_found_callback=on_dataflow_job_id_found_callback,
        )

        expected_cmd = [
            "python3",
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=None,
            log=ANY,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=on_dataflow_job_id_found_callback,
        )

    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.subprocess.check_output",
        return_value=b"2.35.0",
        autospec=True,
    )
    def test_start_python_pipeline_unsupported_option(self, mock_check_output):
        hook = BeamHook(runner=DEFAULT_RUNNER)

        with pytest.raises(
            AirflowException,
            match=re.escape("The impersonateServiceAccount option requires Apache Beam 2.39.0 or newer."),
        ):
            hook.start_python_pipeline(
                variables={
                    "impersonate_service_account": "test@impersonation.com",
                },
                py_file="/tmp/file.py",
                py_options=["-m"],
                py_interpreter="python3",
                py_requirements=None,
                py_system_site_packages=False,
                process_line_callback=MagicMock(spec=callable),
                is_dataflow_job_id_exist_callback=MagicMock(spec=callable),
            )

    @pytest.mark.parametrize(
        "py_interpreter",
        [
            pytest.param("python", id="default python"),
            pytest.param("python2", id="major python version 2.x"),
            pytest.param("python3", id="major python version 3.x"),
            pytest.param("python3.6", id="major.minor python version"),
        ],
    )
    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.subprocess.check_output",
        return_value=b"2.39.0",
        autospec=True,
    )
    def test_start_python_pipeline_with_custom_interpreter(
        self, mock_check_output, mock_runner, py_interpreter
    ):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)
        is_dataflow_job_id_exist_callback = MagicMock(spec=callable)

        hook.start_python_pipeline(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
            py_interpreter=py_interpreter,
            process_line_callback=process_line_callback,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
        )

        expected_cmd = [
            py_interpreter,
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=None,
            log=ANY,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=None,
        )

    @pytest.mark.parametrize(
        ("current_py_requirements", "current_py_system_site_packages"),
        [
            pytest.param("foo-bar", False, id="requirements without system site-packages"),
            pytest.param("foo-bar", True, id="requirements with system site-packages"),
            pytest.param([], True, id="only system site-packages"),
        ],
    )
    @mock.patch(BEAM_STRING.format("prepare_virtualenv"), autospec=True)
    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.subprocess.check_output",
        return_value=b"2.39.0",
        autospec=True,
    )
    def test_start_python_pipeline_with_non_empty_py_requirements_and_without_system_packages(
        self,
        mock_check_output,
        mock_runner,
        mock_virtualenv,
        current_py_requirements,
        current_py_system_site_packages,
    ):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        mock_virtualenv.return_value = "/dummy_dir/bin/python"
        process_line_callback = MagicMock(spec=callable)
        is_dataflow_job_id_exist_callback = MagicMock(spec=callable)

        hook.start_python_pipeline(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
            py_requirements=current_py_requirements,
            py_system_site_packages=current_py_system_site_packages,
            process_line_callback=process_line_callback,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
        )

        expected_cmd = [
            "/dummy_dir/bin/python",
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            check_job_id_by_name_callback=None,
            working_directory=None,
            log=ANY,
            on_dataflow_job_id_found_callback=None,
        )
        mock_virtualenv.assert_called_once_with(
            venv_directory=mock.ANY,
            python_bin="python3",
            system_site_packages=current_py_system_site_packages,
            requirements=current_py_requirements,
        )

    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.subprocess.check_output",
        return_value=b"2.39.0",
        autospec=True,
    )
    def test_start_python_pipeline_with_empty_py_requirements_and_without_system_packages(
        self, mock_check_output, mock_runner
    ):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        wait_for_done = mock_runner.return_value.wait_for_done
        process_line_callback = MagicMock(spec=callable)
        is_dataflow_job_id_exist_callback = MagicMock(spec=callable)

        with pytest.raises(AirflowException, match=r"Invalid method invocation\."):
            hook.start_python_pipeline(
                variables=copy.deepcopy(BEAM_VARIABLES_PY),
                py_file=PY_FILE,
                py_options=PY_OPTIONS,
                py_requirements=[],
                process_line_callback=process_line_callback,
                is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            )

        mock_runner.assert_not_called()
        wait_for_done.assert_not_called()

    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    def test_start_java_pipeline(self, mock_runner):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)

        hook.start_java_pipeline(
            jar=JAR_FILE,
            variables=copy.deepcopy(BEAM_VARIABLES_JAVA),
            process_line_callback=process_line_callback,
        )

        expected_cmd = [
            "java",
            "-jar",
            JAR_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            '--labels={"foo":"bar"}',
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=None,
            log=ANY,
            is_dataflow_job_id_exist_callback=None,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=None,
        )

    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    def test_start_java_pipeline_with_job_class(self, mock_runner):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)

        hook.start_java_pipeline(
            jar=JAR_FILE,
            variables=copy.deepcopy(BEAM_VARIABLES_JAVA),
            job_class=JOB_CLASS,
            process_line_callback=process_line_callback,
        )

        expected_cmd = [
            "java",
            "-cp",
            JAR_FILE,
            JOB_CLASS,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            '--labels={"foo":"bar"}',
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=None,
            log=ANY,
            is_dataflow_job_id_exist_callback=None,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=None,
        )

    @mock.patch(BEAM_STRING.format("shutil.which"), autospec=True)
    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    def test_start_go_pipeline(self, mock_runner, mock_which):
        mock_which.return_value = "/some_path/to/go"
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)

        hook.start_go_pipeline(
            go_file=GO_FILE,
            variables=copy.deepcopy(BEAM_VARIABLES_GO),
            process_line_callback=process_line_callback,
        )

        basename = os.path.basename(GO_FILE)
        go_workspace = os.path.dirname(GO_FILE)
        expected_cmd = [
            "go",
            "run",
            basename,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            '--labels={"foo":"bar"}',
        ]
        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=go_workspace,
            log=ANY,
            is_dataflow_job_id_exist_callback=None,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=None,
        )

    @mock.patch(BEAM_STRING.format("shutil.which"), autospec=True)
    def test_start_go_pipeline_without_go_installed_raises(self, mock_which):
        mock_which.return_value = None
        hook = BeamHook(runner=DEFAULT_RUNNER)

        error_message = (
            r"You need to have Go installed to run beam go pipeline\. See .* "
            "installation guide. If you are running airflow in Docker see more info at '.*'"
        )
        with pytest.raises(ConfigException, match=error_message):
            hook.start_go_pipeline(
                go_file=GO_FILE,
                variables=copy.deepcopy(BEAM_VARIABLES_GO),
            )

    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    def test_start_go_pipeline_with_binary(self, mock_runner):
        hook = BeamHook(runner=DEFAULT_RUNNER)
        process_line_callback = MagicMock(spec=callable)

        launcher_binary = "/path/to/launcher-main"
        worker_binary = "/path/to/worker-main"

        hook.start_go_pipeline_with_binary(
            variables=BEAM_VARIABLES_GO,
            launcher_binary=launcher_binary,
            worker_binary=worker_binary,
            process_line_callback=process_line_callback,
        )

        expected_cmd = [
            launcher_binary,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            '--labels={"foo":"bar"}',
            f"--worker_binary={worker_binary}",
        ]

        mock_runner.assert_called_once_with(
            cmd=expected_cmd,
            process_line_callback=process_line_callback,
            working_directory=None,
            log=ANY,
            is_dataflow_job_id_exist_callback=None,
            check_job_id_by_name_callback=None,
            on_dataflow_job_id_found_callback=None,
        )


class TestBeamRunner:
    @mock.patch("os.set_blocking", autospec=True)
    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch("select.select", autospec=True)
    def test_beam_wait_for_done_logging(self, mock_select, mock_popen, mock_set_blocking, caplog):
        logger_name = "fake-beam-wait-for-done-logger"
        fake_logger = logging.getLogger(logger_name)

        cmd = ["fake", "cmd"]
        mock_proc = mock_popen.return_value
        fake_stderr_fd = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        fake_stdout_fd = MagicMock(name="FakeStdout", spec=io.BufferedReader)

        mock_proc.stderr = fake_stderr_fd
        mock_proc.stdout = fake_stdout_fd
        fake_stderr_fd.readline.side_effect = [
            b"apache-beam-stderr-1\n",
            b"apache-beam-stderr-2\n",
            StopIteration,
            b"apache-beam-stderr-3\n",
            StopIteration,
            b"apache-beam-other-stderr",
        ]
        fake_stdout_fd.readline.side_effect = [b"apache-beam-stdout", StopIteration]
        mock_select.side_effect = [
            ([fake_stderr_fd], None, None),
            (None, None, None),
            ([fake_stderr_fd], None, None),
        ]
        mock_proc.poll.side_effect = [None, True]
        mock_proc.returncode = 1

        caplog.clear()
        with pytest.raises(AirflowException, match="Apache Beam process failed with return code 1"):
            run_beam_command(cmd, fake_logger)

        mock_set_blocking.assert_has_calls(
            [mock.call(fake_stdout_fd.fileno(), False), mock.call(fake_stderr_fd.fileno(), False)]
        )
        mock_popen.assert_called_once_with(
            cmd, shell=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE, close_fds=True, cwd=None
        )
        info_messages = [rt[2] for rt in caplog.record_tuples if rt[0] == logger_name and rt[1] == 20]
        assert "Running command: fake cmd" in info_messages
        assert "apache-beam-stdout" in info_messages

        warn_messages = [rt[2] for rt in caplog.record_tuples if rt[0] == logger_name and rt[1] == 30]
        assert "apache-beam-stderr-1" in warn_messages
        assert "apache-beam-stderr-2" in warn_messages
        assert "apache-beam-stderr-3" in warn_messages
        assert "apache-beam-other-stderr" in warn_messages

    @mock.patch("os.set_blocking", autospec=True)
    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch("select.select", autospec=True)
    def test_run_beam_command_checks_job_id_by_name_on_timeout(
        self, mock_select, mock_popen, mock_set_blocking
    ):
        fake_logger = MagicMock(spec=logging.Logger)
        cmd = ["fake", "cmd"]
        mock_proc = mock_popen.return_value
        fake_stderr_fd = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        fake_stdout_fd = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        fake_stdout_fd.fileno.return_value = 10
        fake_stderr_fd.fileno.return_value = 11
        mock_proc.stderr = fake_stderr_fd
        mock_proc.stdout = fake_stdout_fd

        mock_select.side_effect = [
            ([], [], []),
            ([], [], []),
        ]
        check_job_id_by_name_callback = MagicMock(spec=callable, side_effect=[False, True])

        run_beam_command(
            cmd,
            fake_logger,
            check_job_id_by_name_callback=check_job_id_by_name_callback,
        )

        mock_set_blocking.assert_has_calls([mock.call(10, False), mock.call(11, False)])
        assert check_job_id_by_name_callback.call_args_list == [
            mock.call(),
            mock.call(),
        ]
        mock_proc.poll.assert_not_called()

    @mock.patch("os.set_blocking", autospec=True)
    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch("select.select", autospec=True)
    def test_run_beam_command_checks_job_id_by_name_after_clean_exit(
        self, mock_select, mock_popen, mock_set_blocking
    ):
        fake_logger = MagicMock(spec=logging.Logger)
        cmd = ["fake", "cmd"]
        mock_proc = mock_popen.return_value
        fake_stderr_fd = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        fake_stdout_fd = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        fake_stdout_fd.fileno.return_value = 10
        fake_stderr_fd.fileno.return_value = 11
        fake_stdout_fd.readline.return_value = b""
        fake_stderr_fd.readline.return_value = b""
        mock_proc.stderr = fake_stderr_fd
        mock_proc.stdout = fake_stdout_fd
        mock_proc.poll.return_value = 0
        mock_proc.returncode = 0

        mock_select.return_value = ([fake_stdout_fd], [], [])
        is_job_id_exist_callback = MagicMock(spec=callable, return_value=False)
        check_job_id_by_name_callback = MagicMock(spec=callable, return_value=True)

        run_beam_command(
            cmd,
            fake_logger,
            is_dataflow_job_id_exist_callback=is_job_id_exist_callback,
            check_job_id_by_name_callback=check_job_id_by_name_callback,
        )

        check_job_id_by_name_callback.assert_called_once_with()

    @pytest.mark.execution_timeout(60)
    def test_run_beam_command_drains_stdout_while_stderr_stays_open(self):
        # One early stderr line followed by more stdout than a pipe buffer (64 KiB on Linux) holds.
        script = (
            "import sys\n"
            "sys.stderr.write('Picked up JAVA_TOOL_OPTIONS: -XX:UseAVX=2\\n')\n"
            "sys.stderr.flush()\n"
            "for i in range(2000):\n"
            "    sys.stdout.write(f'line-{i} ' + 'X' * 100 + '\\n')\n"
            "sys.stdout.flush()\n"
        )
        fake_logger = MagicMock(spec=logging.Logger)

        run_beam_command([sys.executable, "-c", script], fake_logger)

        fake_logger.warning.assert_called_once_with("Picked up JAVA_TOOL_OPTIONS: -XX:UseAVX=2")
        stdout_lines = [
            call.args[0] for call in fake_logger.info.call_args_list if call.args[0].startswith("line-")
        ]
        assert stdout_lines == [f"line-{i} " + "X" * 100 for i in range(2000)]

    def test_process_fd_joins_line_split_across_reads(self):
        fake_logger = MagicMock(spec=logging.Logger)
        mock_proc = MagicMock(name="FakeProc", spec=subprocess.Popen)
        fake_stdout_fd = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        fake_stderr_fd = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        mock_proc.stdout = fake_stdout_fd
        mock_proc.stderr = fake_stderr_fd
        # The first read ends inside the two-byte UTF-8 sequence of "é".
        fake_stdout_fd.readline.side_effect = [
            b"Submitted job: caf\xc3",
            b"",
            b"\xa9-2026\n",
            b"bad \xff\xfe li",
            b"",
            b"ne",
            b"",
        ]
        process_line_callback = MagicMock(spec=callable)
        partial_lines: dict = {}

        process_fd(
            mock_proc,
            fake_stdout_fd,
            fake_logger,
            process_line_callback=process_line_callback,
            partial_lines=partial_lines,
            flush_partial_line=False,
        )
        process_line_callback.assert_not_called()
        fake_logger.info.assert_not_called()

        process_fd(
            mock_proc,
            fake_stdout_fd,
            fake_logger,
            process_line_callback=process_line_callback,
            partial_lines=partial_lines,
            flush_partial_line=False,
        )
        process_line_callback.assert_called_once_with("Submitted job: café-2026\n")
        fake_logger.info.assert_called_once_with("Submitted job: café-2026")

        process_fd(
            mock_proc,
            fake_stdout_fd,
            fake_logger,
            process_line_callback=process_line_callback,
            partial_lines=partial_lines,
        )
        assert process_line_callback.call_args_list == [
            mock.call("Submitted job: café-2026\n"),
            mock.call("bad \ufffd\ufffd line"),
        ]
        assert fake_logger.info.call_args_list == [
            mock.call("Submitted job: café-2026"),
            mock.call("bad \ufffd\ufffd line"),
        ]
        assert partial_lines == {}

    def test_process_fd_processes_unterminated_line_without_partial_lines(self):
        fake_logger = MagicMock(spec=logging.Logger)
        mock_proc = MagicMock(name="FakeProc", spec=subprocess.Popen)
        fake_stdout_fd = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        fake_stderr_fd = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        mock_proc.stdout = fake_stdout_fd
        mock_proc.stderr = fake_stderr_fd
        fake_stderr_fd.readline.side_effect = [b"no trailing ", b"newline", b""]
        process_line_callback = MagicMock(spec=callable)

        process_fd(mock_proc, fake_stderr_fd, fake_logger, process_line_callback=process_line_callback)

        process_line_callback.assert_called_once_with("no trailing newline")
        fake_logger.warning.assert_called_once_with("no trailing newline")

    @mock.patch("os.set_blocking", autospec=True)
    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch("select.select", autospec=True)
    @mock.patch("airflow.providers.apache.beam.hooks.beam.process_fd", autospec=True)
    def test_run_beam_command_with_callbacks(
        self, mock_process_fd, mock_select, mock_popen, mock_set_blocking
    ):
        """Test that callbacks are passed to process_fd and state is maintained."""
        fake_logger = MagicMock(spec=logging.Logger)
        cmd = ["fake", "cmd"]

        # Setup mock process
        mock_proc = mock_popen.return_value
        mock_proc.stderr = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        mock_proc.stdout = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        mock_proc.stdout.fileno.return_value = 10
        mock_proc.stderr.fileno.return_value = 11
        mock_proc.poll.side_effect = [None, 0]  # Run loop once, then exit
        mock_proc.returncode = 0

        # Mock select to return stdout on first call
        mock_select.return_value = ([mock_proc.stdout], [], [])

        # Callback mocks
        mock_is_exists = MagicMock(spec=callable)
        mock_on_found = MagicMock(spec=callable)

        # We simulate that process_fd returns True (callback was triggered)
        mock_process_fd.return_value = True

        run_beam_command(
            cmd,
            fake_logger,
            is_dataflow_job_id_exist_callback=mock_is_exists,
            on_dataflow_job_id_found_callback=mock_on_found,
        )

        # Verify process_fd was called with the correct arguments
        # Note: It's called inside the loop AND in the "corner case" block at the end
        assert mock_process_fd.call_count >= 2

        # Check that the 'on_dataflow_job_id_found_callback_called'
        # (the 7th positional arg, index 6) was updated correctly between calls
        first_call_args = mock_process_fd.call_args_list[0][0]
        assert first_call_args[6] is False  # Initially False

        last_call_args = mock_process_fd.call_args_list[-1][0]
        assert last_call_args[6] is True  # Became True after mock_process_fd returned True

    @mock.patch("os.set_blocking", autospec=True)
    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch("select.select", autospec=True)
    def test_run_beam_command_calls_found_callback_once_in_final_read(
        self, mock_select, mock_popen, mock_set_blocking
    ):
        """The job id shows up only after the process exited, with output left in both pipes."""
        fake_logger = MagicMock(spec=logging.Logger)
        mock_proc = mock_popen.return_value
        mock_proc.stderr = MagicMock(name="FakeStderr", spec=io.BufferedReader)
        mock_proc.stdout = MagicMock(name="FakeStdout", spec=io.BufferedReader)
        mock_proc.stdout.fileno.return_value = 10
        mock_proc.stderr.fileno.return_value = 11
        mock_proc.stdout.readline.side_effect = [b"", b"stdout line\n", b""]
        mock_proc.stderr.readline.side_effect = [b"Submitted job: test-job-id\n", b""]
        mock_proc.poll.return_value = 0
        mock_proc.returncode = 0
        mock_select.return_value = ([mock_proc.stdout], [], [])
        mock_is_exists = MagicMock(spec=callable, return_value=True)
        mock_on_found = MagicMock(spec=callable)

        run_beam_command(
            ["fake", "cmd"],
            fake_logger,
            is_dataflow_job_id_exist_callback=mock_is_exists,
            on_dataflow_job_id_found_callback=mock_on_found,
        )

        mock_on_found.assert_called_once_with()


class TestBeamOptionsToArgs:
    @pytest.mark.parametrize(
        ("options", "expected_args"),
        [
            ({"key": "val"}, ["--key=val"]),
            ({"key": None}, []),
            ({"key": True}, ["--key"]),
            ({"key": False}, []),
            ({"key": ["a", "b", "c"]}, ["--key=a", "--key=b", "--key=c"]),
            ({"key": {"a_key": "a_val", "b_key": "b_val"}}, ['--key={"a_key": "a_val", "b_key": "b_val"}']),
            # Sets False value cases
            ({"use_public_ips": False}, ["--no_use_public_ips"]),
            ({"usePublicIps": False}, ["--usePublicIps=false"]),
        ],
    )
    def test_beam_options_to_args(self, options, expected_args):
        args = beam_options_to_args(options)
        assert args == expected_args


@pytest.fixture
def mocked_beam_version_async():
    with mock.patch.object(BeamAsyncHook, "_beam_version", return_value="2.39.0", autospec=True) as m:
        yield m


class TestBeamAsyncHook:
    @pytest.mark.asyncio
    @pytest.mark.skipif(APACHE_BEAM_VERSION is None, reason="Apache Beam not installed in current env")
    async def test_beam_version(self):
        version = await BeamAsyncHook._beam_version(sys.executable)
        assert version == APACHE_BEAM_VERSION

    @pytest.mark.asyncio
    async def test_beam_version_error(self):
        with pytest.raises(AirflowException, match="Unable to retrieve Apache Beam version"):
            await BeamAsyncHook._beam_version("python1")

    @pytest.mark.asyncio
    async def test_beam_version_invokes_interpreter_without_shell(self):
        fake_proc = MagicMock(spec=asyncio.subprocess.Process, returncode=0)
        fake_proc.communicate.return_value = (b"2.39.0\n", b"")
        interpreter = r"C:\Program Files\Python\python.exe"
        with (
            mock.patch("asyncio.create_subprocess_exec", autospec=True, return_value=fake_proc) as mock_exec,
            mock.patch("asyncio.create_subprocess_shell", autospec=True) as mock_shell,
        ):
            version = await BeamAsyncHook._beam_version(interpreter)

        mock_shell.assert_not_called()
        mock_exec.assert_awaited_once()
        assert mock_exec.await_args.args == (interpreter, "-c", _APACHE_BEAM_VERSION_SCRIPT)
        assert version == "2.39.0"

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.BeamAsyncHook.run_beam_command_async", autospec=True
    )
    async def test_start_pipline_async(self, mock_runner):
        expected_cmd = [
            *PIPELINE_COMMAND_PREFIX,
            f"--runner={DEFAULT_RUNNER}",
            *beam_options_to_args(BEAM_VARIABLES),
        ]
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        await hook.start_pipeline_async(
            variables=BEAM_VARIABLES,
            command_prefix=PIPELINE_COMMAND_PREFIX,
            working_directory=WORKING_DIRECTORY,
        )

        mock_runner.assert_called_once_with(
            ANY,
            cmd=expected_cmd,
            working_directory=WORKING_DIRECTORY,
            log=hook.log,
            process_line_callback=None,
        )

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.BeamAsyncHook.run_beam_command_async", autospec=True
    )
    @mock.patch("airflow.providers.apache.beam.hooks.beam.BeamAsyncHook._create_tmp_dir", autospec=True)
    async def test_start_python_pipeline(self, mock_create_dir, mock_runner, mocked_beam_version_async):
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        mock_create_dir.return_value = "/tmp/apache-beam-venv"
        mock_runner.return_value = 0

        await hook.start_python_pipeline_async(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
        )

        expected_cmd = [
            "python3",
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_create_dir.assert_called_once()
        mock_runner.assert_called_once_with(
            ANY,
            cmd=expected_cmd,
            working_directory=None,
            log=ANY,
            process_line_callback=None,
        )

    @pytest.mark.asyncio
    async def test_start_python_pipeline_unsupported_option(self, mocked_beam_version_async):
        mocked_beam_version_async.return_value = "2.35.0"
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)

        with pytest.raises(
            AirflowException,
            match=re.escape("The impersonateServiceAccount option requires Apache Beam 2.39.0 or newer."),
        ):
            await hook.start_python_pipeline_async(
                variables={
                    "impersonate_service_account": "test@impersonation.com",
                },
                py_file="/tmp/file.py",
                py_options=["-m"],
                py_interpreter="python3",
                py_requirements=None,
                py_system_site_packages=False,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "py_interpreter",
        [
            pytest.param("python", id="default python"),
            pytest.param("python2", id="major python version 2.x"),
            pytest.param("python3", id="major python version 3.x"),
            pytest.param("python3.6", id="major.minor python version"),
        ],
    )
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.BeamAsyncHook.run_beam_command_async", autospec=True
    )
    @mock.patch("airflow.providers.apache.beam.hooks.beam.BeamAsyncHook._create_tmp_dir", autospec=True)
    async def test_start_python_pipeline_with_custom_interpreter(
        self,
        mock_create_dir,
        mock_runner,
        py_interpreter,
        mocked_beam_version_async,
    ):
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        mock_create_dir.return_value = "/tmp/apache-beam-venv"
        mock_runner.return_value = 0

        await hook.start_python_pipeline_async(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
            py_interpreter=py_interpreter,
        )

        expected_cmd = [
            py_interpreter,
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_runner.assert_called_once_with(
            ANY,
            cmd=expected_cmd,
            working_directory=None,
            log=ANY,
            process_line_callback=None,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("current_py_requirements", "current_py_system_site_packages"),
        [
            pytest.param("foo-bar", False, id="requirements without system site-packages"),
            pytest.param("foo-bar", True, id="requirements with system site-packages"),
            pytest.param([], True, id="only system site-packages"),
        ],
    )
    @mock.patch(BEAM_STRING.format("prepare_virtualenv"), autospec=True)
    @mock.patch(
        "airflow.providers.apache.beam.hooks.beam.BeamAsyncHook.run_beam_command_async", autospec=True
    )
    @mock.patch("airflow.providers.apache.beam.hooks.beam.BeamAsyncHook._create_tmp_dir", autospec=True)
    @mock.patch("airflow.providers.apache.beam.hooks.beam.BeamAsyncHook._cleanup_tmp_dir", autospec=True)
    async def test_start_python_pipeline_with_non_empty_py_requirements_and_without_system_packages(
        self,
        mock_cleanup_dir,
        mock_create_dir,
        mock_runner,
        mock_virtualenv,
        current_py_requirements,
        current_py_system_site_packages,
        mocked_beam_version_async,
    ):
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        mock_create_dir.return_value = "/tmp/apache-beam-venv"
        mock_virtualenv.return_value = "/dummy_dir/bin/python"

        await hook.start_python_pipeline_async(
            variables=copy.deepcopy(BEAM_VARIABLES_PY),
            py_file=PY_FILE,
            py_options=PY_OPTIONS,
            py_requirements=current_py_requirements,
            py_system_site_packages=current_py_system_site_packages,
        )

        expected_cmd = [
            "/dummy_dir/bin/python",
            "-m",
            PY_FILE,
            f"--runner={DEFAULT_RUNNER}",
            "--output=gs://test/output",
            "--labels=foo=bar",
        ]
        mock_runner.assert_called_once_with(
            ANY,
            cmd=expected_cmd,
            working_directory=None,
            log=ANY,
            process_line_callback=None,
        )
        mock_virtualenv.assert_called_once_with(
            venv_directory=mock.ANY,
            python_bin="python3",
            system_site_packages=current_py_system_site_packages,
            requirements=current_py_requirements,
        )
        mock_create_dir.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(BEAM_STRING.format("run_beam_command"), autospec=True)
    async def test_start_python_pipeline_with_empty_py_requirements_and_without_system_packages(
        self, mock_runner, mocked_beam_version_async
    ):
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)

        with pytest.raises(AirflowException, match=r"Invalid method invocation\."):
            await hook.start_python_pipeline_async(
                variables=copy.deepcopy(BEAM_VARIABLES_PY),
                py_file=PY_FILE,
                py_options=PY_OPTIONS,
                py_requirements=[],
            )

        mock_runner.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("job_class", "command_prefix"),
        [
            (JOB_CLASS, ["java", "-cp", JAR_FILE, JOB_CLASS]),
            (None, ["java", "-jar", JAR_FILE]),
        ],
    )
    @mock.patch("airflow.providers.apache.beam.hooks.beam.BeamAsyncHook.start_pipeline_async", autospec=True)
    async def test_start_java_pipeline_async(self, mock_start_pipeline, job_class, command_prefix):
        variables = copy.deepcopy(BEAM_VARIABLES_JAVA)
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        await hook.start_java_pipeline_async(variables=variables, jar=JAR_FILE, job_class=job_class)

        mock_start_pipeline.assert_called_once_with(
            ANY,
            variables=BEAM_VARIABLES_JAVA_STRING_LABELS,
            command_prefix=command_prefix,
            process_line_callback=None,
        )

    @pytest.mark.asyncio
    async def test_run_beam_command_async_uses_exec_with_argv(self):
        hook = BeamAsyncHook(runner=DEFAULT_RUNNER)
        fake_proc = MagicMock(
            spec=asyncio.subprocess.Process,
            stdout=MagicMock(spec=asyncio.StreamReader),
            stderr=MagicMock(spec=asyncio.StreamReader),
        )
        fake_proc.stdout.readline.return_value = b""
        fake_proc.stderr.readline.return_value = b""
        fake_proc.wait.return_value = 0
        cmd = [
            r"C:\Program Files\Python\python.exe",
            r"C:\Program Files\pipelines\word count.py",
            "--output=gs://test/output",
        ]
        with (
            mock.patch("asyncio.create_subprocess_exec", autospec=True, return_value=fake_proc) as mock_exec,
            mock.patch("asyncio.create_subprocess_shell", autospec=True) as mock_shell,
        ):
            return_code = await hook.run_beam_command_async(cmd=cmd, log=logging.getLogger("beam-test"))

        mock_shell.assert_not_called()
        mock_exec.assert_awaited_once()
        assert mock_exec.await_args.args == tuple(cmd)
        assert mock_exec.await_args.kwargs.get("shell") is None
        assert return_code == 0


class TestProcessFD:
    @pytest.fixture
    def mock_proc(self):
        """Fixture to create a mock subprocess with stdout and stderr."""
        proc = MagicMock(spec=subprocess.Popen)
        proc.stdout = MagicMock(spec=io.BufferedReader)
        proc.stderr = MagicMock(spec=io.BufferedReader)
        return proc

    @pytest.fixture
    def mock_log(self):
        """Fixture for the logger."""
        return MagicMock(spec=logging.Logger)

    def test_invalid_fd_raises_exception(self, mock_proc, mock_log):
        """Should fail with AirflowException if fd is not from the process."""
        invalid_fd = MagicMock(spec=io.BufferedReader)

        with pytest.raises(AirflowException, match="No data in stderr or in stdout."):
            process_fd(mock_proc, invalid_fd, mock_log)

    def test_stdout_logging_flow(self, mock_proc, mock_log):
        """Should read from stdout and log at INFO level."""
        mock_proc.stdout.readline.side_effect = [b"standard output line\n", b""]

        result = process_fd(mock_proc, mock_proc.stdout, mock_log)

        mock_log.info.assert_called_with("standard output line")
        assert result is False

    def test_stderr_logging_flow(self, mock_proc, mock_log):
        """Should read from stderr and log at WARNING level."""
        mock_proc.stderr.readline.side_effect = [b"error line\n", b""]

        process_fd(mock_proc, mock_proc.stderr, mock_log)

        mock_log.warning.assert_called_with("error line")

    def test_callback_triggers_on_job_id_found(self, mock_proc, mock_log):
        """Should execute the callback exactly once when job ID is detected."""
        mock_proc.stdout.readline.side_effect = [b"job log line\n", b""]

        # Mocks for callbacks
        line_cb = MagicMock(spec=callable)
        exists_cb = MagicMock(spec=callable, return_value=True)
        found_cb = MagicMock(spec=callable)

        result = process_fd(
            proc=mock_proc,
            fd=mock_proc.stdout,
            log=mock_log,
            process_line_callback=line_cb,
            is_dataflow_job_id_exist_callback=exists_cb,
            on_dataflow_job_id_found_callback=found_cb,
            on_dataflow_job_id_found_callback_called=False,
        )

        # Assertions
        line_cb.assert_called_with("job log line\n")
        found_cb.assert_called_once()
        mock_log.info.assert_any_call("JOB ID found for dataflow. Calling the callback!")
        assert result is True

    def test_callback_not_called_if_already_flagged(self, mock_proc, mock_log):
        """Should skip callback execution if on_dataflow_job_id_found_callback_called is True."""
        mock_proc.stdout.readline.side_effect = [b"job log line\n", b""]

        exists_cb = MagicMock(spec=callable, return_value=True)
        found_cb = MagicMock(spec=callable)

        result = process_fd(
            proc=mock_proc,
            fd=mock_proc.stdout,
            log=mock_log,
            is_dataflow_job_id_exist_callback=exists_cb,
            on_dataflow_job_id_found_callback=found_cb,
            on_dataflow_job_id_found_callback_called=True,  # Already called
        )

        found_cb.assert_not_called()
        assert result is True

    def test_multi_line_processing(self, mock_proc, mock_log):
        """Ensures all lines are processed until the stream is empty (b"")."""
        mock_proc.stdout.readline.side_effect = [b"line 1\n", b"line 2\n", b""]

        process_fd(mock_proc, mock_proc.stdout, mock_log)

        assert mock_log.info.call_count == 2
        mock_log.info.assert_has_calls([call("line 1"), call("line 2")])

    def test_callback_triggers_on_flushed_unterminated_line(self, mock_proc, mock_log):
        """Should execute the job ID found callback when flushing an unterminated final line."""
        mock_proc.stdout.readline.side_effect = [b"Submitted job: ", b"test-job-id", b""]

        line_cb = MagicMock(spec=callable)
        exists_cb = MagicMock(spec=callable, return_value=True)
        found_cb = MagicMock(spec=callable)

        result = process_fd(
            proc=mock_proc,
            fd=mock_proc.stdout,
            log=mock_log,
            process_line_callback=line_cb,
            is_dataflow_job_id_exist_callback=exists_cb,
            on_dataflow_job_id_found_callback=found_cb,
        )

        line_cb.assert_called_once_with("Submitted job: test-job-id")
        found_cb.assert_called_once_with()
        assert result is True
