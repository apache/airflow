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

import asyncio
import contextlib
import copy
import functools
import json
import os
import select
import shlex
import shutil
import subprocess
import tempfile
import textwrap
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from packaging.version import Version

from airflow.exceptions import AirflowConfigException
from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.common.compat.standard.utils import prepare_virtualenv

if TYPE_CHECKING:
    from airflow.sdk.types import Logger

_APACHE_BEAM_VERSION_SCRIPT = "import apache_beam; print(apache_beam.__version__)"

# Map defined with option names to flag names for boolean options
# that have a destination(dest) in parser.add_argument() different
# from the flag name and whose default value is `None`.
# or other SDK flags that should allow false value
_FLAG_THAT_SETS_FALSE_VALUE = {
    "use_public_ips": "no_use_public_ips",
}

_FLAG_THAT_SETS_FALSE_VALUE_JAVA = {
    "usePublicIps": "usePublicIps=false",  # Allow False flag value for Java SDK
}


class BeamRunnerType:
    """
    Helper class for listing runner types.

    For more information about runners see: https://beam.apache.org/documentation/
    """

    DataflowRunner = "DataflowRunner"
    DirectRunner = "DirectRunner"
    SparkRunner = "SparkRunner"
    FlinkRunner = "FlinkRunner"
    SamzaRunner = "SamzaRunner"
    NemoRunner = "NemoRunner"
    JetRunner = "JetRunner"
    Twister2Runner = "Twister2Runner"


def beam_options_to_args(options: dict) -> list[str]:
    """
    Return a formatted pipeline options from a dictionary of arguments.

    The logic of this method should be compatible with Apache Beam:
    https://github.com/apache/beam/blob/77f57d1fc498592089e32701b45505bbdccccd47/sdks/python/
    apache_beam/options/pipeline_options.py#L260-L268

    WARNING: In case of amending please check the latest main branch implementation!

    :param options: Dictionary with options
    :return: List of arguments
    """
    if not options:
        return []

    args: list[str] = []
    for attr, value in options.items():
        if isinstance(value, bool):
            if value:
                args.append(f"--{attr}")
            elif attr in _FLAG_THAT_SETS_FALSE_VALUE:
                # Capture overriding flags, which have a different dest
                # from the flag name defined in the parser.add_argument
                # Eg: no_use_public_ips, which has the dest=use_public_ips
                # different from flag name
                flag_that_disables_the_option = _FLAG_THAT_SETS_FALSE_VALUE[attr]
                args.append(f"--{flag_that_disables_the_option}")
            elif attr in _FLAG_THAT_SETS_FALSE_VALUE_JAVA:
                # Capture Java flags that should not be skipped by having
                # False value
                false_value_flag = _FLAG_THAT_SETS_FALSE_VALUE_JAVA[attr]
                args.append(f"--{false_value_flag}")
        elif isinstance(value, list):
            args.extend([f"--{attr}={v}" for v in value])
        elif isinstance(value, dict):
            args.append(f"--{attr}={json.dumps(value)}")
        elif value is None:
            # explicitly skip None values,as later they might be passed as string 'None',
            # and override value by default https://github.com/apache/beam/pull/24948
            continue
        else:
            args.append(f"--{attr}={value}")
    return args


def process_fd(
    proc,
    fd,
    log: Logger,
    process_line_callback: Callable[[str], None] | None = None,
    is_dataflow_job_id_exist_callback: Callable[[], bool] | None = None,
    on_dataflow_job_id_found_callback: Callable[[], None] | None = None,
    on_dataflow_job_id_found_callback_called: bool = False,
    partial_lines: dict[Any, bytes] | None = None,
    flush_partial_line: bool = True,
) -> bool:
    """
    Print output to logs.

    :param proc: subprocess.
    :param fd: File descriptor.
    :param process_line_callback: Optional callback which can be used to process
        stdout and stderr to detect job id.
    :param is_dataflow_job_id_exist_callback: Optional callback which can be used in case of dataflow job id
        found
    :param on_dataflow_job_id_found_callback: Optional callback to execute when the dataflow job id found
    :param on_dataflow_job_id_found_callback_called: Flag to keep track if the
        on_dataflow_job_id_found_callback's executed already or not. We must call the callback once.
    :param log: logger.
    :param partial_lines: Line read so far without its newline, per file descriptor. Pass the same
        dict on every call so that a line split across reads of a non-blocking pipe is put back
        together before it is decoded, logged and passed to the callback.
    :param flush_partial_line: Whether to process a line that is still missing its newline when
        there is nothing more to read. Set to False while the subprocess can still complete it.

    Return whether the on_dataflow_job_id_found_callback function's executed or not
    """
    if fd not in (proc.stdout, proc.stderr):
        raise AirflowException("No data in stderr or in stdout.")

    fd_to_log = {proc.stderr: log.warning, proc.stdout: log.info}
    func_log = fd_to_log[fd]
    if partial_lines is None:
        partial_lines = {}

    def process_line(line_raw: bytes) -> None:
        nonlocal on_dataflow_job_id_found_callback_called
        line = line_raw.decode(errors="replace")
        if process_line_callback:
            process_line_callback(line)
        func_log(line.rstrip("\n"))
        if is_dataflow_job_id_exist_callback and is_dataflow_job_id_exist_callback():
            if not on_dataflow_job_id_found_callback_called and on_dataflow_job_id_found_callback:
                log.info("JOB ID found for dataflow. Calling the callback!")
                on_dataflow_job_id_found_callback_called = True
                on_dataflow_job_id_found_callback()

    for chunk in iter(fd.readline, b""):
        line_raw = partial_lines.pop(fd, b"") + chunk
        if not line_raw.endswith(b"\n"):
            partial_lines[fd] = line_raw
            continue
        process_line(line_raw)

    if flush_partial_line and fd in partial_lines:
        process_line(partial_lines.pop(fd))

    return on_dataflow_job_id_found_callback_called


def run_beam_command(
    cmd: list[str],
    log: Logger,
    process_line_callback: Callable[[str], None] | None = None,
    working_directory: str | None = None,
    is_dataflow_job_id_exist_callback: Callable[[], bool] | None = None,
    check_job_id_by_name_callback: Callable[[], bool] | None = None,
    on_dataflow_job_id_found_callback: Callable[[], None] | None = None,
) -> None:
    """
    Run pipeline command in subprocess.

    :param cmd: Parts of the command to be run in subprocess
    :param process_line_callback: Optional callback which can be used to process
        stdout and stderr to detect job id
    :param working_directory: Working directory
    :param is_dataflow_job_id_exist_callback: Optional callback which can be used in case of dataflow job id
        found
    :param on_dataflow_job_id_found_callback: Optional callback to execute when the dataflow job id found
    :param log: logger.
    """
    log.info("Running command: %s", " ".join(shlex.quote(c) for c in cmd))

    proc = subprocess.Popen(
        cmd,
        cwd=working_directory,
        shell=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
    )

    # process_fd() reads a pipe until readline() returns b"". On a blocking pipe that only happens
    # at EOF, so the other pipe is not drained meanwhile and the subprocess deadlocks once it fills.
    # Non-blocking reads can end in the middle of a line, hence partial_lines below.
    if hasattr(os, "set_blocking") and proc.stdout and proc.stderr:
        os.set_blocking(proc.stdout.fileno(), False)
        os.set_blocking(proc.stderr.fileno(), False)

    # Waits for Apache Beam pipeline to complete.
    log.info("Start waiting for Apache Beam process to complete.")
    reads = [fd for fd in (proc.stderr, proc.stdout) if fd is not None]

    on_dataflow_job_id_found_callback_called = False
    partial_lines: dict[Any, bytes] = {}
    while True:
        # Wait for at least one available fd.
        readable_fds, _, _ = select.select(reads, [], [], 5)
        if not readable_fds:
            if check_job_id_by_name_callback and check_job_id_by_name_callback():
                return
            log.info("Waiting for Apache Beam process to complete.")
            continue

        for readable_fd in readable_fds:
            on_dataflow_job_id_found_callback_called = process_fd(
                proc,
                readable_fd,
                log,
                process_line_callback,
                is_dataflow_job_id_exist_callback,
                on_dataflow_job_id_found_callback,
                on_dataflow_job_id_found_callback_called,
                partial_lines=partial_lines,
                flush_partial_line=False,
            )

        if proc.poll() is not None:
            break

    # Corner case: check if more output was created between the last read and the process termination
    for readable_fd in reads:
        on_dataflow_job_id_found_callback_called = process_fd(
            proc,
            readable_fd,
            log,
            process_line_callback,
            is_dataflow_job_id_exist_callback,
            on_dataflow_job_id_found_callback,
            on_dataflow_job_id_found_callback_called,
            partial_lines=partial_lines,
        )

    log.info("Process exited with return code: %s", proc.returncode)

    if proc.returncode != 0:
        raise AirflowException(f"Apache Beam process failed with return code {proc.returncode}")

    if check_job_id_by_name_callback and not (
        is_dataflow_job_id_exist_callback and is_dataflow_job_id_exist_callback()
    ):
        check_job_id_by_name_callback()


class BeamHook(BaseHook):
    """
    Hook for Apache Beam.

    All the methods in the hook where project_id is used must be called with
    keyword arguments rather than positional.

    :param runner: Runner type
    """

    def __init__(
        self,
        runner: str,
    ) -> None:
        self.runner = runner
        super().__init__()

    def _start_pipeline(
        self,
        variables: dict,
        command_prefix: list[str],
        process_line_callback: Callable[[str], None] | None = None,
        working_directory: str | None = None,
        is_dataflow_job_id_exist_callback: Callable[[], bool] | None = None,
        check_job_id_by_name_callback: Callable[[], bool] | None = None,
        on_dataflow_job_id_found_callback: Callable[[], None] | None = None,
    ) -> None:
        cmd = [*command_prefix, f"--runner={self.runner}"]
        if variables:
            cmd.extend(beam_options_to_args(variables))
        run_beam_command(
            cmd=cmd,
            process_line_callback=process_line_callback,
            working_directory=working_directory,
            log=self.log,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            check_job_id_by_name_callback=check_job_id_by_name_callback,
            on_dataflow_job_id_found_callback=on_dataflow_job_id_found_callback,
        )

    def start_python_pipeline(
        self,
        variables: dict,
        py_file: str,
        py_options: list[str],
        py_interpreter: str = "python3",
        py_requirements: list[str] | None = None,
        py_system_site_packages: bool = False,
        process_line_callback: Callable[[str], None] | None = None,
        is_dataflow_job_id_exist_callback: Callable[[], bool] | None = None,
        check_job_id_by_name_callback: Callable[[], bool] | None = None,
        on_dataflow_job_id_found_callback: Callable[[], None] | None = None,
    ):
        """
        Start Apache Beam python pipeline.

        :param variables: Variables passed to the pipeline.
        :param py_file: Path to the python file to execute.
        :param py_options: Additional options.
        :param py_interpreter: Python version of the Apache Beam pipeline.
            If None, this defaults to the python3.
            To track python versions supported by beam and related
            issues check: https://issues.apache.org/jira/browse/BEAM-1251
        :param py_requirements: Additional python package(s) to install.
            If a value is passed to this parameter, a new virtual environment has been created with
            additional packages installed.

            You could also install the apache-beam package if it is not installed on your system, or you want
            to use a different version.
        :param py_system_site_packages: Whether to include system_site_packages in your virtualenv.
            See virtualenv documentation for more information.

            This option is only relevant if the ``py_requirements`` parameter is not None.
        :param process_line_callback: (optional) Callback that can be used to process each line of
            the stdout and stderr file descriptors.
        :param is_dataflow_job_id_exist_callback: (optional) callback which can be used in case of
            dataflow job id found
        :param on_dataflow_job_id_found_callback: (optional) callback to execute when the dataflow
            job id found
        """
        if "labels" in variables:
            variables["labels"] = [f"{key}={value}" for key, value in variables["labels"].items()]

        with contextlib.ExitStack() as exit_stack:
            if py_requirements is not None:
                if not py_requirements and not py_system_site_packages:
                    warning_invalid_environment = textwrap.dedent(
                        """\
                        Invalid method invocation. You have disabled inclusion of system packages and empty
                        list required for installation, so it is not possible to create a valid virtual
                        environment. In the virtual environment, apache-beam package must be installed for
                        your job to be executed.

                        To fix this problem:
                        * install apache-beam on the system, then set parameter py_system_site_packages
                          to True,
                        * add apache-beam to the list of required packages in parameter py_requirements.
                        """
                    )
                    raise AirflowException(warning_invalid_environment)
                tmp_dir = exit_stack.enter_context(tempfile.TemporaryDirectory(prefix="apache-beam-venv"))
                py_interpreter = prepare_virtualenv(
                    venv_directory=tmp_dir,
                    python_bin=py_interpreter,
                    system_site_packages=py_system_site_packages,
                    requirements=py_requirements,
                )

            command_prefix = [py_interpreter, *py_options, py_file]

            beam_version = (
                subprocess.check_output([py_interpreter, "-c", _APACHE_BEAM_VERSION_SCRIPT]).decode().strip()
            )
            self.log.info("Beam version: %s", beam_version)
            impersonate_service_account = variables.get("impersonate_service_account")
            if impersonate_service_account:
                if Version(beam_version) < Version("2.39.0"):
                    raise AirflowException(
                        "The impersonateServiceAccount option requires Apache Beam 2.39.0 or newer."
                    )
            self._start_pipeline(
                variables=variables,
                command_prefix=command_prefix,
                process_line_callback=process_line_callback,
                is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
                check_job_id_by_name_callback=check_job_id_by_name_callback,
                on_dataflow_job_id_found_callback=on_dataflow_job_id_found_callback,
            )

    def start_java_pipeline(
        self,
        variables: dict,
        jar: str,
        job_class: str | None = None,
        process_line_callback: Callable[[str], None] | None = None,
        is_dataflow_job_id_exist_callback: Callable[[], bool] | None = None,
        check_job_id_by_name_callback: Callable[[], bool] | None = None,
        on_dataflow_job_id_found_callback: Callable[[], None] | None = None,
    ) -> None:
        """
        Start Apache Beam Java pipeline.

        :param variables: Variables passed to the job.
        :param jar: Name of the jar for the pipeline
        :param job_class: Name of the java class for the pipeline.
        :param process_line_callback: (optional) Callback that can be used to process each line of
            the stdout and stderr file descriptors.
        :param is_dataflow_job_id_exist_callback: (optional) callback which can be used in case of
            dataflow job id found
        :param on_dataflow_job_id_found_callback: (optional) callback to execute when the dataflow
            job id found
        """
        if "labels" in variables:
            variables["labels"] = json.dumps(variables["labels"], separators=(",", ":"))

        command_prefix = ["java", "-cp", jar, job_class] if job_class else ["java", "-jar", jar]
        self._start_pipeline(
            variables=variables,
            command_prefix=command_prefix,
            process_line_callback=process_line_callback,
            is_dataflow_job_id_exist_callback=is_dataflow_job_id_exist_callback,
            check_job_id_by_name_callback=check_job_id_by_name_callback,
            on_dataflow_job_id_found_callback=on_dataflow_job_id_found_callback,
        )

    def start_go_pipeline(
        self,
        variables: dict,
        go_file: str,
        process_line_callback: Callable[[str], None] | None = None,
        should_init_module: bool = False,
    ) -> None:
        """
        Start Apache Beam Go pipeline with a source file.

        :param variables: Variables passed to the job.
        :param go_file: Path to the Go file with your beam pipeline.
        :param process_line_callback: (optional) Callback that can be used to process each line of
            the stdout and stderr file descriptors.
        :param should_init_module: If False (default), will just execute a `go run` command. If True, will
            init a module and dependencies with a ``go mod init`` and ``go mod tidy``, useful when pulling
            source with GCSHook.
        :return:
        """
        if shutil.which("go") is None:
            raise AirflowConfigException(
                "You need to have Go installed to run beam go pipeline. See https://go.dev/doc/install "
                "installation guide. If you are running airflow in Docker see more info at "
                "'https://airflow.apache.org/docs/docker-stack/recipes.html'."
            )

        try:
            from airflow.providers.google.go_module_utils import init_module, install_dependencies
        except ImportError:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(
                "Failed to import apache-airflow-google-provider. To start a go pipeline, please install the"
                " google provider."
            )

        if "labels" in variables:
            variables["labels"] = json.dumps(variables["labels"], separators=(",", ":"))

        working_directory = os.path.dirname(go_file)
        basename = os.path.basename(go_file)

        if should_init_module:
            init_module("main", working_directory)
            install_dependencies(working_directory)

        command_prefix = ["go", "run", basename]
        self._start_pipeline(
            variables=variables,
            command_prefix=command_prefix,
            process_line_callback=process_line_callback,
            working_directory=working_directory,
        )

    def start_go_pipeline_with_binary(
        self,
        variables: dict,
        launcher_binary: str,
        worker_binary: str,
        process_line_callback: Callable[[str], None] | None = None,
    ) -> None:
        """
        Start Apache Beam Go pipeline with an executable binary.

        :param variables: Variables passed to the job.
        :param launcher_binary: Path to the binary compiled for the launching platform.
        :param worker_binary: Path to the binary compiled for the worker platform.
        :param process_line_callback: (optional) Callback that can be used to process each line of
            the stdout and stderr file descriptors.
        """
        job_variables = copy.deepcopy(variables)

        if "labels" in job_variables:
            job_variables["labels"] = json.dumps(job_variables["labels"], separators=(",", ":"))

        job_variables["worker_binary"] = worker_binary

        command_prefix = [launcher_binary]

        self._start_pipeline(
            variables=job_variables,
            command_prefix=command_prefix,
            process_line_callback=process_line_callback,
        )


class BeamAsyncHook(BeamHook):
    """
    Asynchronous hook for Apache Beam.

    :param runner: Runner type.
    """

    def __init__(
        self,
        runner: str,
    ) -> None:
        self.runner = runner
        super().__init__(runner=self.runner)

    @staticmethod
    async def _create_tmp_dir(prefix: str) -> str:
        """Create temporary directory."""
        # Creating separate thread to create temporary directory
        loop = asyncio.get_running_loop()
        partial_func = functools.partial(tempfile.mkdtemp, prefix=prefix)
        tmp_dir = await loop.run_in_executor(None, partial_func)
        return tmp_dir

    @staticmethod
    async def _cleanup_tmp_dir(tmp_dir: str) -> None:
        """
        Delete temporary directory after finishing work with it.

        Is uses `rmtree` method to recursively remove the temporary directory.
        """
        shutil.rmtree(tmp_dir)

    @staticmethod
    async def _beam_version(py_interpreter: str) -> str:
        start_error: OSError | None = None
        returncode: int | None
        try:
            proc = await asyncio.create_subprocess_exec(
                py_interpreter,
                "-c",
                _APACHE_BEAM_VERSION_SCRIPT,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as e:
            start_error = e
            stdout, stderr, returncode = b"", str(e).encode(), 1
        else:
            stdout, stderr = await proc.communicate()
            returncode = proc.returncode
        if returncode != 0:
            msg = (
                f"Unable to retrieve Apache Beam version, return code {returncode}."
                f"\nstdout: {stdout.decode()}\nstderr: {stderr.decode()}"
            )
            raise AirflowException(msg) from start_error
        return stdout.decode().strip()

    async def start_python_pipeline_async(
        self,
        variables: dict,
        py_file: str,
        py_options: list[str] | None = None,
        py_interpreter: str = "python3",
        py_requirements: list[str] | None = None,
        py_system_site_packages: bool = False,
        process_line_callback: Callable[[str], None] | None = None,
    ):
        """
        Start Apache Beam python pipeline.

        :param variables: Variables passed to the pipeline.
        :param py_file: Path to the python file to execute.
        :param py_options: Additional options.
        :param py_interpreter: Python version of the Apache Beam pipeline.
            If None, this defaults to the python3.
            To track python versions supported by beam and related
            issues check: https://issues.apache.org/jira/browse/BEAM-1251
        :param py_requirements: Additional python package(s) to install.
            If a value is passed to this parameter, a new virtual environment has been created with
            additional packages installed.
            You could also install the apache-beam package if it is not installed on your system, or you want
            to use a different version.
        :param py_system_site_packages: Whether to include system_site_packages in your virtualenv.
            See virtualenv documentation for more information.
            This option is only relevant if the ``py_requirements`` parameter is not None.
        :param process_line_callback: Optional callback which can be used to process
            stdout and stderr to detect job id
        """
        py_options = py_options or []
        if "labels" in variables:
            variables["labels"] = [f"{key}={value}" for key, value in variables["labels"].items()]

        # Creating temporary directory
        tmp_dir = await self._create_tmp_dir(prefix="apache-beam-venv")

        async with contextlib.AsyncExitStack() as exit_stack:
            if py_requirements is not None:
                if not py_requirements and not py_system_site_packages:
                    warning_invalid_environment = textwrap.dedent(
                        """\
                        Invalid method invocation. You have disabled inclusion of system packages and empty
                        list required for installation, so it is not possible to create a valid virtual
                        environment. In the virtual environment, apache-beam package must be installed for
                        your job to be executed.

                        To fix this problem:
                        * install apache-beam on the system, then set parameter py_system_site_packages
                          to True,
                        * add apache-beam to the list of required packages in parameter py_requirements.
                        """
                    )
                    raise AirflowException(warning_invalid_environment)

                # Pushing asynchronous callback to ensure the cleanup of the temporary
                # directory when the asynchronous context is exited
                exit_stack.push_async_callback(self._cleanup_tmp_dir, tmp_dir)

                py_interpreter = prepare_virtualenv(
                    venv_directory=tmp_dir,
                    python_bin=py_interpreter,
                    system_site_packages=py_system_site_packages,
                    requirements=py_requirements,
                )
            command_prefix: list[str] = [py_interpreter, *py_options, py_file]
            beam_version = await self._beam_version(py_interpreter)
            self.log.info("Beam version: %s", beam_version)
            impersonate_service_account = variables.get("impersonate_service_account")
            if impersonate_service_account:
                if Version(beam_version) < Version("2.39.0"):
                    raise AirflowException(
                        "The impersonateServiceAccount option requires Apache Beam 2.39.0 or newer."
                    )
            return_code = await self.start_pipeline_async(
                variables=variables,
                command_prefix=command_prefix,
                process_line_callback=process_line_callback,
            )
            return return_code

    async def start_java_pipeline_async(
        self,
        variables: dict,
        jar: str,
        job_class: str | None = None,
        process_line_callback: Callable[[str], None] | None = None,
    ):
        """
        Start Apache Beam Java pipeline.

        :param variables: Variables passed to the job.
        :param jar: Name of the jar for the pipeline.
        :param job_class: Name of the java class for the pipeline.
        :param process_line_callback: Optional callback which can be used to process
            stdout and stderr to detect job id
        :return: Beam command execution return code.
        """
        if "labels" in variables:
            variables["labels"] = json.dumps(variables["labels"], separators=(",", ":"))

        command_prefix = ["java", "-cp", jar, job_class] if job_class else ["java", "-jar", jar]
        return_code = await self.start_pipeline_async(
            variables=variables,
            command_prefix=command_prefix,
            process_line_callback=process_line_callback,
        )
        return return_code

    async def start_pipeline_async(
        self,
        variables: dict,
        command_prefix: list[str],
        working_directory: str | None = None,
        process_line_callback: Callable[[str], None] | None = None,
    ) -> int:
        cmd = [*command_prefix, f"--runner={self.runner}"]
        if variables:
            cmd.extend(beam_options_to_args(variables))
        return await self.run_beam_command_async(
            cmd=cmd,
            working_directory=working_directory,
            log=self.log,
            process_line_callback=process_line_callback,
        )

    async def run_beam_command_async(
        self,
        cmd: list[str],
        log: Logger,
        working_directory: str | None = None,
        process_line_callback: Callable[[str], None] | None = None,
    ) -> int:
        """
        Run pipeline command in subprocess.

        :param cmd: Parts of the command to be run in subprocess
        :param working_directory: Working directory
        :param log: logger
        :param process_line_callback: Optional callback which can be used to process
            stdout and stderr to detect job id
        """
        log.info("Running command: %s", " ".join(shlex.quote(c) for c in cmd))

        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=working_directory,
        )
        # Waits for Apache Beam pipeline to complete.
        log.info("Start waiting for Apache Beam process to complete.")

        # Creating separate threads for stdout and stderr
        stdout_task = asyncio.create_task(self.read_logs(process.stdout, process_line_callback))
        stderr_task = asyncio.create_task(self.read_logs(process.stderr, process_line_callback))

        # Waiting for the both tasks to complete
        await asyncio.gather(stdout_task, stderr_task)

        # Wait for the process to complete and return return_code
        return_code = await process.wait()
        log.info("Process exited with return code: %s", return_code)

        if return_code != 0:
            raise AirflowException(f"Apache Beam process failed with return code {return_code}")
        return return_code

    async def read_logs(
        self,
        stream_reader,
        process_line_callback: Callable[[str], None] | None = None,
    ):
        while True:
            line = await stream_reader.readline()
            if not line:
                break
            decoded_line = line.decode().strip()
            if process_line_callback:
                process_line_callback(decoded_line)
            self.log.info(decoded_line)
