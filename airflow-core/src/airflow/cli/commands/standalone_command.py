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
import json
import logging
import os
import signal
import socket
import subprocess
import threading
import time
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx2
import psutil
from termcolor import colored

from airflow.api_fastapi.app import create_auth_manager
from airflow.configuration import AIRFLOW_HOME, conf
from airflow.executors import executor_constants
from airflow.executors.base_executor import get_execution_api_server_url
from airflow.executors.executor_loader import ExecutorLoader
from airflow.jobs.dag_processor_job_runner import DagProcessorJobRunner
from airflow.jobs.job import most_recent_job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.jobs.triggerer_job_runner import TriggererJobRunner
from airflow.utils import db
from airflow.utils.providers_configuration_loader import providers_configuration_loaded

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.jobs.base_job_runner import BaseJobRunner

FORCE_COLOR = bool(os.environ.get("FORCE_COLOR", ""))
NO_COLOR = bool(os.environ.get("NO_COLOR", ""))

REFRESH_INTERVAL_ENV_VAR = "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL"
TOKEN_FILE_ENV_VAR = "AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE"


class StandaloneCommand:
    """
    Runs all components of Airflow under a single parent process.

    Useful for local development.
    """

    @classmethod
    def entrypoint(cls, args):
        """CLI entrypoint, called by the main CLI system."""
        StandaloneCommand().run()

    def __init__(self):
        self.subcommands = {}
        self.output_queue = deque()
        self.ready_time = None
        self.ready_delay = 3
        self.api_server_port = None

    @providers_configuration_loaded
    def run(self):
        self.print_output("standalone", "Starting Airflow Standalone")
        # Silence built-in logging at INFO
        logging.getLogger("").setLevel(logging.WARNING)
        # Startup checks and prep
        self.api_server_port = conf.getint("api", "port")
        env = self.calculate_env()
        self.find_user_info()
        self.initialize_database()
        processor_uses_api = conf.getboolean("dag_processor", "use_execution_api")
        # Set up commands to run
        self.subcommands["scheduler"] = SubCommand(
            self,
            name="scheduler",
            command=["scheduler"],
            env=env,
        )
        self.subcommands["dag-processor"] = SubCommand(
            self,
            name="dag-processor",
            command=["dag-processor"],
            env=self.provision_dag_processor(env) if processor_uses_api else env,
            can_start=self.is_execution_api_ready if processor_uses_api else None,
        )
        self.subcommands["api-server"] = SubCommand(
            self,
            name="api-server",
            command=["api-server"],
            env=env,
        )
        self.subcommands["triggerer"] = SubCommand(
            self,
            name="triggerer",
            command=["triggerer"],
            env=env,
        )

        previous_handlers: dict[int, Any] = {}
        shown_ready = False
        try:
            # Components run in their own sessions, so SIGTERM or SIGHUP (closing the terminal) only
            # reaches this process. Shut them down as on Ctrl-C instead of leaving them running.
            for signum in (signal.SIGTERM, signal.SIGHUP):
                previous_handlers[signum] = signal.signal(signum, self._interrupt)
            # Run subcommand threads
            for command in self.subcommands.values():
                command.start()
            # Run output loop
            while True:
                # Print all the current lines onto the screen
                self.update_output()
                # Print info banner when all components are ready and the
                # delay has passed
                if not self.ready_time and self.is_ready():
                    self.ready_time = time.monotonic()
                if (
                    not shown_ready
                    and self.ready_time
                    and time.monotonic() - self.ready_time > self.ready_delay
                ):
                    self.print_ready()
                    shown_ready = True
                # Ensure we idle-sleep rather than fast-looping
                time.sleep(0.1)
        except KeyboardInterrupt:
            pass
        finally:
            # Also on errors, such as printing to a closed terminal or pipe: the components would
            # otherwise keep running, and keep this process alive, with nothing left to stop them.
            self.stop_components()
            # Print what the components logged while shutting down. Output may be gone, and
            # another interrupt only skips it: everything is stopped by now.
            with contextlib.suppress(OSError, KeyboardInterrupt):
                self.update_output()
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
        self._print_shutdown_output("Complete")

    def stop_components(self):
        """
        Stop every component and wait for it to exit.

        A component still running after ``[core] killed_task_cleanup_time`` seconds, or when interrupted
        again, is killed. The scheduler waits for running tasks to finish when it stops.
        """
        self._print_shutdown_output("Shutting down components")
        try:
            for commands in self._get_stop_groups():
                for command in commands:
                    command.stop()
                deadline = time.monotonic() + conf.getfloat("core", "killed_task_cleanup_time")
                for command in commands:
                    command.join(max(0.0, deadline - time.monotonic()))
        except KeyboardInterrupt:
            # Kill them all: some may not have been stopped yet, and before Python 3.13 an
            # interrupted Thread.join() can mark a running thread as stopped.
            alive = list(self.subcommands.values())
        else:
            alive = [command for command in self.subcommands.values() if command.is_alive()]
        if not alive:
            return
        self._print_shutdown_output(f"Killing {', '.join(command.name for command in alive)}")
        for command in alive:
            command.kill()
        # Everything has been killed, so another interrupt only skips waiting for it.
        with contextlib.suppress(KeyboardInterrupt):
            for command in alive:
                command.join()

    def _get_stop_groups(self) -> list[list[SubCommand]]:
        """Return the components in the order to stop them; those in one group stop together."""
        commands = list(self.subcommands.values())
        if not conf.getboolean("dag_processor", "use_execution_api"):
            return [commands]
        # The processor ends its Job through the API server. Without that, the next start waits for the
        # Job's heartbeat to expire.
        processor = self.subcommands["dag-processor"]
        return [[processor], [command for command in commands if command is not processor]]

    def _print_shutdown_output(self, output: str) -> None:
        # Shutdown must go on when the terminal or pipe that output goes to is gone.
        with contextlib.suppress(OSError):
            self.print_output("standalone", output)

    @staticmethod
    def _interrupt(signum, frame):
        raise KeyboardInterrupt

    def update_output(self):
        """Drains the output queue and prints its contents to the screen."""
        while self.output_queue:
            # Extract info
            name, line = self.output_queue.popleft()
            # Make line printable
            line_str = line.decode("utf8").strip()
            self.print_output(name, line_str)

    def print_output(self, name: str, output):
        """
        Print an output line with name and colouring.

        You can pass multiple lines to output if you wish; it will be split for you.
        """
        color: dict[str, str] = {
            "api-server": "magenta",
            "scheduler": "blue",
            "dag-processor": "yellow",
            "dag-processor-token": "yellow",
            "triggerer": "cyan",
            "standalone": "white",
        }
        colorised_name = colored(
            f"{name:10}", color.get(name, "white"), no_color=NO_COLOR, force_color=FORCE_COLOR
        )
        for line in output.splitlines():
            print(f"{colorised_name} | {line.strip()}")

    def print_error(self, name: str, output):
        """
        Print an error message to the console.

        This is the same as print_output but with the text red
        """
        self.print_output(name, colored(output, "red"))

    def calculate_env(self):
        """
        Works out the environment variables needed to run subprocesses.

        We override some settings as part of being standalone.
        """
        env = dict(os.environ)

        # Make sure we're using a local executor flavour
        executor_class, _ = ExecutorLoader.import_default_executor_cls()
        if not executor_class.is_local:
            self.print_output("standalone", "Forcing executor to LocalExecutor")
            env["AIRFLOW__CORE__EXECUTOR"] = executor_constants.LOCAL_EXECUTOR

        # Make sure we're using SimpleAuthManager
        simple_auth_manager_classpath = (
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )
        if conf.get("core", "auth_manager") != simple_auth_manager_classpath:
            self.print_output("standalone", "Forcing auth manager to SimpleAuthManager")
            env["AIRFLOW__CORE__AUTH_MANAGER"] = simple_auth_manager_classpath
            os.environ["AIRFLOW__CORE__AUTH_MANAGER"] = simple_auth_manager_classpath  # also in this process!

        # A new Dag file is found only when its bundle refreshes, every few minutes by default. Have the
        # Dag processor refresh the Dags folder each time it checks whether any bundle is due.
        if self.uses_default_dag_discovery():
            refresh_interval = conf.getint("dag_processor", "bundle_refresh_check_interval")
            self.print_output(
                "standalone",
                f"Checking for new Dag files every {refresh_interval} seconds "
                "(set [dag_processor] refresh_interval to change this)",
            )
            env[REFRESH_INTERVAL_ENV_VAR] = str(refresh_interval)

        return env

    def uses_default_dag_discovery(self) -> bool:
        """
        Check that the user left the Dags folder bundle and its refresh interval at their defaults.

        The generated airflow.cfg writes out every default, so a value equal to the default counts as
        unset there; an environment variable counts as a choice whatever its value. Other bundles are
        left alone, since refreshing a remote bundle fetches from it.
        """
        if REFRESH_INTERVAL_ENV_VAR in os.environ:
            return False
        if conf.get("dag_processor", "refresh_interval") != conf.get_default_value(
            "dag_processor", "refresh_interval"
        ):
            return False
        default_bundles = json.loads(conf.get_default_value("dag_processor", "dag_bundle_config_list"))
        return conf.getjson("dag_processor", "dag_bundle_config_list") == default_bundles

    def find_user_info(self):
        if conf.get("core", "simple_auth_manager_all_admins").lower() == "true":
            # If we have no auth anyways, no need to print or do anything
            return
        if conf.get("core", "simple_auth_manager_users") != "admin:admin":
            self.print_output(
                "standalone",
                "Not outputting user passwords - `[core] simple_auth_manager_users` is already set.",
            )
            return

        am = create_auth_manager()

        password_file = am.get_generated_password_file()
        if os.path.exists(password_file):
            self.print_output(
                "standalone",
                f"Password for the admin user has been previously generated in {password_file}. Not echoing it here.",
            )
            return

        # this generates the password and prints it
        am.init()

    def initialize_database(self):
        """Make sure all the tables are created."""
        # Set up DB tables
        self.print_output("standalone", "Checking database is initialized")
        db.initdb()
        self.print_output("standalone", "Database ready")

    def provision_dag_processor(self, env: dict[str, str]) -> dict[str, str]:
        """
        Set up what a Dag processor using the Execution API needs, and return its environment.

        A token file the user configured is left to whatever issues it.
        """
        self._run_setup_command(["dag-processor-sync-bundles"], env)
        token_file = conf.get("dag_processor", "execution_api_token_file", fallback=None)
        if not token_file:
            token_file = str(Path(AIRFLOW_HOME) / "standalone_dag_processor.jwt")
            issue_token = ["dag-processor-token", "--token-file", token_file]
            self._run_setup_command(issue_token, env)
            self.subcommands["dag-processor-token"] = SubCommand(
                self, name="dag-processor-token", command=[*issue_token, "--rotate"], env=env
            )
        self.print_output(
            "standalone",
            f"The Dag processor starts once the Execution API responds at {get_execution_api_server_url()}",
        )
        return {**env, TOKEN_FILE_ENV_VAR: token_file}

    @staticmethod
    def _run_setup_command(command: list[str], env: dict[str, str]) -> None:
        returncode = subprocess.run(["airflow", *command], env=env, check=False).returncode
        if returncode:
            raise SystemExit(
                f"Could not set up the Dag processor: `airflow {' '.join(command)}` "
                f"exited with code {returncode}. Its output is above."
            )

    @staticmethod
    def is_execution_api_ready() -> bool:
        """Check that the Execution API answers at the URL the Dag processor will use."""
        try:
            # Certificates are left to the processor, which reports a bad one instead of never starting.
            response = httpx2.get(
                f"{get_execution_api_server_url().rstrip('/')}/health", timeout=1, verify=False
            )
        except httpx2.HTTPError:
            return False
        return response.is_success

    def is_ready(self):
        """
        Detect when all Airflow components are ready to serve.

        Ready means the API server accepts connections and the scheduler, Dag
        processor and triggerer are all heartbeating.
        """
        return (
            self.port_open(self.api_server_port)
            and self.job_running(SchedulerJobRunner)
            and self.job_running(DagProcessorJobRunner)
            and self.job_running(TriggererJobRunner)
        )

    def port_open(self, port):
        """
        Check if the given port is listening on the local machine.

        Used to tell if the API server is alive.
        """
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(1)
            sock.connect(("127.0.0.1", port))
            sock.close()
        except (OSError, ValueError):
            # Any exception means the socket is not available
            return False
        return True

    def job_running(self, job_runner_class: type[BaseJobRunner]):
        """
        Check if the given job name is running and heartbeating correctly.

        Used to tell if a component is alive.
        """
        recent = most_recent_job(job_runner_class.job_type)
        if not recent:
            return False
        return recent.is_alive()

    def print_ready(self):
        """
        Print the banner shown when Airflow is ready to go.

        Include with login details.
        """
        self.print_output("standalone", "")
        self.print_output("standalone", "Airflow is ready")
        self.print_output(
            "standalone",
            "Airflow Standalone is for development purposes only. Do not use this in production!",
        )
        self.print_output("standalone", "")


class SubCommand(threading.Thread):
    """
    Execute a subcommand on another thread.

    Thread that launches a process and then streams its output back to the main
    command. We use threads to avoid using select() and raw filehandles, and the
    complex logic that brings doing line buffering.

    If the process exits before :meth:`stop` is called, it is reaped and started
    again after an exponential backoff, which resets once a run lasts long enough.

    Each process runs in its own session, so that when it dies the children it
    leaves behind (executor workers, task runners, the trigger runner) can be killed with it.
    Otherwise they would keep running and keep its output pipe open.

    :param can_start: If given, polled before every start until it returns ``True``.
    """

    start_poll_seconds = 0.5
    restart_backoff_initial = 1.0
    restart_backoff_max = 60.0
    stable_run_seconds = 60.0
    # How long children may keep running after the process exits during stop().
    stop_grace_seconds = 10.0

    def __init__(
        self,
        parent,
        name: str,
        command: list[str],
        env: dict[str, str],
        can_start: Callable[[], bool] | None = None,
    ):
        super().__init__()
        self.parent = parent
        self.name = name
        self.command = command
        self.env = env
        self.can_start = can_start
        self.process: subprocess.Popen[bytes] | None = None
        self._stopping = threading.Event()
        # Guards spawning against stop(), so no process is started after stop() returns.
        self._lock = threading.Lock()

    def run(self):
        """Run the process, capture its output to a queue, and restart it if it exits."""
        backoff = self.restart_backoff_initial
        while True:
            while self.can_start is not None and not self.can_start():
                if self._stopping.wait(self.start_poll_seconds):
                    return
            with self._lock:
                if self._stopping.is_set():
                    return
                process = subprocess.Popen(
                    ["airflow", *self.command],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    env=self.env,
                    start_new_session=True,
                )
                self.process = process
            started = time.monotonic()
            reader = threading.Thread(target=self._forward_output, args=(process.stdout,), daemon=True)
            reader.start()
            returncode = process.wait()
            if self._stopping.is_set():
                reader.join(self.stop_grace_seconds)
            with self._lock:
                self._kill_session()
                # Once the session is gone its ID can be reused, so stop() must not signal it later.
                self.process = None
            reader.join()
            if self._stopping.is_set():
                return
            if time.monotonic() - started >= self.stable_run_seconds:
                backoff = self.restart_backoff_initial
            self.parent.output_queue.append(
                (self.name, f"{self._describe_exit(returncode)}, restarting in {backoff:g}s".encode())
            )
            if self._stopping.wait(backoff):
                return
            backoff = min(backoff * 2, self.restart_backoff_max)

    def _forward_output(self, stdout) -> None:
        for line in stdout:
            self.parent.output_queue.append((self.name, line))

    def _signal_process_group(self, signum: int) -> None:
        """Signal the process and every descendant that is still in its process group."""
        if self.process is None:
            return
        # macOS reports EPERM instead of ESRCH when only zombies are left in the group.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self.process.pid, signum)

    def _kill_session(self) -> None:
        """
        SIGKILL the process and every descendant that is still in its session.

        Killing its process group is not enough: task runners move to process groups of their own,
        but stay in the session ``start_new_session`` created, whose ID is the process's PID.
        """
        if self.process is None:
            return
        session_id = self.process.pid
        signalled: set[int] = set()
        # Scan until nothing new turns up: a process that forks during a scan can create a child whose
        # PID the scan has already passed. Processes already signalled are not waited for: one may be
        # still dying, unkillable, or stuck in uninterruptible I/O.
        while pids := set(self._find_live_session_pids(session_id)) - signalled:
            for pid in pids:
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(pid, signal.SIGKILL)
            signalled |= pids

    @staticmethod
    def _find_live_session_pids(session_id: int) -> list[int]:
        """PIDs in the session, except zombies: they are dead already, and stay listed until reaped."""
        pids = []
        for process in psutil.process_iter(["status"]):
            # The process may be gone already, or belong to another user.
            with contextlib.suppress(ProcessLookupError, PermissionError):
                if process.info["status"] != psutil.STATUS_ZOMBIE and os.getsid(process.pid) == session_id:
                    pids.append(process.pid)
        return pids

    @staticmethod
    def _describe_exit(returncode: int) -> str:
        if returncode < 0:
            try:
                return f"Killed by {signal.Signals(-returncode).name}"
            except ValueError:
                return f"Killed by signal {-returncode}"
        return f"Exited with code {returncode}"

    def stop(self):
        """Call to stop this process (and thus this thread)."""
        with self._lock:
            self._stopping.set()
            # The process group no longer receives the terminal's Ctrl-C, so send it the same SIGINT.
            # Not SIGTERM: executor workers ignore SIGINT and are stopped by their component, but
            # SIGTERM kills them, possibly holding a shared queue lock that then hangs the component.
            self._signal_process_group(signal.SIGINT)

    def kill(self):
        """Kill this process and whatever is left in its session, and stop restarting it."""
        with self._lock:
            self._stopping.set()
            self._kill_session()


# Alias for use in the CLI parser
standalone = StandaloneCommand.entrypoint
