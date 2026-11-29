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

import json
import logging
import os
import socket
import subprocess
import threading
import time
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING

from termcolor import colored

from airflow.api_fastapi.app import create_auth_manager
from airflow.configuration import AIRFLOW_HOME, conf
from airflow.executors import executor_constants
from airflow.executors.executor_loader import ExecutorLoader
from airflow.jobs.dag_processor_job_runner import DagProcessorJobRunner
from airflow.jobs.job import most_recent_job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.jobs.triggerer_job_runner import TriggererJobRunner
from airflow.utils import db
from airflow.utils.providers_configuration_loader import providers_configuration_loaded

if TYPE_CHECKING:
    from airflow.jobs.base_job_runner import BaseJobRunner

FORCE_COLOR = bool(os.environ.get("FORCE_COLOR", ""))
NO_COLOR = bool(os.environ.get("NO_COLOR", ""))

REFRESH_INTERVAL_ENV_VAR = "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL"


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
        self.restart_delay = 5

    @providers_configuration_loaded
    def run(self):
        self.print_output("standalone", "Starting Airflow Standalone")
        # Silence built-in logging at INFO
        logging.getLogger("").setLevel(logging.WARNING)
        # Startup checks and prep
        env = self.calculate_env()
        self.find_user_info()
        self.initialize_database()
        processor_env = self.prepare_dag_processor(env)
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
            env=processor_env,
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

        # Run subcommand threads
        running = {name: command for name, command in self.subcommands.items() if name != "dag-processor"}
        for command in running.values():
            command.start()
        # The processor exits when the API retires its registration and expects to be started again.
        restartable = {"dag-processor", "dag-processor-token"}
        restart_at: dict[str, float] = {}
        # Run output loop
        shown_ready = False
        try:
            while True:
                # Print all the current lines onto the screen
                self.update_output()
                for name, command in list(running.items()):
                    if command.is_alive():
                        continue
                    if name not in restartable:
                        raise RuntimeError(f"{name} exited unexpectedly")
                    if name not in restart_at:
                        restart_at[name] = time.monotonic() + self.restart_delay
                        self.print_output(
                            "standalone",
                            f"{name} exited with code {command.returncode}; "
                            f"restarting in {self.restart_delay} seconds",
                        )
                    elif time.monotonic() >= restart_at[name]:
                        del restart_at[name]
                        running[name] = self.subcommands[name] = command.create_replacement()
                        running[name].start()
                if "dag-processor" not in running and self.is_api_server_listening():
                    running["dag-processor"] = self.subcommands["dag-processor"]
                    running["dag-processor"].start()
                # Print info banner when all components are ready and the
                # delay has passed
                if not self.ready_time and "dag-processor" in running and self.is_ready():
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
            self.print_output("standalone", "Shutting down components")
            if processor := running.pop("dag-processor", None):
                # Keep the API and its token issuer available until the processor completes its Job.
                processor.stop()
                processor.join()
            for command in running.values():
                command.stop()
            for command in running.values():
                command.join()
        self.print_output("standalone", "Complete")

    def prepare_dag_processor(self, env: dict[str, str]) -> dict[str, str]:
        subprocess.run(["airflow", "dag-processor-sync-bundles"], env=env, check=True)
        token_file = conf.get("dag_processor", "execution_api_token_file", fallback=None)
        if not token_file:
            token_file = str(Path(AIRFLOW_HOME) / "standalone_dag_processor.jwt")
            issue_token = ["dag-processor-token", "--token-file", token_file]
            subprocess.run(["airflow", *issue_token], env=env, check=True)
            self.subcommands["dag-processor-token"] = SubCommand(
                self, name="dag-processor-token", command=[*issue_token, "--rotate"], env=env
            )
        return {**env, "AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE": token_file}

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

    def is_ready(self):
        """
        Detect when all Airflow components are ready to serve.

        Ready means the API server accepts connections and the scheduler, Dag
        processor and triggerer are all heartbeating.
        """
        return (
            self.is_api_server_listening()
            and self.job_running(SchedulerJobRunner)
            and self.job_running(DagProcessorJobRunner)
            and self.job_running(TriggererJobRunner)
        )

    def is_api_server_listening(self) -> bool:
        """Probe the address the local API server is configured to bind."""
        host = conf.get("api", "host")
        host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
        port = conf.getint("api", "port")
        try:
            with socket.create_connection((host, port), timeout=1):
                return True
        except (OSError, ValueError):
            return False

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
    """

    def __init__(self, parent, name: str, command: list[str], env: dict[str, str]):
        super().__init__()
        self.parent = parent
        self.name = name
        self.command = command
        self.env = env
        self.process: subprocess.Popen[bytes] | None = None
        self._process_lock = threading.Lock()
        self._stopping = False

    def run(self):
        """Run the actual process and captures it output to a queue."""
        with self._process_lock:
            if self._stopping:
                return
            self.process = subprocess.Popen(
                ["airflow", *self.command],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                env=self.env,
                start_new_session=True,
            )
        for line in self.process.stdout:
            self.parent.output_queue.append((self.name, line))

    def stop(self):
        """Call to stop this process (and thus this thread)."""
        with self._process_lock:
            self._stopping = True
            if self.process is not None:
                self.process.terminate()

    @property
    def returncode(self) -> int | None:
        """Exit code of the process, or ``None`` if it has not started or is still running."""
        return None if self.process is None else self.process.poll()

    def create_replacement(self) -> SubCommand:
        """Return an unstarted copy of this command; a finished thread cannot be started again."""
        return SubCommand(self.parent, name=self.name, command=self.command, env=self.env)


# Alias for use in the CLI parser
standalone = StandaloneCommand.entrypoint
