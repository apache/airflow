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
"""
``airflow standalone --project`` against real projects: its server, its scheduling components and the runs of scripts.

Each test starts the server and the runs in processes of their own, with the environment of a user's shell,
as a user does. A project's Dag files record what they did in a folder beside them, so that the tests can tell
which process ran which task attempt and which trigger, and hold a task or a trigger until the test lets it go.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import textwrap
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from contextlib import suppress
from pathlib import Path

import httpx2
import psutil
import pytest

from airflow.local_run.ui import build_run_url, get_ui_file, read_live_ui_url

# Each test starts a server and the processes of real runs: Breeze's default limit of 60 seconds cut tests
# short on a loaded machine.
pytestmark = pytest.mark.execution_timeout(300)

WAIT_SECONDS = 300
DRIVER_MODULE = "airflow.local_run"
# What a trigger records of the process that runs it and of the processes that started it: the process of a
# script's run, and the project's triggerer, whose triggers run in processes it starts.
DRIVER_PROCESS = f"-m {DRIVER_MODULE} /"
TRIGGERER_PROCESS = f"-m {DRIVER_MODULE}.components triggerer"
SAME_ORIGIN = {"Sec-Fetch-Site": "same-origin"}

# What the Dag files below share: a record of what ran, and a trigger that records which process runs it and
# waits for the test to let it go.
PRELUDE = """
import asyncio
import datetime
import time
from pathlib import Path

import psutil
from airflow.sdk import BaseOperator, dag, get_current_context, task
from airflow.triggers.base import BaseTrigger, TriggerEvent

HERE = Path(__file__).with_suffix(".d")


def describe_process():
    chain = []
    process = psutil.Process()
    while process is not None:
        try:
            chain.append(" ".join(process.cmdline()[:5]).replace("\\n", " "))
            process = process.parent()
        except psutil.Error:
            break
    return " | ".join(chain)


def record(entry):
    with (HERE / "executions.log").open("a") as file:
        file.write(entry + "\\n")


def label_of(context):
    return f"{context['run_id'].split('__')[0]}-{context['ti'].try_number}"


class Recorder(BaseTrigger):
    def __init__(self, label):
        super().__init__()
        self.label = label

    def serialize(self):
        return ("__MODULE__.Recorder", {"label": self.label})

    async def run(self):
        record(f"trigger-start {self.label} {describe_process()}")
        while not (HERE / f"{self.label}.release").exists():
            await asyncio.sleep(0.2)
        yield TriggerEvent({"label": self.label})


class Waits(BaseOperator):
    def execute(self, context):
        label = label_of(context)
        record(f"waits-execute {label}")
        self.defer(trigger=Recorder(label), method_name="resume")

    def resume(self, context, event=None):
        record(f"waits-resume {event['label']}")
        return "resumed"
"""

# Two tasks that the test holds until it lets them go, so that the runs overlap. A script's process runs one
# task at a time, so the other waits as scheduled, which is when the project's scheduler would take it, if
# it were not the script's.
OVERLAP = (
    PRELUDE
    + """
def hold(name):
    context = get_current_context()
    kind = context["run_id"].split("__")[0]
    record(f"{name}-start {label_of(context)}")
    (HERE / f"{name}-{kind}.started").touch()
    deadline = time.monotonic() + 240
    while not (HERE / f"{name}-{kind}.release").exists():
        if time.monotonic() > deadline:
            raise RuntimeError(f"{name} was never released")
        time.sleep(0.2)
    print(f"{name} released: {kind}")


@task
def first():
    hold("first")


@task
def second():
    hold("second")


@task
def finish():
    record(f"finish {label_of(get_current_context())}")


@dag(schedule="@once", start_date=datetime.datetime(2026, 1, 1))
def overlap():
    [first(), second()] >> Waits(task_id="waits") >> finish()


workflow = overlap()
"""
)

RERUNNABLE = (
    PRELUDE
    + """
@task
def produce():
    record(f"produce {label_of(get_current_context())}")
    return "produced"


@dag(schedule="@once", start_date=datetime.datetime(2026, 1, 1))
def rerunnable():
    produce() >> Waits(task_id="consume")


workflow = rerunnable()
"""
)

GREETING = """
from airflow.sdk import dag, task


@task
def hello():
    print("hello from the script")
    return "hi"


@dag(schedule=None)
def greeting():
    hello()


workflow = greeting()
"""

FRESH = """
from airflow.sdk import dag, task


@task
def hello():
    return "hi"


@dag(schedule=None)
def {dag_id}():
    hello()


workflow = {dag_id}()
"""

SCHEDULED = """
import datetime

from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import BaseOperator, dag, task


@task
def hello():
    return "hi"


class Waits(BaseOperator):
    def execute(self, context):
        self.defer(trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="resume")

    def resume(self, context, event=None):
        return "resumed"


@dag(schedule="@once", start_date=datetime.datetime(2026, 1, 1))
def {dag_id}():
    hello() >> Waits(task_id="waits")


workflow = {dag_id}()
"""

# A run that stays running until the test releases it.
HOLD = """
import time
from pathlib import Path

from airflow.sdk import dag, task

HERE = Path(__file__).with_suffix(".d")


@task
def hold():
    (HERE / "started").touch()
    deadline = time.monotonic() + 600
    while not (HERE / "release").exists() and time.monotonic() < deadline:
        time.sleep(0.2)


@dag(schedule=None)
def {dag_id}():
    hold()


workflow = {dag_id}()
"""


# A run that waits for the test's approval, which is given in the project's UI.
APPROVAL = """
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task


@task
def ship():
    return "shipped"


@dag(schedule=None)
def {dag_id}():
    ApprovalOperator(task_id="approve", subject="Ship it?") >> ship()


workflow = {dag_id}()
"""


def build_shell_environment(**settings: str) -> dict[str, str]:
    """Return the environment of a user's shell: this process's, without the settings of the test suite."""
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("AIRFLOW", "_AIRFLOW", "__AIRFLOW"))
    }
    return env | settings


def find_free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def kill_with_descendants(process: psutil.Process) -> None:
    started = process.children(recursive=True)
    for victim in [process, *started]:
        with suppress(psutil.NoSuchProcess):
            victim.kill()


class Project:
    """A project in a folder of its own, its Dag files, its server and the runs of its scripts."""

    def __init__(self, root: Path, env: Mapping[str, str]) -> None:
        self.root = root
        self.env = dict(env)
        self.home = root / ".airflow"
        self.output = root.parent / f"{root.name}.server.out"
        self.server: subprocess.Popen | None = None
        self.url = ""
        self.scripts: list[subprocess.Popen] = []
        self.script_errors: dict[int, Path] = {}
        root.mkdir(exist_ok=True)
        (root / "pyproject.toml").write_text('[project]\nname = "demo"\nversion = "0"\n')

    def write_dag_file(self, name: str, source: str) -> Path:
        path = self.root / f"{name}.py"
        path.write_text(textwrap.dedent(source))
        (self.root / f"{name}.d").mkdir(exist_ok=True)
        return path

    def start_server(self, *args: str) -> None:
        with self.output.open("w") as out:
            self.server = subprocess.Popen(
                [sys.executable, "-m", "airflow", "standalone", "--project", *args],
                cwd=self.root,
                env=self.env,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        self.url = self.wait_until(lambda: read_live_ui_url(self.home), "the UI to serve")

    def stop_server(self) -> int:
        """Stop the server as Ctrl-C does, and return its exit code."""
        assert self.server is not None
        if self.server.poll() is None:
            self.server.send_signal(signal.SIGINT)
            try:
                self.server.wait(timeout=120)
            except subprocess.TimeoutExpired:
                kill_with_descendants(psutil.Process(self.server.pid))
                self.server.wait()
        return self.server.returncode

    def clean_up(self) -> None:
        """Stop what is still running, whatever the tests did."""
        for script in self.scripts:
            if script.poll() is None:
                kill_with_descendants(psutil.Process(script.pid))
                script.wait()
        if self.server is not None:
            self.stop_server()

    def describe(self) -> str:
        parts = [f"server output:\n{self.output.read_text()[-3000:]}" if self.output.exists() else ""]
        parts += [
            f"{log.name}:\n{log.read_text(errors='replace')[-3000:]}"
            for log in sorted((self.home / "logs").glob("*.log"))
        ]
        return "\n".join(parts)

    def wait_until(self, condition: Callable[[], object], what: str, *, timeout: float = WAIT_SECONDS):
        deadline = time.monotonic() + timeout
        while not (result := condition()):
            if self.server is not None:
                assert self.server.poll() is None, (
                    f"the server exited while waiting for {what}\n{self.describe()}"
                )
            assert time.monotonic() < deadline, f"timed out waiting for {what}\n{self.describe()}"
            time.sleep(0.5)
        return result

    def wait_for_changes(self, sql: str, what: str, *, count: int = 2) -> None:
        """Return once what ``sql`` selects has changed ``count`` times since the call."""
        seen = [self.query(sql)]

        def changed() -> bool:
            if (now := self.query(sql)) != seen[-1]:
                seen.append(now)
            return len(seen) > count

        self.wait_until(changed, what)

    def wait_for_scheduler_to_look_at(self, dag_id: str, run_type: str) -> None:
        """Return once the scheduler has examined the Dag's runs of the type in two more of its loops."""
        self.wait_for_changes(
            f"SELECT last_scheduling_decision FROM dag_run WHERE dag_id = '{dag_id}' AND run_type = '{run_type}'",
            f"the scheduler to look at the {run_type} run of {dag_id}",
        )

    def wait_for_triggerer_to_look(self) -> None:
        """Return once the triggerer has loaded the triggers it may run in two more of its loops."""
        self.wait_for_changes(
            "SELECT latest_heartbeat FROM job WHERE job_type = 'TriggererJob' AND state = 'running'",
            "the triggerer to look for triggers",
        )

    def query(self, sql: str) -> list[tuple]:
        with sqlite3.connect(self.home / "airflow.db", timeout=30) as conn:
            return conn.execute(sql).fetchall()

    def read_records(self, dag_file: str, kind: str | None = None) -> list[str]:
        """Return the lines the Dag file recorded, those of ``kind`` only if given."""
        log = self.root / f"{dag_file}.d" / "executions.log"
        lines = log.read_text().splitlines() if log.exists() else []
        return [line for line in lines if kind is None or line.split(" ", 1)[0] == kind]

    def release(self, dag_file: str, name: str) -> None:
        (self.root / f"{dag_file}.d" / name).touch()

    def get(self, path: str, **kwargs) -> httpx2.Response:
        return httpx2.get(f"{self.url}{path.lstrip('/')}", **kwargs)

    def change(self, method: str, path: str, **kwargs) -> httpx2.Response:
        """Send a change as the UI's own pages do."""
        headers = SAME_ORIGIN | kwargs.pop("headers", {})
        return httpx2.request(method, f"{self.url}{path.lstrip('/')}", headers=headers, **kwargs)

    def unpause(self, dag_id: str) -> None:
        response = self.change("PATCH", f"api/v2/dags/{dag_id}", json={"is_paused": False})
        assert response.status_code == 200, response.text

    def start_script(self, *args: str) -> subprocess.Popen:
        """Run ``airflow run`` in the project, as a user runs it in their shell, without waiting for it."""
        errors = self.root.parent / f"{self.root.name}.script-{len(self.scripts)}.err"
        with errors.open("w") as out:
            script = subprocess.Popen(
                [sys.executable, "-m", "airflow", "run", *args],
                cwd=self.root,
                env=self.env,
                stdout=subprocess.DEVNULL,
                stderr=out,
                text=True,
            )
        self.scripts.append(script)
        self.script_errors[script.pid] = errors
        return script

    def read_script_errors(self, script: subprocess.Popen) -> str:
        """Return what a script has said on the terminal so far."""
        return self.script_errors[script.pid].read_text(errors="replace")

    def finish_script(self, script: subprocess.Popen, *, timeout: float = WAIT_SECONDS) -> str:
        """Wait for a script to succeed, and return what it said on the terminal."""
        script.wait(timeout=timeout)
        stderr = self.read_script_errors(script)
        assert script.returncode == 0, stderr
        return stderr

    def run_script(self, *args: str) -> str:
        return self.finish_script(self.start_script(*args))

    def find_driver(self, script: subprocess.Popen) -> psutil.Process:
        """Return the process that runs the script's run: the one the script started."""
        (driver,) = [
            child
            for child in psutil.Process(script.pid).children()
            if DRIVER_MODULE in " ".join(child.cmdline())
        ]
        return driver


@pytest.fixture(scope="module")
def project(tmp_path_factory) -> Iterator[Project]:
    """A project whose server is running, with a Dag file for each of the tests that use it."""
    shared = Project(tmp_path_factory.mktemp("shared") / "project", build_shell_environment())
    shared.write_dag_file("greeting", GREETING)
    shared.write_dag_file("scheduled", SCHEDULED.format(dag_id="scheduled"))
    shared.write_dag_file("overlap", OVERLAP.replace("__MODULE__", "overlap"))
    shared.write_dag_file("rerunnable", RERUNNABLE.replace("__MODULE__", "rerunnable"))
    shared.write_dag_file("hold_live", HOLD.format(dag_id="hold_live"))
    shared.write_dag_file("hold_ended", HOLD.format(dag_id="hold_ended"))
    shared.write_dag_file("needs_approval", APPROVAL.format(dag_id="needs_approval"))
    # Airflow's own source, as a virtual environment holds it, looks like Dag files.
    venv = shared.root / ".venv"
    (venv / "lib").mkdir(parents=True)
    (venv / "pyvenv.cfg").touch()
    (venv / "lib" / "example.py").write_text(SCHEDULED.format(dag_id="from_the_venv"))
    try:
        shared.start_server()
        shared.wait_until(
            lambda: len(shared.query("SELECT dag_id FROM dag")) == 7, "the Dag processor to store the Dags"
        )
        yield shared
    finally:
        shared.clean_up()


class TestSharedProject:
    def test_run_from_source_shows_with_its_tasks_and_logs_with_no_sign_in(self, project):
        stderr = project.run_script("greeting.py")

        ((run_id,),) = project.query("SELECT run_id FROM dag_run WHERE dag_id = 'greeting'")
        assert stderr.splitlines()[-1].endswith(
            f". View it at {build_run_url(project.url, 'greeting', run_id)}"
        )
        run = project.get(f"api/v2/dags/greeting/dagRuns/{run_id}")
        assert (run.status_code, run.json()["state"], run.json()["run_type"]) == (200, "success", "manual")
        tasks = project.get(f"api/v2/dags/greeting/dagRuns/{run_id}/taskInstances").json()
        assert [(ti["task_id"], ti["state"]) for ti in tasks["task_instances"]] == [("hello", "success")]
        logs = project.get(
            f"api/v2/dags/greeting/dagRuns/{run_id}/taskInstances/hello/logs/1",
            headers={"Accept": "application/json"},
        )
        assert logs.status_code == 200
        assert "hello from the script" in json.dumps(logs.json()["content"])

    def test_server_stores_the_projects_dags_but_not_those_of_its_tools(self, project):
        assert project.query("SELECT dag_id FROM dag WHERE dag_id NOT LIKE 'fresh_%' ORDER BY dag_id") == [
            ("greeting",),
            ("hold_ended",),
            ("hold_live",),
            ("needs_approval",),
            ("overlap",),
            ("rerunnable",),
            ("scheduled",),
        ]
        components = psutil.Process(project.server.pid).children()
        assert sorted(component.cmdline()[-2] for component in components) == [
            "dag-processor",
            "scheduler",
            "triggerer",
        ]
        assert json.loads(get_ui_file(project.home).read_text()) == {
            "url": project.url,
            "pid": project.server.pid,
        }
        assert (project.home.stat().st_mode & 0o777) == 0o700

    def test_unpausing_a_scheduled_dag_adds_its_runs_to_the_same_history(self, project):
        assert project.get("api/v2/dags/scheduled").json()["is_paused"] is True

        project.unpause("scheduled")

        # Its deferred task resumes once the project's triggerer fires its trigger.
        project.wait_until(
            lambda: (
                project.query(
                    "SELECT state FROM dag_run WHERE dag_id = 'scheduled' AND run_type = 'scheduled'"
                )
                == [("success",)]
            ),
            "the scheduled run to succeed",
        )
        project.run_script("scheduled.py")
        runs = project.get("api/v2/dags/scheduled/dagRuns").json()["dag_runs"]
        assert sorted((run["run_type"], run["state"]) for run in runs) == [
            ("manual", "success"),
            ("scheduled", "success"),
        ]
        tries = project.query(
            "SELECT run_id, task_id, try_number, queued_by_job_id IS NULL FROM task_instance "
            "WHERE dag_id = 'scheduled' ORDER BY run_id, task_id"
        )
        assert [(run_id.split("__")[0], *rest) for run_id, *rest in tries] == [
            ("manual", "hello", 1, 1),
            ("manual", "waits", 1, 1),
            ("scheduled", "hello", 1, 0),
            ("scheduled", "waits", 1, 0),
        ]

    def test_changes_from_pages_of_other_sites_are_refused(self, project):
        port = project.url.rstrip("/").rsplit(":", 1)[1]
        change = {"json": {"is_paused": False}}

        assert project.get("", headers={"Host": "evil.example"}).status_code == 400
        for headers in (
            {"Origin": "http://evil.example"},
            {"Origin": f"http://localhost:{int(port) + 1}"},
            {"Sec-Fetch-Site": "cross-site"},
            {"Sec-Fetch-Site": "same-site"},
        ):
            response = httpx2.patch(f"{project.url}api/v2/dags/greeting", headers=headers, **change)
            assert response.status_code == 403, headers
        assert project.get("api/v2/dags/greeting").json()["is_paused"] is True
        cross_site = {"Sec-Fetch-Site": "cross-site"}
        assert project.get("api/v2/dags/greeting", headers=cross_site).status_code == 200
        same_origin = {"Origin": project.url.rstrip("/")}
        response = httpx2.patch(f"{project.url}api/v2/dags/greeting", headers=same_origin, **change)
        assert response.status_code == 200
        assert project.get("api/v2/dags/greeting").json()["is_paused"] is False

    def test_dag_files_written_while_the_server_serves_can_be_run_at_once(self, project):
        # The server's Dag processor finds a new file within seconds, as the script stores its Dag: a start
        # that loses the insert of the Dag's row to the processor must try again, not end in a traceback.
        for number in range(6):
            dag_id = f"fresh_{number}"
            project.write_dag_file(dag_id, FRESH.format(dag_id=dag_id))

            project.run_script(f"{dag_id}.py")

        assert project.query(
            "SELECT dag_id, state FROM dag_run WHERE dag_id LIKE 'fresh_%' ORDER BY dag_id"
        ) == [(f"fresh_{number}", "success") for number in range(6)]

    def test_overlapping_scripted_and_scheduled_runs_run_each_attempt_and_trigger_once(self, project):
        project.unpause("overlap")
        hold_dir = project.root / "overlap.d"
        project.wait_until(
            lambda: all((hold_dir / f"{name}-scheduled.started").exists() for name in ("first", "second")),
            "the scheduled run to start its tasks",
        )

        script = project.start_script("overlap.py")

        project.wait_until(
            lambda: any((hold_dir / f"{name}-manual.started").exists() for name in ("first", "second")),
            "the script's run to start a task",
        )
        project.wait_for_scheduler_to_look_at("overlap", "manual")
        assert sum((hold_dir / f"{name}-manual.started").exists() for name in ("first", "second")) == 1
        assert project.query(
            "SELECT state, queued_by_job_id IS NULL FROM task_instance WHERE dag_id = 'overlap' "
            "AND run_id LIKE 'manual__%' AND task_id IN ('first', 'second') ORDER BY state"
        ) == [("running", 1), ("scheduled", 1)]
        for name in ("first", "second"):
            for kind in ("manual", "scheduled"):
                project.release("overlap", f"{name}-{kind}.release")

        # Both runs defer once their tasks are done, and wait for the test to let their triggers go.
        project.wait_until(
            lambda: len(project.read_records("overlap", "trigger-start")) == 2, "both triggers to start"
        )
        triggers = dict(
            (label, command)
            for _, label, command in (
                line.split(" ", 2) for line in project.read_records("overlap", "trigger-start")
            )
        )
        assert sorted(triggers) == ["manual-1", "scheduled-1"]
        # The script's process runs the script's trigger itself, and the project's triggerer runs the other.
        assert TRIGGERER_PROCESS not in triggers["manual-1"]
        assert DRIVER_PROCESS in triggers["manual-1"]
        assert TRIGGERER_PROCESS in triggers["scheduled-1"]
        queues = project.query(
            "SELECT dag_run.run_type, trigger.queue, trigger.triggerer_id IS NULL FROM trigger "
            "JOIN task_instance ON task_instance.trigger_id = trigger.id "
            "JOIN dag_run ON dag_run.dag_id = task_instance.dag_id AND dag_run.run_id = task_instance.run_id "
            "ORDER BY dag_run.run_type"
        )
        assert queues == [("manual", "local-run", 1), ("scheduled", None, 0)]
        project.wait_for_triggerer_to_look()
        assert len(project.read_records("overlap", "trigger-start")) == 2
        project.release("overlap", "manual-1.release")
        project.release("overlap", "scheduled-1.release")

        project.finish_script(script)
        project.wait_until(
            lambda: (
                project.query("SELECT state FROM dag_run WHERE dag_id = 'overlap' AND run_type = 'scheduled'")
                == [("success",)]
            ),
            "the scheduled run to succeed",
        )
        assert project.query(
            "SELECT run_type, state FROM dag_run WHERE dag_id = 'overlap' ORDER BY run_type"
        ) == [("manual", "success"), ("scheduled", "success")]
        tries = project.query(
            "SELECT run_id, task_id, state, try_number, queued_by_job_id IS NULL FROM task_instance "
            "WHERE dag_id = 'overlap' ORDER BY run_id, task_id"
        )
        # Only the scheduler's tries were queued by it: the script's run kept its own.
        assert [(run_id.split("__")[0], *rest) for run_id, *rest in tries] == [
            ("manual", "finish", "success", 1, 1),
            ("manual", "first", "success", 1, 1),
            ("manual", "second", "success", 1, 1),
            ("manual", "waits", "success", 1, 1),
            ("scheduled", "finish", "success", 1, 0),
            ("scheduled", "first", "success", 1, 0),
            ("scheduled", "second", "success", 1, 0),
            ("scheduled", "waits", "success", 1, 0),
        ]
        executed = Counter(" ".join(line.split(" ")[:2]) for line in project.read_records("overlap"))
        assert executed == {
            f"{kind} {run_type}-1": 1
            for kind in (
                "first-start",
                "second-start",
                "waits-execute",
                "waits-resume",
                "finish",
                "trigger-start",
            )
            for run_type in ("manual", "scheduled")
        }
        runs = project.get("api/v2/dags/overlap/dagRuns").json()["dag_runs"]
        assert sorted((run["run_type"], run["state"]) for run in runs) == [
            ("manual", "success"),
            ("scheduled", "success"),
        ]
        for run in runs:
            logs = project.get(
                f"api/v2/dags/overlap/dagRuns/{run['dag_run_id']}/taskInstances/first/logs/1",
                headers={"Accept": "application/json"},
            )
            assert f"first released: {run['run_type']}" in json.dumps(logs.json()["content"])

    def test_rerunning_a_scheduled_run_from_its_source_leaves_it_to_the_script_until_it_ends(self, project):
        project.unpause("rerunnable")
        project.wait_until(
            lambda: len(project.read_records("rerunnable", "trigger-start")) == 1,
            "the first trigger to start",
        )
        assert TRIGGERER_PROCESS in project.read_records("rerunnable", "trigger-start")[0]
        project.release("rerunnable", "scheduled-1.release")
        project.wait_until(
            lambda: project.query("SELECT state FROM dag_run WHERE dag_id = 'rerunnable'") == [("success",)],
            "the scheduled run to succeed",
        )
        ((run_id,),) = project.query("SELECT run_id FROM dag_run WHERE dag_id = 'rerunnable'")
        assert run_id.startswith("scheduled__")

        script = project.start_script("rerunnable.py", "--task", "consume")

        project.wait_until(
            lambda: len(project.read_records("rerunnable", "trigger-start")) == 2,
            "the rerun's trigger to start",
        )
        label, command = project.read_records("rerunnable", "trigger-start")[1].split(" ", 2)[1:]
        assert label == "scheduled-2"
        assert DRIVER_PROCESS in command
        assert TRIGGERER_PROCESS not in command
        assert project.query(
            "SELECT dag_run.state, job.job_type, job.state, task_instance.state, trigger.queue, "
            "trigger.triggerer_id IS NULL FROM dag_run JOIN job ON job.id = dag_run.creating_job_id "
            "JOIN task_instance ON task_instance.dag_id = dag_run.dag_id AND task_instance.run_id = dag_run.run_id "
            "JOIN trigger ON trigger.id = task_instance.trigger_id WHERE dag_run.dag_id = 'rerunnable'"
        ) == [("running", "LocalRunJob", "running", "deferred", "local-run", 1)]
        project.wait_for_scheduler_to_look_at("rerunnable", "scheduled")
        project.wait_for_triggerer_to_look()
        assert len(project.read_records("rerunnable", "trigger-start")) == 2
        project.release("rerunnable", "scheduled-2.release")

        assert run_id in project.finish_script(script)
        assert project.query(
            "SELECT dag_run.run_id, dag_run.run_type, dag_run.state, job.state, job.end_date IS NULL "
            "FROM dag_run JOIN job ON job.id = dag_run.creating_job_id WHERE dag_run.dag_id = 'rerunnable'"
        ) == [(run_id, "scheduled", "success", "success", 0)]
        executed = Counter(" ".join(line.split(" ")[:2]) for line in project.read_records("rerunnable"))
        assert executed == {
            "produce scheduled-1": 1,
            "waits-execute scheduled-1": 1,
            "trigger-start scheduled-1": 1,
            "waits-resume scheduled-1": 1,
            "waits-execute scheduled-2": 1,
            "trigger-start scheduled-2": 1,
            "waits-resume scheduled-2": 1,
        }

        # The rerun's try was the script's own, as the scheduler queued the others.
        assert project.query(
            "SELECT try_number, state, queued_by_job_id IS NULL FROM task_instance WHERE task_id = 'consume' "
            "ORDER BY try_number"
        ) == [(1, "success", 0), (2, "success", 1)]

        # Once the script's run has ended, its run belongs to the scheduler again, as any run does.
        response = project.change(
            "POST",
            "api/v2/dags/rerunnable/clearTaskInstances",
            json={"dry_run": False, "task_ids": ["consume"], "dag_run_id": run_id, "only_failed": False},
        )
        assert response.status_code == 200, response.text
        project.wait_until(
            lambda: len(project.read_records("rerunnable", "trigger-start")) == 3, "the cleared task to start"
        )
        assert TRIGGERER_PROCESS in project.read_records("rerunnable", "trigger-start")[2]
        project.release("rerunnable", "scheduled-3.release")
        project.wait_until(
            lambda: (
                project.query(
                    "SELECT dag_run.state, task_instance.state, task_instance.queued_by_job_id IS NULL "
                    "FROM dag_run JOIN task_instance ON task_instance.dag_id = dag_run.dag_id "
                    "AND task_instance.run_id = dag_run.run_id WHERE dag_run.dag_id = 'rerunnable' "
                    "AND task_instance.task_id = 'consume' AND task_instance.try_number = 3"
                )
                == [("success", "success", 0)]
            ),
            "the scheduler to finish the cleared task",
        )

    def test_run_waiting_for_approval_says_where_to_respond_and_goes_on_once_it_is_given_in_the_ui(
        self, project
    ):
        project.unpause("needs_approval")

        script = project.start_script("needs_approval.py")
        project.wait_until(
            lambda: (
                project.query(
                    "SELECT state FROM task_instance WHERE dag_id = 'needs_approval' AND task_id = 'approve'"
                )
                == [("awaiting_input",)]
            ),
            "the approval to wait for a response",
        )
        ((run_id,),) = project.query("SELECT run_id FROM dag_run WHERE dag_id = 'needs_approval'")
        hint = (
            "Waiting for a response to approve. "
            f"Respond in the project UI: {build_run_url(project.url, 'needs_approval', run_id)}"
        )
        # The state is recorded by the task, before the script's run loop sees it wait and says so.
        project.wait_until(
            lambda: hint in project.read_script_errors(script), "the run to say where to respond"
        )

        # The answer sets the approval's try scheduled, as the scheduler would find it. The script's process
        # is stopped meanwhile, so that only the scheduler can take the try.
        driver = project.find_driver(script)
        driver.suspend()
        try:
            response = project.change(
                "PATCH",
                f"api/v2/dags/needs_approval/dagRuns/{run_id}/taskInstances/approve/-1/hitlDetails",
                json={"chosen_options": ["Approve"]},
            )
            assert response.status_code == 200, response.text
            project.wait_for_scheduler_to_look_at("needs_approval", "manual")
            assert project.query(
                "SELECT state, queued_by_job_id IS NULL FROM task_instance "
                "WHERE dag_id = 'needs_approval' AND task_id = 'approve'"
            ) == [("scheduled", 1)]
        finally:
            driver.resume()

        assert project.finish_script(script).count(hint) == 1
        assert project.query(
            "SELECT dag_run.state, task_instance.task_id, task_instance.state, "
            "task_instance.queued_by_job_id IS NULL FROM dag_run JOIN task_instance "
            "ON task_instance.dag_id = dag_run.dag_id AND task_instance.run_id = dag_run.run_id "
            "WHERE dag_run.dag_id = 'needs_approval' ORDER BY task_instance.task_id"
        ) == [("success", "approve", "success", 1), ("success", "ship", "success", 1)]

    def test_server_records_a_run_whose_process_ended_as_failed_and_leaves_a_live_run_alone(self, project):
        live = project.start_script("hold_live.py")
        project.wait_until(
            lambda: (project.root / "hold_live.d" / "started").exists(), "the live run to start"
        )
        ended = project.start_script("hold_ended.py")
        project.wait_until(lambda: (project.root / "hold_ended.d" / "started").exists(), "the run to start")

        kill_with_descendants(project.find_driver(ended))
        ended.wait(timeout=120)
        assert ended.returncode != 0

        project.wait_until(
            lambda: project.query("SELECT state FROM dag_run WHERE dag_id = 'hold_ended'") == [("failed",)],
            "the server to record the run whose process ended",
        )
        ((ended_run_id,),) = project.query("SELECT run_id FROM dag_run WHERE dag_id = 'hold_ended'")
        project.wait_until(
            lambda: (
                f"Recorded run {ended_run_id} of Dag 'hold_ended' as failed: its process ended before the run "
                "finished" in project.output.read_text().splitlines()
            ),
            "the server to say so",
        )
        assert project.query(
            "SELECT dag_run.dag_id, dag_run.state, job.state FROM dag_run "
            "JOIN job ON job.id = dag_run.creating_job_id WHERE dag_run.dag_id LIKE 'hold_%' ORDER BY dag_run.dag_id"
        ) == [("hold_ended", "failed", "failed"), ("hold_live", "running", "running")]
        assert live.poll() is None

        project.release("hold_live", "release")
        project.finish_script(live)
        assert project.query(
            "SELECT dag_run.state, job.state FROM dag_run JOIN job ON job.id = dag_run.creating_job_id "
            "WHERE dag_run.dag_id = 'hold_live'"
        ) == [("success", "success")]


DEPLOYED = """
import datetime

from airflow.sdk import dag, task


@task
def hello():
    return "hi"


@dag(schedule="@once", start_date=datetime.datetime(2026, 1, 1))
def {dag_id}():
    hello()


workflow = {dag_id}()
"""


THEME = {
    "tokens": {
        "colors": {
            "brand": {
                str(shade): {"value": "oklch(0.123 0.1 250)"}
                for shade in (50, 100, 200, 300, 400, 500, 600, 700, 800, 900, 950)
            }
        }
    }
}


# A plugin in the folder the shell names: a task shows that it was loaded by what the plugin's macro gives it.
MARKER_PLUGIN = """
from airflow.sdk.plugins_manager import AirflowPlugin


def marker():
    return "from the plugin"


class MarkerPlugin(AirflowPlugin):
    name = "marker"
    macros = [marker]
"""

USES_PLUGIN = """
import datetime

from airflow.sdk import dag, get_current_context, task


@task
def detect():
    return get_current_context()["macros"].marker.marker()


@dag(schedule="@once", start_date=datetime.datetime(2026, 1, 1))
def uses_plugin():
    detect()


workflow = uses_plugin()
"""


@pytest.fixture
def deployment_api() -> Iterator[socket.socket]:
    """Where a deployment's Execution API would be: nothing answers, and a connection to it would show."""
    with socket.socket() as trap:
        trap.bind(("127.0.0.1", 0))
        trap.listen()
        yield trap


def test_server_keeps_to_the_projects_settings_with_a_deployments_in_the_shell(tmp_path, deployment_api):
    deployment = tmp_path / "deployment"
    (deployment / "dags").mkdir(parents=True)
    (deployment / "dags" / "deployed.py").write_text(DEPLOYED.format(dag_id="deployment_only"))
    plugins = tmp_path / "plugins"
    plugins.mkdir()
    (plugins / "marker_plugin.py").write_text(MARKER_PLUGIN)
    deployment_api_url = f"http://127.0.0.1:{deployment_api.getsockname()[1]}/execution/"
    port = find_free_port()
    project = Project(
        tmp_path / "project",
        build_shell_environment(
            AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{deployment}/airflow.db",
            AIRFLOW__CORE__DAGS_FOLDER=str(deployment / "dags"),
            AIRFLOW__CORE__LOAD_EXAMPLES="True",
            AIRFLOW__CORE__EXECUTOR="CeleryExecutor",
            AIRFLOW__CORE__AUTH_MANAGER="airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
            AIRFLOW__API__HOST="0.0.0.0",
            AIRFLOW__API__PORT=str(find_free_port()),
            # What the UI shows is the shell's: an Astro project, for one, brings its own theme this way.
            AIRFLOW__API__THEME=json.dumps(THEME),
            AIRFLOW__API__INSTANCE_NAME="Shell instance",
            AIRFLOW__CORE__PLUGINS_FOLDER=str(plugins),
            AIRFLOW__CORE__EXECUTION_API_SERVER_URL=deployment_api_url,
            AIRFLOW__WORKERS__EXECUTION_API_SERVER_URL=deployment_api_url,
            AIRFLOW__API__BASE_URL="https://airflow.example.com/airflow/",
            AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGINS="https://airflow.example.com",
            # Files this machine does not have: a component's Execution API client would fail a task on them,
            # under the names of this version and under those of Airflow 2.
            AIRFLOW__API__SSL_CERT=str(deployment / "server.crt"),
            AIRFLOW__API__SSL_CA_FILE=str(deployment / "ca.pem"),
            AIRFLOW__API__CLIENT_SSL_CERT=str(deployment / "client.crt"),
            AIRFLOW__WEBSERVER__WEB_SERVER_SSL_CERT=str(deployment / "web.crt"),
            # A deferred task would stamp its queue on its trigger, and no triggerer of the project takes it.
            AIRFLOW__TRIGGERER__QUEUES_ENABLED="True",
            AIRFLOW__LOGGING__DAG_PROCESSOR_CHILD_PROCESS_LOG_DIRECTORY=str(
                deployment / "dag-processor-logs"
            ),
            # A proxy that nothing answers, and none for the loopback.
            HTTP_PROXY="http://proxy.invalid:3128",
            HTTPS_PROXY="http://proxy.invalid:3128",
            http_proxy="http://proxy.invalid:3128",
            https_proxy="http://proxy.invalid:3128",
            NO_PROXY="",
            no_proxy="",
            AIRFLOW__API_AUTH__JWT_SECRET="the-deployments-secret",
            AIRFLOW__DAG_PROCESSOR__USE_EXECUTION_API="True",
        ),
    )
    project.write_dag_file("mine", SCHEDULED.format(dag_id="project_only"))
    project.write_dag_file("uses_plugin", USES_PLUGIN)
    try:
        project.start_server("--port", str(port))
        assert project.url == f"http://127.0.0.1:{port}/"
        assert json.loads(get_ui_file(project.home).read_text()) == {
            "url": project.url,
            "pid": project.server.pid,
        }
        project.wait_until(
            lambda: len(project.query("SELECT dag_id FROM dag")) == 2, "the Dag processor to store the Dags"
        )
        assert project.query("SELECT dag_id FROM dag ORDER BY dag_id") == [
            ("project_only",),
            ("uses_plugin",),
        ]
        assert project.get("api/v2/dags").status_code == 200
        # Served at the root, where the components call the Execution API, and not for the deployment's pages.
        assert '<base href="/" />' in project.get("").text
        ui_config = project.get("ui/config").json()
        # The route normalises the colour it was given.
        assert ui_config["theme"]["tokens"]["colors"]["brand"]["500"]["value"].startswith("oklch(0.123 ")
        assert ui_config["instance_name"] == "Shell instance"
        from_deployment = project.get("api/v2/dags", headers={"Origin": "https://airflow.example.com"})
        assert "access-control-allow-origin" not in from_deployment.headers
        listening = {
            connection.laddr.ip
            for connection in psutil.Process(project.server.pid).net_connections(kind="inet")
            if connection.status == psutil.CONN_LISTEN
        }
        assert listening == {"127.0.0.1"}
        server_env = psutil.Process(project.server.pid).environ()
        assert server_env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
        assert server_env["AIRFLOW__API__HOST"] == "127.0.0.1"

        project.unpause("project_only")
        project.unpause("uses_plugin")

        project.wait_until(
            lambda: (
                project.query(
                    "SELECT dag_id, state FROM dag_run WHERE run_type = 'scheduled' ORDER BY dag_id"
                )
                == [("project_only", "success"), ("uses_plugin", "success")]
            ),
            "the scheduled runs to succeed",
        )
        project.run_script("uses_plugin.py")
        # Both runs are in the project's history, and the task of each loaded the plugin of the shell's folder.
        runs = project.get("api/v2/dags/uses_plugin/dagRuns").json()["dag_runs"]
        assert sorted((run["run_type"], run["state"]) for run in runs) == [
            ("manual", "success"),
            ("scheduled", "success"),
        ]
        for run in runs:
            output = project.get(
                f"api/v2/dags/uses_plugin/dagRuns/{run['dag_run_id']}/taskInstances/detect/xcomEntries/return_value"
            )
            assert output.json()["value"] == "from the plugin", run["run_type"]
        assert not (deployment / "airflow.db").exists()
        assert not (deployment / "dag-processor-logs").exists()
        assert (project.home / "logs" / "dag_processor").is_dir()

        components = psutil.Process(project.server.pid).children()
        assert project.stop_server() == 0
    finally:
        project.clean_up()
    # Read after the stop: a component that went to the deployment's API as it ended would show only now. The
    # script's tries call the Execution API in-process with no URL, so only the scheduled path can reach this
    # socket; that a script's run takes no URL from the shell is tested in ``test_local_run_settings.py``.
    deployment_api.settimeout(0)
    with pytest.raises(BlockingIOError):
        deployment_api.accept()
    assert not any(component.is_running() for component in components)
    assert not get_ui_file(project.home).exists()
    assert {path.name for path in (project.home / "logs").glob("*.log")} >= {
        "scheduler.log",
        "dag-processor.log",
        "triggerer.log",
    }
    assert (
        f"Airflow UI for {project.root}: {project.url}  (Ctrl-C to stop)"
        in project.output.read_text().splitlines()
    )
