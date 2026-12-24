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
Local runs end to end: each test starts the real child process in a temporary project.

The child gets its own environment and SQLite database, so these tests never touch the test database.
"""

from __future__ import annotations

import datetime
import errno
import fcntl
import importlib.util
import json
import os
import pickle
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import textwrap
import threading
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from unittest import mock

import psutil
import pytest
import time_machine
from alembic.util import CommandError
from sqlalchemy.exc import OperationalError, PendingRollbackError
from sqlalchemy.orm import Session, scoped_session

from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.dag_processing.processor import DagFileParsingResult
from airflow.local_run import runner
from airflow.local_run.logs import TaskFailure
from airflow.models.dag import DagModel
from airflow.models.dagcode import DagCode
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.sdk import DAG, Param, task, task_group
from airflow.sdk.definitions.local_run import (
    CHILD_MODULE,
    PROTOCOL_VERSION,
    build_child_environment,
    prepare_project_home,
    run_dag_file,
)
from airflow.sdk.exceptions import (
    DagExecutionError,
    LocalRunConfigError,
    LocalRunDagFileError,
    LocalRunError,
    LocalRunUsageError,
)
from airflow.sdk.importers import DagSourceCode
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.session import create_session
from airflow.utils.types import DagRunTriggeredByType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_dag_code,
    clear_db_dags,
    clear_db_jobs,
    clear_db_runs,
    clear_db_serialized_dags,
)
from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

# Each test starts the processes of a real run: Breeze's default limit of 60 seconds cut tests short on a
# loaded machine.
pytestmark = pytest.mark.execution_timeout(180)

PIPELINE = """
from airflow.sdk import dag, task


@task
def numbers():
    return [1, 2, 3]


@task
def double(number: int):
    return number * 2


@task
def total(values):
    return sum(values)


@task
def nothing():
    pass


@dag(schedule=None)
def example():
    total(double.expand(number=numbers()))
    nothing()


workflow = example()
"""


@pytest.fixture
def project(tmp_path, monkeypatch) -> Path:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\nversion = "0"\n')
    # The test suite's plugins import test modules that a run's process cannot import, and report errors.
    monkeypatch.delenv("AIRFLOW__CORE__PLUGINS_FOLDER", raising=False)
    return tmp_path


def write_dag_file(project: Path, name: str, source: str) -> Path:
    path = project / name
    path.write_text(textwrap.dedent(source))
    return path


def query(project: Path, sql: str) -> list[tuple]:
    with sqlite3.connect(project / ".airflow" / "airflow.db") as conn:
        return conn.execute(sql).fetchall()


def test_interrupt_drains_teardown_and_records_failure(project, tmp_path):
    source = write_dag_file(
        project,
        "pipeline.py",
        """
        import threading
        from pathlib import Path
        from airflow.sdk import dag, task

        @task
        def prepare():
            return "ready"

        @task
        def work():
            Path(__file__).with_suffix(".started").write_text("ready")
            threading.Event().wait(120)

        @task
        def cleanup():
            Path(__file__).with_suffix(".cleaned").touch()

        @dag(schedule=None)
        def example():
            setup = prepare().as_setup()
            setup >> work() >> cleanup().as_teardown(setups=setup)

        workflow = example()
        """,
    )
    child, _ = start_run(project, tmp_path, source, source.with_suffix(".started"), debug=False)
    child.send_signal(signal.SIGINT)
    assert child.wait(timeout=60) == 130
    assert source.with_suffix(".cleaned").exists()
    assert query(project, "SELECT state FROM dag_run") == [("failed",)]


def test_interrupt_cancels_a_pending_trigger_before_cleanup(project, tmp_path):
    source = write_dag_file(
        project,
        "pipeline.py",
        """
        import asyncio
        from pathlib import Path
        from airflow.sdk import BaseOperator, dag
        from airflow.triggers.base import BaseTrigger, TriggerEvent

        class Pending(BaseTrigger):
            def serialize(self):
                return (f"{__name__}.Pending", {})

            async def run(self):
                Path(__file__).with_suffix(".started").write_text("ready")
                await asyncio.Event().wait()
                yield TriggerEvent(True)

            async def on_kill(self):
                Path(__file__).with_suffix(".killed").touch()

            async def cleanup(self):
                if Path(__file__).with_suffix(".killed").exists():
                    Path(__file__).with_suffix(".cleaned").touch()

        class Waiting(BaseOperator):
            def execute(self, context):
                self.defer(trigger=Pending(), method_name="resume")

        @dag(schedule=None)
        def example():
            Waiting(task_id="waiting")

        workflow = example()
        """,
    )
    child, _ = start_run(project, tmp_path, source, source.with_suffix(".started"), debug=False)
    child.send_signal(signal.SIGINT)
    assert child.wait(timeout=60) == 130
    assert source.with_suffix(".cleaned").exists()


@pytest.mark.parametrize("json_logs", [True, False])
@pytest.mark.parametrize("debug", [False, True])
def test_task_output_survives_console_filtering(project, monkeypatch, capfd, json_logs, debug):
    monkeypatch.setenv("AIRFLOW__LOGGING__JSON_LOGS", str(json_logs))
    monkeypatch.setenv("AIRFLOW__LOGGING__LOGGING_LEVEL", "WARNING")
    source = write_dag_file(
        project,
        "pipeline.py",
        """
        import structlog
        from airflow.sdk import dag, task

        structlog.get_logger("pipeline").warning("loading pipeline")

        @task
        def display():
            print("hello  ", end="")

        @dag(schedule=None)
        def sample():
            display()

        workflow = sample()
        """,
    )
    assert run_dag_file(source, debug=debug).succeeded
    stdout, stderr = capfd.readouterr()
    assert stdout == "hello  "
    assert "loading pipeline" in stderr


def test_debug_log_setup_failure_finishes_job_and_run(project):
    logs = prepare_project_home(project) / "logs"
    logs.mkdir()
    (logs / "dag_id=example").touch()
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    with pytest.raises(LocalRunConfigError, match="Cannot write task log"):
        run_dag_file(source, debug=True)
    assert query(project, "SELECT state FROM dag_run") == [("failed",)]
    assert query(project, "SELECT state FROM job") == [("failed",)]


def test_existing_airflow_config_is_ignored(project, monkeypatch):
    monkeypatch.delenv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", raising=False)
    (prepare_project_home(project) / "airflow.cfg").write_text("[core]\ndefault_task_retries = 19\n")
    source = write_dag_file(
        project,
        "pipeline.py",
        """
        from airflow.sdk import dag, task
        from airflow.configuration import conf

        @task
        def read():
            return conf.getint("core", "default_task_retries")

        @dag(schedule=None)
        def sample():
            read()

        workflow = sample()
        """,
    )
    assert run_dag_file(source).output("read") != 19


@pytest.mark.parametrize("fail_last", [False, True])
def test_loop_outputs_keep_each_iteration_and_mapped_position(project, fail_last):
    source = write_dag_file(
        project,
        "pipeline.py",
        f"""
        from airflow.sdk import dag, task, task_group

        @dag(schedule=None)
        def example():
            @task_group
            def batch():
                @task
                def items(*, loop):
                    return [loop.index, loop.index + 1]

                @task
                def process(value):
                    if {fail_last} and value == 3:
                        raise ValueError("last item")
                    return value * 10

                process.expand(value=items())

            batch.loop(max_iterations=2)

        workflow = example()
        """,
    )
    if fail_last:
        with pytest.raises(DagExecutionError) as exc:
            run_dag_file(source)
        assert exc.value.result.failures == {("batch.process", (2, 1)): "ValueError: last item"}
        return
    result = run_dag_file(source)
    assert result.output("batch.items") == [[1, 2], [2, 3]]
    assert result.output("batch.process") == [10, 20, 20, 30]
    assert result.output("batch.process", (2, 0)) == 20
    assert result.task_states["batch.process", (1, 0)] == "success"
    assert ("batch.process", (1, 0)) in result.ran
    assert ("batch.process", (2, 0)) in result.ran


@pytest.mark.parametrize(("timeout", "defaults"), [(True, ["yes"]), (True, None), (False, None)])
def test_input_wait_without_a_scheduler(project, timeout, defaults):
    source = write_dag_file(
        project,
        "pipeline.py",
        f"""
        from datetime import timedelta
        from airflow.sdk import dag
        from airflow.providers.standard.operators.hitl import HITLOperator

        @dag(schedule=None)
        def example():
            HITLOperator(task_id="answer", subject="Proceed?", options=["yes", "no"],
                response_timeout=timedelta(milliseconds=1) if {timeout} else None, defaults={defaults!r})

        workflow = example()
        """,
    )
    if not timeout:
        with pytest.raises(LocalRunUsageError, match="response timeout"):
            run_dag_file(source, keep_history=False)
    elif defaults:
        assert run_dag_file(source, keep_history=False).output("answer")["chosen_options"] == defaults
    else:
        with pytest.raises(DagExecutionError) as exc:
            run_dag_file(source, keep_history=False)
        assert exc.value.result.task_states["answer", -1] == "failed"


def test_unsatisfied_dependency_on_a_finished_run_explains_recovery(project):
    source = write_dag_file(
        project,
        "pipeline.py",
        """
        from airflow.sdk import dag, task

        @task(depends_on_past=True)
        def check():
            raise ValueError("broken")

        @dag(schedule=None, catchup=False)
        def example():
            check()

        workflow = example()
        """,
    )
    with pytest.raises(DagExecutionError):
        run_dag_file(source)
    source.write_text(source.read_text().replace('raise ValueError("broken")', 'return "fixed"'))
    with pytest.raises(LocalRunUsageError, match="depends_on_past.*keep_history=False"):
        run_dag_file(source)
    assert query(project, "SELECT state FROM dag_run") == [("failed",), ("failed",)]
    assert run_dag_file(source, keep_history=False).output("check") == "fixed"


@pytest.mark.parametrize("action", ["return", 'raise ValueError("trigger error")'])
@pytest.mark.parametrize("debug", [False, True])
def test_broken_trigger_follows_normal_task_retry_policy(project, action, debug):
    source = write_dag_file(
        project,
        "pipeline.py",
        f"""
        from datetime import timedelta
        from pathlib import Path
        from airflow.sdk import BaseOperator, dag
        from airflow.triggers.base import BaseTrigger, TriggerEvent

        class BrokenTrigger(BaseTrigger):
            def serialize(self):
                return (f"{{__name__}}.BrokenTrigger", {{}})

            async def run(self):
                {action}
                yield TriggerEvent(True)

        def record_retry(context):
            Path(__file__).with_suffix(".retried").touch()

        class Deferring(BaseOperator):
            def execute(self, context):
                if context["ti"].try_number > 1:
                    return "retried"
                self.defer(trigger=BrokenTrigger(), method_name="resume")

            def resume(self, context, event=None):
                return "incorrectly resumed"

        @dag(schedule=None)
        def example():
            Deferring(task_id="deferred", retries=1, retry_delay=timedelta(0), on_retry_callback=record_retry)

        workflow = example()
        """,
    )
    assert run_dag_file(source, debug=debug).output("deferred") == "retried"
    assert source.with_suffix(".retried").exists()


def test_runs_are_kept_with_their_outputs(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)

    first = run_dag_file(source)
    second = run_dag_file(source)

    assert first.output("total") == 12
    assert [first.output("double", i) for i in range(3)] == [2, 4, 6]
    assert first.output("nothing") is None
    assert first.run_id != second.run_id
    assert query(project, "SELECT run_id, state FROM dag_run ORDER BY run_after") == [
        (first.run_id, "success"),
        (second.run_id, "success"),
    ]
    assert query(project, "SELECT DISTINCT triggered_by FROM dag_run") == [("TEST",)]


def test_run_without_history_leaves_the_project_alone(project, capfd):
    result = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), keep_history=False)

    assert result.output("total") == 12
    assert result.project_home is None
    assert not (project / ".airflow").exists()
    err = capfd.readouterr().err
    assert "Creating the project database" not in err
    assert re.search(r"Succeeded in \S+ \(\S+ total\)\. No history kept\n", err)


def test_failure_without_history_does_not_point_to_the_deleted_log(project, capfd):
    source = write_dag_file(
        project,
        "failing.py",
        """
        from airflow.sdk import dag, task

        @task
        def boom():
            raise ValueError("boom")

        @dag(schedule=None)
        def failing():
            boom()

        workflow = failing()
        """,
    )

    with pytest.raises(DagExecutionError):
        run_dag_file(source, keep_history=False)

    err = capfd.readouterr().err
    assert re.search(r"\(\d+ frames of Airflow running the task are left out\)\n", err)
    assert "the task's log has the full traceback" not in err


RUN_JOBS = """
SELECT dag_run.dag_id, dag_run.state, job.job_type, job.state FROM dag_run
JOIN job ON job.id = dag_run.creating_job_id ORDER BY dag_run.run_after
"""


def test_run_is_driven_by_a_job_that_ends_with_it(project):
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))

    assert query(project, RUN_JOBS) == [("example", "success", "LocalRunJob", "success")]


@time_machine.travel("2000-01-01", tick=False)
def test_first_run_reports_progress_without_airflow_internals(project, capfd):
    started = time.monotonic()
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))
    elapsed = time.monotonic() - started

    err = capfd.readouterr().err
    for line in (
        f"Creating the project database in {project / '.airflow'} (first run only)",
        "Running Dag 'example' from pipeline.py (run manual__",
        "  ✓ numbers",
        "  ✓ double[2]",
        "  ✓ total",
    ):
        assert line in err
    # The total also counts the time before the tasks ran, from the call that started the run.
    times = re.search(r"Succeeded in (\d+\.\d)s \((\d+\.\d)s total\)\. History: ", err)
    assert times is not None
    assert float(times[2]) > float(times[1])
    assert float(times[2]) <= elapsed + 0.1
    for noise in (
        "MissingGreenlet",
        "XCom not found",
        "Context impl",
        "[DAG TEST]",
        "Task instance state updated",
    ):
        assert noise not in err


@pytest.mark.parametrize(
    ("debug", "parse_event"),
    [
        pytest.param(False, "Worker startup parse complete", id="supervised"),
        pytest.param(True, "Local run startup parse complete", id="debug"),
    ],
)
def test_task_logs_are_written_where_the_ui_reads_them(project, debug, parse_event):
    source = write_dag_file(
        project,
        "logged.py",
        """
        from airflow.sdk import dag, task

        @task
        def hello():
            print("hello local log")
            return "hi"

        @dag(schedule=None)
        def logged():
            hello()

        workflow = logged()
        """,
    )

    result = run_dag_file(source, debug=debug)

    log_file = (
        project
        / ".airflow"
        / "logs"
        / "dag_id=logged"
        / f"run_id={result.run_id}"
        / "task_id=hello"
        / "attempt=1.log"
    )
    events = [json.loads(line) for line in log_file.read_text().splitlines()]
    # A deployed task's log: the worker's startup in Pre Execute, the task, then Post Execute. A supervised
    # try is a worker's task process; in debug mode the run's own parse of the Dag file fills Pre Execute.
    # Installed listener plugins may log lines of their own in between. What the task printed reaches a
    # supervisor separately from its log events, so its place among them can vary.
    expected = [
        "::group::Pre Execute",
        "DAG bundles loaded: dags-folder",
        f"Filling up the DagBag from {source}",
        parse_event,
        "::endgroup::",
        "Done. Returned value was: hi",
        "::group::Post Execute",
        "Pushing xcom",
        "::endgroup::",
    ]
    assert [e["event"] for e in events if e["event"] in expected] == expected
    by_event = {e["event"]: e for e in events}
    assert by_event[parse_event]["bundle_name"] == "dags-folder"
    assert by_event[parse_event]["dag_file"] == "logged.py"
    assert isinstance(by_event[parse_event]["dag_file_parse_ms"], int)
    assert by_event["hello local log"]["logger"] == "task.stdout"
    assert len({e["ti_id"] for e in events}) == 1


def test_structural_edit_rerun_immediately_gets_a_new_dag_version(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    source.write_text(
        source.read_text().replace(
            "    nothing()\n", "    nothing() >> total.override(task_id='again')([1])\n"
        )
    )

    second = run_dag_file(source)

    assert second.output("again") == 1
    assert query(
        project,
        "SELECT r.run_id, v.version_number FROM dag_run r "
        "JOIN dag_version v ON v.id = r.created_dag_version_id ORDER BY r.run_after",
    ) == [(first.run_id, 1), (second.run_id, 2)]


@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_failed_run_raises_with_result(project, capfd, debug):
    source = write_dag_file(
        project,
        "failing.py",
        """
        from airflow.sdk import dag, task

        @task
        def boom():
            raise ValueError("boom")

        @task
        def after():
            return 1

        @task
        def last():
            return 2

        @dag(schedule=None)
        def failing():
            boom() >> after() >> last()

        workflow = failing()
        """,
    )

    with pytest.raises(DagExecutionError, match=r"failed tasks: boom \(ValueError: boom\)$") as ctx:
        run_dag_file(source, debug=debug)

    assert ctx.value.result.task_states == {
        ("boom", -1): "failed",
        ("after", -1): "upstream_failed",
        ("last", -1): "upstream_failed",
    }
    assert ctx.value.result.failures == {("boom", -1): "ValueError: boom"}
    with pytest.raises(KeyError, match="task state: upstream_failed"):
        ctx.value.result.output("after")
    out, err = capfd.readouterr()
    # The traceback starts in the Dag file; Airflow's frames that ran the task stay in the task's log.
    assert f'  ✗ boom failed\nTraceback (most recent call last):\n  File "{source}", line ' in err
    assert re.search(
        r"\(\d+ frames of Airflow running the task are left out; the task's log has the full", err
    )
    assert (out + err).count("ValueError: boom") == 1
    for noise in ("Task failed with exception", "No tasks to run"):
        assert noise not in out + err
    assert ": boom. History: " in err


@pytest.mark.parametrize(
    ("labels", "run_url", "cwd", "expected"),
    [
        pytest.param(
            ["approve"],
            "http://127.0.0.1:8080/dags/pipeline/runs/manual__1",
            "my project",
            "Waiting for a response to approve. "
            "Respond in the project UI: http://127.0.0.1:8080/dags/pipeline/runs/manual__1",
            id="ui running",
        ),
        pytest.param(
            ["approve"],
            None,
            "my project",
            "Waiting for a response to approve. "
            "To respond, start the project UI in another terminal: airflow standalone --project",
            id="ui not running",
        ),
        pytest.param(
            ["review", "approve"],
            None,
            "my project/steps",
            "Waiting for responses to review, approve. "
            "To respond, start the project UI in another terminal: airflow standalone --project",
            id="several tasks, in a folder of the project",
        ),
        pytest.param(
            ["approve"],
            None,
            "other",
            "Waiting for a response to approve. To respond, start the project UI in another terminal: "
            "cd '{root}' && airflow standalone --project",
            id="in another project",
        ),
    ],
)
def test_a_run_waiting_for_a_response_says_how_to_give_it(tmp_path, labels, run_url, cwd, expected):
    root = tmp_path / "my project"
    (root / "steps").mkdir(parents=True)
    (tmp_path / "other").mkdir()
    for folder in (root, tmp_path / "other"):
        (folder / "pyproject.toml").touch()

    message = runner.describe_input_wait(labels, run_url=run_url, root=root, cwd=tmp_path / cwd)

    assert message == expected.format(root=root)


def test_retried_attempt_is_reported_on_one_line(project, capfd):
    source = write_dag_file(
        project,
        "flaky.py",
        """
        from datetime import timedelta
        from pathlib import Path
        from airflow.sdk import dag, task

        @task(retries=1, retry_delay=timedelta(seconds=2))
        def flaky():
            marker = Path(__file__).with_name("attempted")
            if not marker.exists():
                marker.touch()
                raise ConnectionError("try again")
            return "ok"

        @dag(schedule=None)
        def retrying():
            flaky()

        workflow = retrying()
        """,
    )

    assert run_dag_file(source).output("flaky") == "ok"

    out, err = capfd.readouterr()
    # The wait left by the time the line is printed rounds up to whole seconds.
    assert re.search(
        r"  ↻ flaky failed attempt 1 of 2, retrying in [12]s: ConnectionError: try again\n  ✓ flaky \(try 2\)\n",
        err,
    )
    for noise in ("Traceback", "Task failed with exception", "No tasks to run"):
        assert noise not in out + err


@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_without_retries_each_task_and_rerun_gets_one_attempt(project, capfd, debug):
    source = write_dag_file(
        project,
        "retried.py",
        """
        from datetime import timedelta
        from airflow.sdk import dag, task

        @task(retries=2, retry_delay=timedelta(0))
        def numbers():
            return [1, 2]

        @task(retries=2, retry_delay=timedelta(0))
        def fails(number):
            raise ValueError("boom")

        @dag(schedule=None)
        def retried():
            fails.expand(number=numbers())

        workflow = retried()
        """,
    )

    with pytest.raises(DagExecutionError):
        run_dag_file(source, retries=False, debug=debug)
    with pytest.raises(DagExecutionError):
        run_dag_file(source, task_ids=["fails"], retries=False, debug=debug)

    assert "↻" not in capfd.readouterr().err
    # The mapped instances are created during the run, and the rerun clears them.
    assert query(
        project, "SELECT task_id, try_number, state FROM task_instance WHERE working_set = 1 ORDER BY task_id"
    ) == [("fails", 2, "failed"), ("fails", 2, "failed"), ("numbers", 1, "success")]


@pytest.mark.parametrize(
    ("debug", "expected_state"),
    [
        pytest.param(False, "failed", id="supervised"),
        pytest.param(True, "success", id="debug"),
    ],
)
def test_module_state_starts_fresh_for_each_supervised_try(project, debug, expected_state):
    source = write_dag_file(
        project,
        "counter.py",
        """
        from datetime import timedelta
        from airflow.sdk import dag, task

        ATTEMPTS = 0

        @task(retries=2, retry_delay=timedelta(0))
        def counter():
            global ATTEMPTS
            ATTEMPTS += 1
            if ATTEMPTS < 3:
                raise ValueError(f"attempt {ATTEMPTS} in this process")
            return ATTEMPTS

        @dag(schedule=None)
        def counting():
            counter()

        workflow = counting()
        """,
    )

    try:
        result = run_dag_file(source, debug=debug)
    except DagExecutionError as e:
        result = e.result

    assert result.task_states == {("counter", -1): expected_state}
    assert query(project, "SELECT COUNT(*) FROM task_instance") == [(3,)]


def test_each_try_is_forked_from_the_runs_fork_server(project):
    source = write_dag_file(
        project,
        "family.py",
        """
        import psutil
        from airflow.sdk import dag, task

        @task
        def ancestors():
            return [parent.pid for parent in psutil.Process().parents()[:3]]

        @dag(schedule=None)
        def family():
            ancestors()

        workflow = family()
        """,
    )

    fork_server, run_process, caller = run_dag_file(source).output("ancestors")

    assert caller == os.getpid()
    assert len({fork_server, run_process, caller}) == 3


@mock.patch.dict(os.environ)
@mock.patch.object(runner.ForkServer, "start", autospec=True)
@pytest.mark.parametrize(("new_interpreter", "forks_tries"), [(False, True), (True, False)])
def test_tries_are_forked_unless_a_new_interpreter_is_configured(start, new_interpreter, forks_tries):
    with conf_vars({("core", "execute_tasks_new_python_interpreter"): str(new_interpreter)}):
        fork_server = runner.prepare_supervised_tries()

    assert start.called is forks_tries
    assert (fork_server is start.return_value) is forks_tries


@mock.patch.dict(os.environ)
@mock.patch.object(runner.ForkServer, "start", autospec=True)
@mock.patch.object(runner, "is_ide_debugger_attached", autospec=True)
@pytest.mark.parametrize("debugger", [True, False])
def test_breakpoint_is_left_to_an_ide_debugger(is_attached, _, debugger):
    os.environ.pop("PYTHONBREAKPOINT", None)
    is_attached.return_value = debugger

    runner.prepare_supervised_tries()

    assert ("PYTHONBREAKPOINT" in os.environ) is not debugger


def test_task_that_ends_its_process_fails_only_its_own_try(project, capfd):
    source = write_dag_file(
        project,
        "exits.py",
        """
        import os
        from airflow.sdk import dag, task

        @task
        def crash():
            print("about to exit")
            os._exit(3)

        @task
        def other():
            return 1

        @dag(schedule=None)
        def exits():
            crash()
            other()

        workflow = exits()
        """,
    )

    with pytest.raises(DagExecutionError) as ctx:
        run_dag_file(source)

    assert ctx.value.result.task_states == {("crash", -1): "failed", ("other", -1): "success"}
    assert ctx.value.result.output("other") == 1
    out, err = capfd.readouterr()
    assert "about to exit\n" in out
    assert "  ✗ crash failed\nProcess exited abnormally (exit_code=3)\n" in err


def test_deferred_task_resumes_after_its_trigger(project):
    source = write_dag_file(
        project,
        "deferring.py",
        """
        from datetime import timedelta

        from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
        from airflow.sdk import BaseOperator, dag


        class Waits(BaseOperator):
            def execute(self, context):
                self.defer(
                    trigger=TimeDeltaTrigger(timedelta(0)), method_name="resume", kwargs={"note": "kept"}
                )

            def resume(self, context, event=None, note=None):
                return [note, event is not None]


        @dag(schedule=None)
        def deferring():
            Waits(task_id="waits")


        workflow = deferring()
        """,
    )

    result = run_dag_file(source)

    assert result.output("waits") == ["kept", True]
    log_file = (
        project / ".airflow" / "logs" / "dag_id=deferring" / f"run_id={result.run_id}" / "task_id=waits"
    )
    events = [json.loads(line) for line in (log_file / "attempt=1.log").read_text().splitlines()]
    loggers = [e.get("logger", "") for e in events]
    # Both process starts, and the trigger between them, log to the one attempt.
    assert [e["event"] for e in events].count("::group::Pre Execute") == 2
    assert any(name.startswith("airflow.providers.standard.triggers") for name in loggers)


def test_outputs_are_the_objects_tasks_returned(project, monkeypatch):
    source = write_dag_file(
        project,
        "objects.py",
        """
        import datetime
        from dataclasses import dataclass
        from airflow.sdk import dag, task

        @dataclass
        class Summary:
            rows: int

        @task
        def when():
            return datetime.datetime(2026, 1, 1)

        @task
        def tags():
            return {"a", "b"}

        @task
        def summary():
            return Summary(rows=3)

        @dag(schedule=None)
        def objects():
            when()
            tags()
            summary()

        workflow = objects()
        """,
    )
    # As under ``python objects.py``: the caller has the file imported, under a name of its own.
    spec = importlib.util.spec_from_file_location("callers_objects", source)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "callers_objects", module)
    spec.loader.exec_module(module)

    result = run_dag_file(source)

    assert result.output("when") == datetime.datetime(2026, 1, 1)
    assert result.output("tags") == {"a", "b"}
    assert result.output("summary") == module.Summary(rows=3)


def test_outputs_come_with_short_reprs_made_where_the_dag_file_is_imported(project):
    source = write_dag_file(
        project,
        "objects.py",
        """
        from dataclasses import dataclass
        from airflow.sdk import dag, task

        @dataclass
        class Summary:
            rows: int

        @task
        def summary():
            return Summary(rows=3)

        @task
        def text():
            return "x" * 200

        @dag(schedule=None)
        def objects():
            summary()
            text()

        workflow = objects()
        """,
    )

    result = run_dag_file(source)

    with pytest.raises(
        ValueError, match="Summary is defined in objects.py, which this process has not imported"
    ):
        result.output("summary")
    assert result.output_reprs[("summary", -1, "return_value")] == "Summary(rows=3)"
    assert len(result.output_reprs[("text", -1, "return_value")]) < 100


@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_tasks_pass_the_classes_the_project_allows(project, debug):
    with (project / "pyproject.toml").open("a") as pyproject:
        pyproject.write(
            '[tool.airflow]\nallowed_deserialization_classes = ["unusual_prefix_*_scores.Score"]\n'
        )
    source = write_dag_file(
        project,
        "scores.py",
        """
        from dataclasses import dataclass
        from airflow.sdk import dag, task

        @dataclass
        class Score:
            value: int

        @task
        def score():
            return Score(value=3)

        @task
        def report(score):
            return f"score {score.value}"

        @dag(schedule=None)
        def scores():
            report(score())

        workflow = scores()
        """,
    )

    assert run_dag_file(source, debug=debug).output("report") == "score 3"


TWO_DAGS = """
from airflow.sdk import dag, task

@task
def t():
    return 1

@dag(schedule=None)
def first():
    t()

@dag(schedule=None)
def second():
    t()

a = first()
b = second()
"""


@pytest.mark.parametrize(
    ("source", "dag_id", "error", "match"),
    [
        pytest.param(
            "import not_a_real_module\n",
            None,
            LocalRunDagFileError,
            r"(?s)Importing .*broken\.py failed:.*No module named 'not_a_real_module'",
            id="import-error",
        ),
        pytest.param(
            "from airflow.sdk import dag\n", None, LocalRunDagFileError, "No Dags found in", id="no-dags"
        ),
        pytest.param(
            TWO_DAGS,
            None,
            LocalRunUsageError,
            r"defines several Dags \(first, second\); choose one",
            id="several",
        ),
        pytest.param(
            TWO_DAGS,
            "third",
            LocalRunUsageError,
            "does not define Dag 'third' at module level. It defines: first, second",
            id="unknown",
        ),
        pytest.param(
            "from airflow.sdk import dag\n",
            "example",
            LocalRunDagFileError,
            r"does not define Dag 'example' at module level\. A local run imports",
            id="unknown-in-a-file-without-dags",
        ),
        pytest.param(
            PIPELINE + "workflow.run()\n",
            None,
            LocalRunDagFileError,
            r"Call example\.run\(\) under `if __name__ == \"__main__\":`",
            id="unguarded-run",
        ),
    ],
)
def test_setup_errors_say_what_to_fix(project, source, dag_id, error, match):
    path = write_dag_file(project, "broken.py", source)

    with pytest.raises(error, match=match):
        run_dag_file(path, dag_id=dag_id)


@pytest.mark.parametrize(
    ("main_call", "expected_code", "expected_runs"),
    [
        pytest.param("workflow.run()", 0, 1, id="command-line"),
        pytest.param('workflow.run(task_ids=["double"])', 1, 1, id="differs-from-run"),
    ],
)
def test_a_dag_file_run_as_a_script_takes_airflow_runs_options(
    project, main_call, expected_code, expected_runs
):
    source = write_dag_file(
        project,
        "pipeline.py",
        PIPELINE
        + f'\nif __name__ == "__main__":\n    result = {main_call}\n    print("total:", result.output("total"))\n',
    )
    run_dag_file(source)

    script = subprocess.run(
        [sys.executable, str(source), "--task", "total"],
        cwd=project,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert script.returncode == expected_code, script.stderr
    if expected_code:
        assert (
            "--task on the command line gives ['total'], but run() gives task_ids=['double']" in script.stderr
        )
    else:
        assert "total (try 2)" in script.stderr
        assert "total: 12" in script.stdout
    assert query(project, "SELECT COUNT(*) FROM dag_run") == [(expected_runs,)]


def test_import_failure_is_reported_once(project, capfd):
    path = write_dag_file(project, "broken.py", "import not_a_real_module\n")

    with pytest.raises(LocalRunError, match=r"No module named 'not_a_real_module'$"):
        run_dag_file(path)

    out, err = capfd.readouterr()
    assert "not_a_real_module" not in out + err


def test_conf_that_breaks_a_param_is_refused_before_the_run_starts(project):
    source = write_dag_file(
        project,
        "params.py",
        """
        from airflow.sdk import Param, dag, task

        @task
        def show():
            pass

        @dag(schedule=None, params={"n": Param(1, type="integer")})
        def with_params():
            show()

        workflow = with_params()
        """,
    )

    with pytest.raises(LocalRunUsageError, match="The run's conf gives Dag 'with_params' an invalid 'n'"):
        run_dag_file(source, run_conf={"n": "nope"})
    assert query(project, "SELECT COUNT(*) FROM dag_run") == [(0,)]


def test_dag_file_below_the_project_root_imports_from_the_root(project):
    (project / "sub").mkdir()
    write_dag_file(project, "sub/helper.py", "VALUE = 'from helper'\n")
    dag_file = """
        from airflow.sdk import dag, task
        import helper

        @task
        def show():
            return helper.VALUE

        @dag(schedule=None)
        def helped():
            show()

        workflow = helped()
        """
    source = write_dag_file(project, "sub/pipeline.py", dag_file)

    with pytest.raises(
        LocalRunError,
        match=r"'helper' is next to pipeline.py, .* import it as sub\.helper, .*python -m sub\.pipeline",
    ):
        run_dag_file(source)

    write_dag_file(project, "sub/pipeline.py", dag_file.replace("import helper", "from sub import helper"))
    assert run_dag_file(source).output("show") == "from helper"


def test_dag_id_selection(project):
    path = write_dag_file(project, "two.py", TWO_DAGS)

    assert run_dag_file(path, dag_id="second").dag_id == "second"


def test_dag_id_used_by_another_existing_file_is_refused(project):
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))
    copy = write_dag_file(project, "copy_of_pipeline.py", PIPELINE)

    with pytest.raises(LocalRunDagFileError, match="Dag ID 'example' is already used by pipeline.py"):
        run_dag_file(copy)


def test_moved_dag_file_keeps_its_history(project):
    first = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))
    (project / "pipeline.py").rename(project / "renamed.py")

    second = run_dag_file(project / "renamed.py")

    assert query(project, "SELECT run_id FROM dag_run ORDER BY run_after") == [
        (first.run_id,),
        (second.run_id,),
    ]


def test_database_from_newer_airflow_is_refused(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    run_dag_file(source)
    with sqlite3.connect(project / ".airflow" / "airflow.db") as conn:
        conn.execute("UPDATE alembic_version SET version_num = 'ffffffffffff'")

    with pytest.raises(
        LocalRunConfigError, match=r"created by a newer Airflow version \(schema ffffffffffff\)"
    ):
        run_dag_file(source)


def write_project_secrets_backend(project: Path, backend: str, **backend_kwargs: str) -> None:
    # A JSON string is a TOML string too, but a JSON object is not a TOML table.
    kwargs = ", ".join(f"{key} = {json.dumps(value)}" for key, value in backend_kwargs.items())
    with (project / "pyproject.toml").open("a") as pyproject:
        pyproject.write(f"\n[tool.airflow.secrets]\nbackend = {json.dumps(backend)}\n")
        pyproject.write(f"backend_kwargs = {{ {kwargs} }}\n")


@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_project_secrets_backend_is_looked_in_before_the_environment_and_the_run_files(
    project, tmp_path, monkeypatch, debug
):
    backend_connections = tmp_path / "backend-connections.json"
    backend_connections.write_text(json.dumps({"warehouse": "sqlite://backend", "api": "http://backend"}))
    backend_variables = tmp_path / "backend-variables.json"
    backend_variables.write_text(json.dumps({"region": "eu", "tier": "dev", "owner": "backend"}))
    write_project_secrets_backend(
        project,
        "airflow.secrets.local_filesystem.LocalFilesystemBackend",
        connections_file_path=str(backend_connections),
        variables_file_path=str(backend_variables),
    )
    run_connections = tmp_path / "run-connections.json"
    run_connections.write_text(
        json.dumps({"api": "http://file", "cache": "sqlite://file", "queue": "http://file"})
    )
    run_variables = tmp_path / "run-variables.json"
    run_variables.write_text(json.dumps({"tier": "file", "stage": "file", "mode": "file"}))
    monkeypatch.setenv("AIRFLOW_CONN_API", "http://env")
    monkeypatch.setenv("AIRFLOW_CONN_QUEUE", "http://env")
    monkeypatch.setenv("AIRFLOW_VAR_OWNER", "env")
    monkeypatch.setenv("AIRFLOW_VAR_STAGE", "env")
    source = write_dag_file(
        project,
        "secrets.py",
        """
        from airflow.sdk import Connection, Variable, dag, task

        REGION = Variable.get("region")

        @task
        def read():
            return [
                REGION,
                Variable.get("tier"),
                Variable.get("owner"),
                Variable.get("stage"),
                Variable.get("mode"),
                Connection.get("warehouse").host,
                Connection.get("api").host,
                Connection.get("cache").host,
                Connection.get("queue").host,
            ]

        @dag(schedule=None)
        def secrets():
            read()

        workflow = secrets()
        """,
    )

    result = run_dag_file(source, connections_file=run_connections, variables_file=run_variables, debug=debug)

    # The project's backend answers `region`, `tier`, `owner`, `warehouse` and `api`, even where the
    # environment or a file has them too; the environment answers `stage` and `queue` over the file; only
    # a file has `mode` and `cache`.
    assert result.output("read") == [
        "eu",
        "dev",
        "backend",
        "env",
        "file",
        "backend",
        "backend",
        "file",
        "env",
    ]


READ_SETTINGS = """
from airflow.sdk import dag, task
from airflow.sdk.configuration import conf


@task
def read():
    return [
        conf.get("core", "dags_folder"),
        conf.get("core", "load_examples"),
        conf.get("core", "default_task_retries"),
    ]


@dag(schedule=None)
def settings():
    read()


workflow = settings()
"""


def test_settings_in_the_shell_are_inherited_but_for_those_the_project_controls(project, monkeypatch):
    monkeypatch.setenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "postgresql://deployment/airflow")
    monkeypatch.setenv("AIRFLOW__CORE__DAGS_FOLDER", "/deployment/dags")
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "True")
    monkeypatch.setenv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", "7")

    result = run_dag_file(write_dag_file(project, "settings.py", READ_SETTINGS))

    dags_folder, load_examples, retries = result.output("read")
    assert Path(dags_folder).resolve() == project.resolve()
    assert load_examples == "False"
    assert retries == "7"
    # The project's database holds the run: a task cannot open a database, so this is where it is recorded.
    assert query(project, "SELECT dag_id FROM dag") == [("settings",)]


def test_project_options_replace_the_settings_in_the_shell(project, monkeypatch):
    monkeypatch.setenv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", "7")
    with (project / "pyproject.toml").open("a") as pyproject:
        pyproject.write("\n[tool.airflow.core]\ndefault_task_retries = 2\n")

    result = run_dag_file(write_dag_file(project, "settings.py", READ_SETTINGS))

    assert result.output("read")[2] == "2"


def test_history_is_private_to_its_owner(project):
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))

    assert stat.S_IMODE((project / ".airflow").stat().st_mode) == 0o700


def test_project_secrets_backend_that_cannot_be_created_stops_the_run(project):
    write_project_secrets_backend(project, "missing_provider.secrets.Backend")
    source = write_dag_file(project, "pipeline.py", PIPELINE)

    with pytest.raises(
        LocalRunConfigError,
        match=r"The secrets backend missing_provider\.secrets\.Backend that pyproject\.toml names could not "
        r"be set up: ModuleNotFoundError: No module named 'missing_provider'",
    ):
        run_dag_file(source)
    assert not (project / ".airflow" / "airflow.db").exists()


@pytest.mark.parametrize(
    ("settings", "reason"),
    [
        pytest.param(
            'queue_to_coordinator = { typescript = "ts" }',
            r"\[sdk\] queue_to_coordinator references invalid coordinator key: 'ts'",
            id="queue-to-a-missing-coordinator",
        ),
        pytest.param(
            'coordinators = { ts = { classpath = "missing_module.Coordinator" } }',
            r"Cannot import coordinator 'ts': No module named 'missing_module'",
            id="class-that-cannot-be-imported",
        ),
        pytest.param(
            'coordinators = { ts = { classpath = "airflow.sdk.coordinators.node.NodeCoordinator", '
            "kwargs = { unknown = 1 } } }",
            r"Cannot instantiate coordinator 'ts': .*unexpected keyword argument 'unknown'",
            id="arguments-the-class-does-not-take",
        ),
    ],
)
def test_project_coordinators_that_cannot_be_used_stop_the_run(project, settings, reason):
    (project / "pyproject.toml").write_text(f"[tool.airflow.sdk]\n{settings}\n")
    source = write_dag_file(project, "pipeline.py", PIPELINE)

    with pytest.raises(
        LocalRunConfigError, match=rf"\[tool\.airflow\.sdk\] in pyproject\.toml cannot be used: {reason}"
    ):
        run_dag_file(source)
    assert not (project / ".airflow" / "airflow.db").exists()


TS_EXAMPLE = AIRFLOW_ROOT_PATH / "ts-sdk" / "example"
# The example's bundle declares more than one Dag in TypeScript.
NATIVE_DAG_ID = "typescript_native_example"
TS_SETTINGS = """
[tool.airflow.sdk]
coordinators = { ts = { classpath = "airflow.sdk.coordinators.node.NodeCoordinator" } }
queue_to_coordinator = { typescript = "ts" }
"""


@pytest.fixture
def typescript_project(project) -> Path:
    """A project with the TypeScript SDK's example Dag and its bundle, which run on Node 22 or later."""
    bundle = TS_EXAMPLE / "dist" / "bundle.min.mjs"
    if not bundle.is_file():
        pytest.skip(f"{bundle} is not built; ts-sdk/example/README.md says how to build it")
    node = shutil.which("node")
    version = subprocess.check_output([node, "--version"], text=True).strip() if node else "none"
    if not node or int(version.removeprefix("v").split(".")[0]) < 22:
        pytest.skip(f"The TypeScript SDK needs Node 22 or later on PATH, not {version}")
    (project / "pyproject.toml").write_text(TS_SETTINGS)
    shutil.copy(TS_EXAMPLE / "dags" / "typescript_example.py", project)
    (project / "dist").mkdir()
    shutil.copy(bundle, project / "dist")
    return project


def test_typescript_stub_tasks_run_on_node(typescript_project, tmp_path):
    connections = tmp_path / "connections.json"
    connections.write_text(
        json.dumps({"typescript_example_http": {"conn_type": "http", "host": "example.com", "login": "me"}})
    )

    result = run_dag_file(typescript_project / "typescript_example.py", connections_file=connections)

    assert result.state == "success", result.failures
    assert result.output("build_message") == {
        "message": "hello from TypeScript; upstream=hello from Python",
        "upstream": "hello from Python",
    }
    assert result.output("build_message", key="typescript_message") == (
        "hello from TypeScript; upstream=hello from Python"
    )
    assert result.output("read_connection") == {
        "id": "typescript_example_http",
        "type": "http",
        "host": "example.com",
        "login": "me",
        "hasPassword": False,
    }
    assert result.output("write_and_read_task_state") == {
        "jobId": result.run_id,
        "scratchBeforeDelete": {"attempt": 1},
        "scratchAfterDelete": None,
    }
    assert result.output("clear_task_state") == {"afterClear": None}


def test_a_file_no_runtime_parses_is_refused(project):
    source = project / "pipeline.txt"
    source.touch()

    with pytest.raises(
        LocalRunUsageError,
        match=r"needs a Python Dag file or a native Dag file, such as a TypeScript bundle packed by "
        r"airflow-ts-pack; .*pipeline\.txt is neither$",
    ):
        run_dag_file(source)
    assert not (project / ".airflow" / "airflow.db").exists()


@pytest.mark.parametrize(
    ("pyproject", "fix"),
    [
        pytest.param(
            '[project]\nname = "demo"\nversion = "0"\n',
            r"\[tool\.airflow\.sdk\] in pyproject\.toml configures none\. Add one to its coordinators table",
            id="pyproject-without-runtimes",
        ),
        pytest.param(
            None,
            r"no pyproject\.toml configures one\. Create a pyproject\.toml at the project's root, and add one "
            r"to the coordinators table of its \[tool\.airflow\.sdk\]",
            id="no-pyproject",
        ),
    ],
)
def test_a_native_dag_file_needs_its_runtime_configured(tmp_path, pyproject, fix):
    if pyproject is not None:
        (tmp_path / "pyproject.toml").write_text(pyproject)
    source = tmp_path / "bundle.min.mjs"
    # The comment airflow-ts-pack starts a bundle with.
    source.write_text("//# airflowBundle={}\n")

    with pytest.raises(
        LocalRunConfigError,
        match=rf"bundle\.min\.mjs is a native Dag file that a NodeCoordinator runs, and {fix}, with "
        r"classpath = 'airflow\.sdk\.coordinators\.node\.NodeCoordinator'; then route the Dag's queue to "
        r"it in queue_to_coordinator\.$",
    ):
        run_dag_file(source, keep_history=False)


def test_debug_is_refused_for_a_native_dag_file(project):
    (project / "pyproject.toml").write_text(TS_SETTINGS)
    source = project / "bundle.min.mjs"
    source.touch()

    with pytest.raises(
        LocalRunUsageError,
        match=r"--debug runs each task in this Python process, and the tasks of bundle\.min\.mjs run in the "
        r"runtime of a NodeCoordinator$",
    ):
        run_dag_file(source, debug=True)
    assert not (project / ".airflow" / "airflow.db").exists()


def test_a_native_dag_file_that_does_not_parse_stops_the_run(project):
    (project / "pyproject.toml").write_text(TS_SETTINGS)
    source = project / "bundle.min.mjs"
    source.write_text("//# airflowBundle={}\n")

    with pytest.raises(
        LocalRunDagFileError,
        match=r"Parsing .*bundle\.min\.mjs failed:\nCannot start the Lang-SDK runtime: ValueError: ",
    ):
        run_dag_file(source, keep_history=False)


@pytest.mark.parametrize(
    ("routes", "request_args", "error", "message"),
    [
        pytest.param(
            '{ other = "ts" }',
            {"dag_id": NATIVE_DAG_ID},
            LocalRunConfigError,
            r"Dag 'typescript_native_example' runs on a NodeCoordinator, but these tasks' queues route "
            r"elsewhere: queue 'typescript' of 'extract\.north', 'extract\.south', 'summarize' and \d+ more\. "
            r"Map each queue to your NodeCoordinator in queue_to_coordinator of \[tool\.airflow\.sdk\] in "
            r"pyproject\.toml\.$",
            id="queue-routed-elsewhere",
        ),
        pytest.param(
            '{ typescript = "ts" }',
            {"dag_id": "missing"},
            LocalRunUsageError,
            r"bundle\.min\.mjs does not define Dag 'missing'\. It defines: typescript_loop_example, "
            r"typescript_native_example\.$",
            id="dag-it-does-not-define",
        ),
        pytest.param(
            '{ typescript = "ts" }',
            {
                "dag_id": NATIVE_DAG_ID,
                "task_ids": ["summarize"],
                "inputs": {"extract.north": {"region": "north", "rows": 5}},
            },
            LocalRunUsageError,
            r"^No input given for extract\.south, read by summarize$",
            id="input-it-binds-not-given",
        ),
    ],
)
def test_a_native_dag_file_is_parsed_by_its_runtime(typescript_project, routes, request_args, error, message):
    (typescript_project / "pyproject.toml").write_text(TS_SETTINGS.replace('{ typescript = "ts" }', routes))

    with pytest.raises(error, match=message):
        run_dag_file(typescript_project / "dist" / "bundle.min.mjs", keep_history=False, **request_args)


def test_a_dag_written_in_typescript_runs_on_node(typescript_project):
    # Not the whole Dag: its last task triggers a run that no scheduler runs here, and waits for it.
    result = run_dag_file(
        typescript_project / "dist" / "bundle.min.mjs", dag_id=NATIVE_DAG_ID, task_ids=["cleanup"]
    )

    assert result.state == "success", result.failures
    assert result.output("summarize") == {"total": 3, "regions": 2}
    assert {task_id: result.task_states[task_id, -1] for task_id in ("load_rows", "report_empty")} == {
        "load_rows": "success",
        "report_empty": "skipped",
    }
    with sqlite3.connect(typescript_project / ".airflow" / "airflow.db") as connection:
        stored = connection.execute(
            "SELECT language FROM dag_code WHERE dag_id = 'typescript_native_example'"
        )
        assert stored.fetchall() == [("typescript",)]


def test_a_bundle_older_than_a_source_it_was_packed_from_is_warned_about(typescript_project, capfd):
    bundle = typescript_project / "dist" / "bundle.min.mjs"
    # The example is packed from its own directory, so its sources are recorded under src/.
    (typescript_project / "src").mkdir()
    (typescript_project / "src" / "native.ts").touch()
    os.utime(bundle, (100, 100))

    result = run_dag_file(bundle, dag_id=NATIVE_DAG_ID, task_ids=["extract.south"], keep_history=False)

    assert result.state == "success", result.failures
    assert (
        "Warning: dist/bundle.min.mjs is older than src/native.ts, which it was built from, so the run does "
        "not have the latest changes. Build it again to run them." in capfd.readouterr().err
    )


def test_a_typescript_task_runs_with_inputs_for_the_outputs_its_arguments_bind(typescript_project):
    result = run_dag_file(
        typescript_project / "dist" / "bundle.min.mjs",
        dag_id=NATIVE_DAG_ID,
        task_ids=["summarize"],
        inputs={
            "extract.north": {"region": "north", "rows": 5},
            "extract.south": {"region": "south", "rows": 2},
        },
        keep_history=False,
    )

    assert result.state == "success", result.failures
    assert result.output("summarize") == {"total": 7, "regions": 2}


def test_a_task_in_a_typescript_loop_cannot_be_given_an_input(typescript_project):
    with pytest.raises(LocalRunUsageError, match="refine.accurateEnough is in a mapped task group or a loop"):
        run_dag_file(
            typescript_project / "dist" / "bundle.min.mjs",
            dag_id="typescript_loop_example",
            task_ids=["finished"],
            inputs={"refine.accurateEnough": {"stop": True, "reason": "given"}},
            keep_history=False,
        )


NATIVE_SOURCE = 'export const dag = new Dag("native");\n'


def build_native_dag(bundle: Path, root: Path) -> LazyDeserializedDAG:
    """The Dag a runtime of another language parses from ``bundle``: stub tasks that bind their arguments."""
    with DAG("native", schedule=None) as dag:

        @task.stub(queue="typescript")
        def extract(): ...

        @task.stub(queue="typescript")
        def summarize(rows): ...

        summarize(extract())
    dag.fileloc = str(bundle)
    dag.relative_fileloc = bundle.relative_to(root).as_posix()
    return LazyDeserializedDAG.from_dag(dag)


@pytest.fixture
def clean_db():
    def clear():
        clear_db_runs()
        clear_db_jobs()
        clear_db_dag_code()
        clear_db_serialized_dags()
        clear_db_dags()

    clear()
    yield
    clear()


@pytest.mark.db_test
@pytest.mark.usefixtures("clean_db")
def test_a_native_dag_is_stored_with_its_own_source_and_runs_as_parsed(tmp_path):
    bundle = tmp_path / "dist" / "bundle.min.mjs"
    native = build_native_dag(bundle, tmp_path)
    parsed = DagFileParsingResult(
        fileloc=str(bundle),
        serialized_dags=[native],
        dag_source_codes={"native": DagSourceCode(source_code=NATIVE_SOURCE, language="typescript")},
    )

    with create_session() as session:
        runner.register_dags(parsed, bundle, tmp_path, DagBundlesManager(), session=session)
        _, dag_run = runner.create_dag_run(
            DagSerialization.from_dict(native.data), None, DagRunTriggeredByType.TEST, session=session
        )

        dag_code = DagCode.get_latest_dagcode("native", session=session)
        assert (dag_code.source_code, dag_code.language) == (NATIVE_SOURCE, "typescript")
        assert session.get_one(DagModel, "native").relative_fileloc == "dist/bundle.min.mjs"
        assert sorted(ti.task_id for ti in dag_run.get_task_instances(session=session)) == [
            "extract",
            "summarize",
        ]


def test_an_input_a_native_task_binds_must_be_given(tmp_path):
    dag = DagSerialization.from_dict(build_native_dag(tmp_path / "bundle.min.mjs", tmp_path).data)
    selection = runner.TaskSelection(
        task_ids=("summarize",),
        task_group_ids=(),
        include_upstream=False,
        include_downstream=False,
        run_id=None,
        inputs={},
    )

    with pytest.raises(runner.UsageSetupError, match=r"^No input given for extract, read by summarize$"):
        runner.check_inputs(dag, {"summarize"}, selection)


GROUPED = """
from airflow.sdk import dag, task, task_group


@task
def extract():
    return 1


@task_group
def transform(value):
    @task
    def add(number):
        return number + 1

    @task
    def scale(number):
        return number * 10

    return scale(add(value))


@task
def load(value):
    return value


@dag(schedule=None)
def grouped():
    load(transform(extract()))


workflow = grouped()
"""

CURRENT_TRIES = """
SELECT task_instance.task_id, task_instance.region_index, task_instance.try_number FROM task_instance
WHERE task_instance.working_set = 1 ORDER BY task_instance.task_id, task_instance.region_index
"""


def test_rerun_runs_the_selected_task_with_the_outputs_its_run_kept(project, capfd):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    source.write_text(textwrap.dedent(PIPELINE).replace("return sum(values)", "return sum(values) * 10"))
    capfd.readouterr()

    rerun = run_dag_file(source, task_ids=["total"])

    err = capfd.readouterr().err
    assert f"Rerunning total in run {first.run_id}, with the outputs of double, numbers\n" in err
    assert "  ✓ total (try 2)\n" in err
    assert rerun.run_id == first.run_id
    assert rerun.output("total") == 120
    assert rerun.ran == {("total", -1)}
    assert [row for row in query(project, CURRENT_TRIES) if row[2] != 1] == [("total", -1, 2)]
    # The rerun's own job drove the run.
    assert query(project, RUN_JOBS) == [("example", "success", "LocalRunJob", "success")]
    assert query(project, "SELECT COUNT(*) FROM job") == [(2,)]


def test_rerun_of_a_mapped_task_and_what_feeds_it_expands_it_again(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    run_dag_file(source)

    rerun = run_dag_file(source, task_ids=["numbers"], include_downstream=True)

    assert rerun.ran == {("numbers", -1), ("double", 0), ("double", 1), ("double", 2), ("total", -1)}
    assert rerun.output("total") == 12


def test_rerun_after_a_structural_edit_moves_the_run_to_the_new_dag_version(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    run_dag_file(source)
    source.write_text(
        textwrap.dedent(PIPELINE).replace("@dag(schedule=None)", "@dag(schedule=None, tags=['edited'])")
    )

    run_dag_file(source, task_ids=["total"])

    assert query(
        project,
        "SELECT DISTINCT dag_version.version_number FROM dag_run "
        "JOIN dag_version ON dag_version.id = dag_run.created_dag_version_id",
    ) == [(2,)]


@pytest.mark.parametrize(
    ("selection", "expected_ran"),
    [
        pytest.param({"task_ids": [("double", 1)]}, {("double", 1)}, id="one-map-index"),
        pytest.param(
            {"task_ids": ["double"], "include_downstream": True},
            {("double", 0), ("double", 1), ("double", 2), ("total", -1)},
            id="downstream",
        ),
        pytest.param(
            {"task_ids": ["total"], "include_upstream": True},
            {("numbers", -1), ("double", 0), ("double", 1), ("double", 2), ("total", -1)},
            id="upstream",
        ),
    ],
)
def test_rerun_selects_relatives_as_clear_does(project, selection, expected_ran):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    run_dag_file(source)

    rerun = run_dag_file(source, **selection)

    assert rerun.ran == expected_ran
    assert rerun.output("total") == 12


def test_rerun_of_a_task_group_reruns_each_of_its_tasks(project):
    source = write_dag_file(project, "grouped.py", GROUPED)
    run_dag_file(source)

    rerun = run_dag_file(source, task_group_ids=["transform"])

    assert rerun.ran == {("transform.add", -1), ("transform.scale", -1)}
    assert rerun.output("load") == 20


def test_rerun_uses_the_latest_run_that_has_the_inputs(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    source.write_text(textwrap.dedent(PIPELINE).replace("return number * 2", "raise ValueError('boom')"))
    with pytest.raises(DagExecutionError) as failed:
        run_dag_file(source)

    assert run_dag_file(source, task_ids=["total"]).run_id == first.run_id
    with pytest.raises(LocalRunError, match="lacks the outputs total needs: double did not run successfully"):
        run_dag_file(source, task_ids=["total"], run_id=failed.value.result.run_id)


STATEFUL = """
from datetime import timedelta

from airflow.sdk import dag, get_current_context, task


def count_tries():
    store = get_current_context()["task_state_store"]
    tries = store.get("tries", 0) + 1
    store.set("tries", tries)
    return tries


@task(retries=1, retry_delay=timedelta(0))
def first():
    tries = count_tries()
    if tries == 1:
        raise RuntimeError("its first try fails")
    return tries


@task
def second(value):
    return count_tries()


@task
def each(number):
    return count_tries()


@dag(schedule=None)
def stateful():
    second(first())
    each.expand(number=[1, 2])


workflow = stateful()
"""


def test_rerun_starts_over_unless_it_keeps_task_state(project, capfd):
    source = write_dag_file(project, "stateful.py", STATEFUL)
    first = run_dag_file(source)
    assert (first.output("first"), first.output("second")) == (2, 1)
    capfd.readouterr()

    rerun = run_dag_file(source, task_ids=["first"], include_downstream=True)

    # The rerun's first try starts over, so it fails; its retry resumes from what that try stored.
    assert (rerun.output("first"), rerun.output("second")) == (2, 1)
    err = capfd.readouterr().err
    assert f"Rerunning first in run {first.run_id}\n" in err
    assert "retrying: RuntimeError: its first try fails\n" in err

    kept = run_dag_file(source, task_ids=["first"], include_downstream=True, keep_task_state=True)

    assert (kept.output("first"), kept.output("second")) == (3, 2)
    assert f"Rerunning first in run {first.run_id}, keeping task state\n" in capfd.readouterr().err


def test_rerun_of_one_map_index_discards_only_its_task_state(project):
    source = write_dag_file(project, "stateful.py", STATEFUL)
    run_dag_file(source)
    run_dag_file(source, task_ids=["each"], keep_task_state=True)

    rerun = run_dag_file(source, task_ids=[("each", 1)])

    assert rerun.output("each") == [2, 1]
    assert query(
        project,
        "SELECT region_index, value FROM task_state_store WHERE task_id = 'each' ORDER BY region_index",
    ) == [(0, "2"), (1, "1")]


@pytest.mark.parametrize(
    ("task_id", "match"),
    [
        pytest.param(
            "first", "No earlier run to rerun first in, so there is no task state to keep", id="no-run"
        ),
        pytest.param(
            "second",
            "No earlier run has the outputs second needs, so there is no task state to keep",
            id="no-outputs",
        ),
    ],
)
def test_keeping_task_state_needs_an_earlier_run_to_rerun_in(project, task_id, match):
    source = write_dag_file(project, "stateful.py", STATEFUL)

    with pytest.raises(LocalRunUsageError, match=match):
        run_dag_file(source, task_ids=[task_id], keep_task_state=True)

    assert query(project, "SELECT COUNT(*) FROM dag_run") == [(0,)]


def test_keeping_task_state_says_when_the_run_it_needs_is_in_use(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)

    with hold_run_lock(project, first.run_id):
        with pytest.raises(
            LocalRunUsageError, match=re.escape(f"Run {first.run_id} has what total needs but is in use")
        ):
            run_dag_file(source, task_ids=["total"], keep_task_state=True)


@pytest.fixture(scope="module")
def finished_project(tmp_path_factory) -> Path:
    """A project with one finished run of PIPELINE, for reruns refused before they change anything."""
    project = tmp_path_factory.mktemp("finished")
    (project / "pyproject.toml").write_text('[project]\nname = "demo"\nversion = "0"\n')
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))
    return project


@pytest.mark.parametrize(
    ("selection", "match"),
    [
        pytest.param(
            {"task_ids": ["totl"]}, "Dag 'example' has no task 'totl'. Did you mean 'total'?", id="task"
        ),
        pytest.param({"task_group_ids": ["nope"]}, "Dag 'example' has no task group 'nope'.$", id="group"),
        pytest.param({"task_ids": [("total", 3)]}, "Task 'total' is not mapped", id="not-mapped"),
        pytest.param(
            {"task_ids": [("double", 7)]}, r"has no map index 7 in run \S+; it has 0, 1, 2", id="map-index"
        ),
        pytest.param(
            {"task_ids": ["total"], "run_id": "nope"}, "Dag 'example' has no run 'nope'", id="run-id"
        ),
    ],
)
def test_rerun_of_what_the_dag_or_run_lacks_is_refused(finished_project, selection, match):
    with pytest.raises(LocalRunUsageError, match=match):
        run_dag_file(finished_project / "pipeline.py", **selection)


SKIPPED_TRIES = """
SELECT task_instance.task_id, task_instance.start_date IS NULL, task_instance_note.content FROM task_instance
LEFT JOIN task_instance_note ON task_instance_note.ti_id = task_instance.id
WHERE task_instance.run_id = '{run_id}' AND task_instance.state = 'skipped' ORDER BY task_instance.task_id
"""


@pytest.mark.parametrize(
    ("task_id", "heading", "expected_ran", "skipped"),
    [
        pytest.param(
            "total",
            "No earlier run has the outputs total needs; running double, numbers first, in run ",
            {("numbers", -1), ("double", 0), ("double", 1), ("double", 2), ("total", -1)},
            ["nothing"],
            id="needs-inputs",
        ),
        pytest.param(
            "numbers",
            "No earlier run to rerun numbers in; running numbers in run ",
            {("numbers", -1)},
            ["double", "nothing", "total"],
            id="no-inputs",
        ),
    ],
)
def test_selection_without_an_earlier_run_runs_in_a_new_run(
    project, capfd, task_id, heading, expected_ran, skipped
):
    result = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), task_ids=[task_id])

    assert heading + result.run_id in capfd.readouterr().err
    assert result.ran == expected_ran
    assert result.state == "success"
    # Skipped without a start date, unlike a task the Dag skips itself.
    assert query(project, SKIPPED_TRIES.format(run_id=result.run_id)) == [
        (task, 1, f"Not selected: {task_id} did not need it") for task in skipped
    ]
    assert query(project, "SELECT content FROM dag_run_note") == [(f"Selected: {task_id}",)]


def test_selection_with_a_new_conf_runs_in_a_new_run(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)

    result = run_dag_file(source, task_ids=["total"], run_conf={"n": 1})

    assert result.run_id != first.run_id
    assert ("numbers", -1) in result.ran
    assert query(project, f"SELECT conf FROM dag_run WHERE run_id = '{result.run_id}'") == [('{"n": 1}',)]


def test_selection_without_history_runs_in_a_new_run_with_the_tasks_it_needs(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)

    result = run_dag_file(source, task_ids=["total"], keep_history=False)

    assert result.run_id != first.run_id
    assert result.ran == {("numbers", -1), ("double", 0), ("double", 1), ("double", 2), ("total", -1)}
    assert query(project, "SELECT run_id FROM dag_run") == [(first.run_id,)]


def test_task_a_selection_left_out_is_not_an_input_of_a_later_rerun(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source, task_ids=["numbers"])

    # Its upstream ran there, so the left-out task reruns in that run.
    assert run_dag_file(source, task_ids=["nothing"]).run_id == first.run_id
    # double was left out, so that run has no outputs for total.
    assert run_dag_file(source, task_ids=["total"]).run_id != first.run_id


@pytest.mark.parametrize(
    ("earlier_run", "selection", "expected_ran", "expected_total"),
    [
        pytest.param(True, {}, {("double", 0), ("double", 1), ("double", 2)}, "success", id="rerun"),
        pytest.param(
            True,
            {"task_ids": ["numbers", "double"]},
            {("numbers", -1), ("double", 0), ("double", 1), ("double", 2)},
            "success",
            id="rerun-with-its-upstream",
        ),
        pytest.param(
            False,
            {},
            {("numbers", -1), ("double", 0), ("double", 1), ("double", 2)},
            "skipped",
            id="new-run",
        ),
        pytest.param(
            True,
            {"keep_history": False},
            {("numbers", -1), ("double", 0), ("double", 1), ("double", 2)},
            "skipped",
            id="without-history",
        ),
        pytest.param(
            False,
            {"inputs": {"numbers": [1, 2]}},
            {("double", 0), ("double", 1)},
            "skipped",
            id="inputs",
        ),
    ],
)
@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_selection_whose_task_failed_fails(
    project, capfd, earlier_run, selection, expected_ran, expected_total, debug
):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    if earlier_run:
        first = run_dag_file(source)
    source.write_text(textwrap.dedent(PIPELINE).replace("return number * 2", "raise ValueError('boom')"))
    capfd.readouterr()

    with pytest.raises(DagExecutionError) as failed:
        run_dag_file(source, **{"task_ids": ["double"], "debug": debug, **selection})

    result = failed.value.result
    assert result.state == "failed"
    assert result.ran == expected_ran
    # The leaf the selection left alone does not decide the run.
    assert result.task_states[("total", -1)] == expected_total
    assert re.search(r"Failed in \S+ \(\S+ total\): double\[0\], double\[1\]", capfd.readouterr().err)
    if selection.get("keep_history", True):
        assert query(project, f"SELECT state FROM dag_run WHERE run_id = '{result.run_id}'") == [("failed",)]
        if earlier_run:
            assert result.run_id == first.run_id


BRANCHING = """
from airflow.sdk import dag, task


@task.branch
def choose():
    return "left"


@task
def left():
    return 1


@task
def right():
    return 2


@task(trigger_rule="none_failed")
def join():
    return "joined"


@dag(schedule=None)
def branching():
    chosen, sides = choose(), [left(), right()]
    chosen >> sides
    sides >> join()


workflow = branching()
"""


def test_side_a_branch_skipped_still_lets_its_join_rerun_in_place(project):
    source = write_dag_file(project, "branching.py", BRANCHING)
    first = run_dag_file(source)
    assert first.task_states[("right", -1)] == "skipped"

    assert run_dag_file(source, task_ids=["join"]).run_id == first.run_id


EMPTY_MAP = """
from airflow.sdk import dag, task


@task
def produce():
    return []


@task
def double(number):
    return number * 2


@task(trigger_rule="all_done")
def join(values):
    return list(values)


@dag(schedule=None)
def empty():
    join(double.expand(number=produce()))


workflow = empty()
"""


def test_a_mapped_task_with_nothing_to_map_over_still_gives_a_rerun_its_run(project):
    source = write_dag_file(project, "empty.py", EMPTY_MAP)
    first = run_dag_file(source)
    assert first.task_states[("double", -1)] == "skipped"

    rerun = run_dag_file(source, task_ids=["join"])

    assert rerun.run_id == first.run_id
    assert rerun.ran == {("join", -1)}
    assert [row for row in query(project, CURRENT_TRIES) if row[0] == "produce"] == [("produce", -1, 1)]


@contextmanager
def hold_run_lock(project: Path, dag_run_id: str):
    """Hold the lock that the process running a run holds, as that process would."""
    (dag_run_row,) = query(project, f"SELECT id FROM dag_run WHERE run_id = '{dag_run_id}'")
    runs = project / ".airflow" / "runs"
    runs.mkdir(exist_ok=True)
    with (runs / f"{dag_run_row[0]}.lock").open("w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        yield


TRIES_OF_TOTAL = """
SELECT run_id, try_number FROM task_instance WHERE task_id = 'total' AND working_set = 1 ORDER BY run_id
"""


def test_a_run_that_another_airflow_run_is_using_is_not_rerun(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    second = run_dag_file(source)
    tries = dict(query(project, TRIES_OF_TOTAL))

    with hold_run_lock(project, second.run_id):
        rerun = run_dag_file(source, task_ids=["total"])
        with pytest.raises(LocalRunUsageError, match="is in use by another airflow run"):
            run_dag_file(source, task_ids=["total"], run_id=second.run_id)

    # The latest run that is free takes it; the run in use keeps what it had.
    assert rerun.run_id == first.run_id
    assert dict(query(project, TRIES_OF_TOTAL)) == {**tries, first.run_id: tries[first.run_id] + 1}
    assert {row[0] for row in query(project, "SELECT state FROM dag_run")} == {"success"}


def test_a_selection_runs_in_a_new_run_when_every_run_it_could_rerun_is_in_use(project, capfd):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    capfd.readouterr()

    with hold_run_lock(project, first.run_id):
        rerun = run_dag_file(source, task_ids=["nothing"])

    assert rerun.run_id != first.run_id
    assert rerun.ran == {("nothing", -1)}
    assert (
        f"Run {first.run_id} has what nothing needs but is in use by another airflow run; "
        f"running nothing in run {rerun.run_id}\n"
    ) in capfd.readouterr().err


RESOURCES = """
from airflow.sdk import dag, task


@task
def create():
    return "resource"


@task
def use(resource):
    return resource


@task
def delete():
    pass


@task
def other():
    pass


@dag(schedule=None)
def resources():
    resource = create()
    use(resource) >> delete().as_teardown(setups=resource)
    other()


workflow = resources()
"""


def test_new_run_for_a_selection_runs_the_teardown_of_its_setup(project, capfd):
    result = run_dag_file(write_dag_file(project, "resources.py", RESOURCES), task_ids=["use"])

    # The teardown runs after the selected task, not first.
    assert f"running create first, in run {result.run_id}" in capfd.readouterr().err
    assert result.ran == {("create", -1), ("use", -1), ("delete", -1)}
    assert result.task_states[("other", -1)] == "skipped"


def test_one_map_index_is_refused_in_a_new_run(project):
    with pytest.raises(
        LocalRunError, match="double\\[1\\] can be rerun only in a run where double has expanded"
    ):
        run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), task_ids=[("double", 1)])


def test_rerun_in_a_run_still_running_or_without_the_task_is_refused(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    first = run_dag_file(source)
    source.write_text(
        textwrap.dedent(PIPELINE)
        .replace("    nothing()\n", "    nothing() >> extra()\n")
        .replace("@dag(schedule=None)", EXTRA + "@dag(schedule=None)")
    )

    with pytest.raises(LocalRunError, match="has no extra: the Dag gained it after that run"):
        run_dag_file(source, task_ids=["extra"], run_id=first.run_id)

    with sqlite3.connect(project / ".airflow" / "airflow.db") as conn:
        conn.execute("UPDATE dag_run SET state = 'running'")
    with pytest.raises(LocalRunError, match="is still running; rerun its tasks once it has finished"):
        run_dag_file(source, task_ids=["total"], run_id=first.run_id)


EXTRA = """
@task
def extra():
    pass


"""

INPUT_TRIES = """
SELECT task_instance.task_id, task_instance.region_index, task_instance.state, task_instance.start_date IS NULL,
task_instance_note.content FROM task_instance
LEFT JOIN task_instance_note ON task_instance_note.ti_id = task_instance.id
WHERE task_instance.run_id = '{run_id}' AND task_instance.working_set = 1
ORDER BY task_instance.task_id, task_instance.region_index
"""


@pytest.mark.parametrize(
    ("selection", "inputs", "expected_ran", "expected_states", "expected_outputs"),
    [
        pytest.param(
            {"task_ids": ["total"]},
            {"double": [2, 4]},
            {("total", -1)},
            {("numbers", -1): "skipped", ("double", 0): "success", ("double", 1): "success"},
            {"double": [2, 4], "total": 6},
            id="mapped-upstream",
        ),
        pytest.param(
            {"task_ids": ["total"], "keep_history": False},
            {"double": [2, 4]},
            {("total", -1)},
            {("numbers", -1): "skipped", ("double", 0): "success", ("double", 1): "success"},
            {"double": [2, 4], "total": 6},
            id="without-history",
        ),
        pytest.param(
            {"task_ids": ["double"], "include_downstream": True},
            {"numbers": [5, 6]},
            {("double", 0), ("double", 1), ("total", -1)},
            {("numbers", -1): "success", ("nothing", -1): "skipped"},
            {"numbers": [5, 6], "double": [10, 12], "total": 22},
            id="expanded-from-an-input",
        ),
        pytest.param(
            {"task_ids": ["total"]},
            {"double": []},
            set(),
            {("double", -1): "skipped", ("total", -1): "skipped"},
            {},
            id="empty-expansion",
        ),
    ],
)
def test_inputs_run_the_selected_tasks_alone(
    project, capfd, selection, inputs, expected_ran, expected_states, expected_outputs
):
    result = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), **selection, inputs=inputs)

    heading = (
        f"Running {selection['task_ids'][0]} in run {result.run_id}, with inputs for {', '.join(inputs)}\n"
    )
    assert heading in capfd.readouterr().err
    assert result.ran == expected_ran
    assert {key: result.task_states[key] for key in expected_states} == expected_states
    assert {task_id: result.output(task_id) for task_id in expected_outputs} == expected_outputs


def test_tasks_given_inputs_are_recorded_as_not_run(project):
    result = run_dag_file(
        write_dag_file(project, "pipeline.py", PIPELINE), task_ids=["total"], inputs={"double": [2, 4]}
    )

    assert query(project, INPUT_TRIES.format(run_id=result.run_id)) == [
        ("double", 0, "success", 1, "Not run: its output was given as an input of total"),
        ("double", 1, "success", 1, "Not run: its output was given as an input of total"),
        ("nothing", -1, "skipped", 1, "Not selected: total did not need it"),
        ("numbers", -1, "skipped", 1, "Not selected: total did not need it"),
        ("total", -1, "success", 0, None),
    ]
    assert query(project, "SELECT content FROM dag_run_note") == [
        ("Selected: total, with inputs for double",)
    ]


def test_rerun_never_takes_the_outputs_inputs_stood_in_for(project, capfd):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    given = run_dag_file(source, task_ids=["double"], inputs={"numbers": [5]})

    rerun = run_dag_file(source, task_ids=["total"])

    assert rerun.run_id != given.run_id
    assert rerun.output("total") == 12
    assert "No earlier run has the outputs total needs" in capfd.readouterr().err
    with pytest.raises(
        LocalRunUsageError, match="lacks the outputs total needs: numbers did not run successfully"
    ):
        run_dag_file(source, task_ids=["total"], run_id=given.run_id)


@pytest.mark.parametrize(
    ("selection", "match"),
    [
        pytest.param(
            {"task_ids": ["total"], "inputs": {"dubble": [2]}},
            "Dag 'example' has no task 'dubble'. Did you mean 'double'?",
            id="unknown-task",
        ),
        pytest.param(
            {"task_ids": ["total"], "inputs": {"numbers": [1]}},
            "numbers is not directly upstream of total. Inputs are for double.",
            id="not-directly-upstream",
        ),
        pytest.param(
            {"task_ids": ["numbers"], "inputs": {"double": [1]}},
            "double is not directly upstream of numbers. numbers has no upstream tasks.",
            id="no-upstream",
        ),
        pytest.param(
            {"task_ids": ["total"], "inputs": {"double": 3}},
            "double is mapped, so its input is a list of the outputs of its map indexes",
            id="mapped-not-a-list",
        ),
        pytest.param(
            {"task_ids": ["double"], "inputs": {"numbers": 3}},
            "numbers feeds a mapped task, so its input must be a list or a dict",
            id="feeds-a-mapped-task",
        ),
        pytest.param(
            {"task_ids": [("double", 1)], "inputs": {"numbers": [1, 2]}},
            "double\\[1\\] can be rerun only in a run where double has expanded",
            id="one-map-index",
        ),
    ],
)
def test_inputs_the_selection_cannot_run_with_are_refused(finished_project, selection, match):
    with pytest.raises(LocalRunUsageError, match=match):
        run_dag_file(finished_project / "pipeline.py", **selection)

    assert query(finished_project, "SELECT COUNT(*) FROM dag_run") == [(1,)]


GIVEN = """
from airflow.sdk import dag, task, task_group


@task
def extract():
    return 1


@task(multiple_outputs=True)
def split():
    return {"a": 1, "b": 2}


@task
def wait():
    pass


@task
def combine(value, a):
    return value + a


@task
def push(ti=None):
    ti.xcom_push("custom", 1)


@task
def read(value):
    return value


@task_group
def each(value):
    @task
    def inner(number):
        return number

    @task
    def after(number):
        return number

    return after(inner(value))


@dag(schedule=None)
def given():
    wait() >> combine(extract(), split()["a"])
    read(push()["custom"])
    each.expand(value=[1, 2])


workflow = given()
"""


@pytest.mark.parametrize(
    ("inputs", "wait_output"),
    [
        pytest.param({"extract": 10, "split": {"a": 5, "b": 0}}, None, id="upstream-it-does-not-read"),
        pytest.param({"extract": 10, "split": {"a": 5, "b": 0}, "wait": "w"}, "w", id="input-for-xcom-pull"),
    ],
)
def test_inputs_give_each_key_of_multiple_outputs_and_upstream_tasks_without_one_succeed(
    project, inputs, wait_output
):
    result = run_dag_file(write_dag_file(project, "given.py", GIVEN), task_ids=["combine"], inputs=inputs)

    assert result.output("combine") == 15
    assert (result.output("split", key="a"), result.output("split", key="b")) == (5, 0)
    assert result.output("wait") == wait_output
    note = (
        "Not run: combine ran with inputs instead"
        if wait_output is None
        else "Not run: its output was given as an input of combine"
    )
    assert [row for row in query(project, INPUT_TRIES.format(run_id=result.run_id)) if row[0] == "wait"] == [
        ("wait", -1, "success", 1, note)
    ]


@pytest.mark.parametrize(
    ("selection", "match"),
    [
        pytest.param(
            {"task_ids": ["combine"], "inputs": {"extract": 10}},
            "No input given for split, read by combine",
            id="missing",
        ),
        pytest.param(
            {"task_ids": ["combine"], "inputs": {"extract": 10, "split": [5]}},
            "split has multiple_outputs, so its input must be a dict",
            id="multiple-outputs-not-a-dict",
        ),
        pytest.param(
            {"task_ids": ["read"], "inputs": {"push": 1}},
            "read reads the XCom 'custom' of push, which no input can give: an input is a task's return value",
            id="xcom-key",
        ),
        pytest.param(
            {"task_ids": ["each.after"], "inputs": {"each.inner": [1, 2]}},
            "each.inner is in a mapped task group or a loop, where no input can stand in for its output",
            id="mapped-task-group",
        ),
    ],
)
def test_inputs_for_outputs_no_input_can_give_are_refused(project, selection, match):
    with pytest.raises(LocalRunUsageError, match=match):
        run_dag_file(write_dag_file(project, "given.py", GIVEN), **selection)


def build_loop_dag():
    with DAG("looped", schedule=None) as dag:

        @task_group
        def refine():
            @task
            def improve():
                return 1

            improve()

        @task
        def after(): ...

        refine.loop(max_iterations=3) >> after()
    return dag


def build_serialized_loop_dag():
    """A Dag with a loop, as a runtime of another language hands it over: serialized task groups."""
    return DagSerialization.from_dict(LazyDeserializedDAG.from_dag(build_loop_dag()).data)


def test_an_input_for_a_task_in_a_loop_is_refused():
    improve = build_loop_dag().task_dict["refine.improve"]

    with pytest.raises(runner.UsageSetupError, match="refine.improve is in a mapped task group or a loop"):
        runner.check_input(improve, 1)


def test_an_input_for_a_task_in_a_loop_of_a_serialized_dag_is_refused():
    looped = build_serialized_loop_dag().task_dict["refine.improve"]

    with pytest.raises(runner.UsageSetupError, match="refine.improve is in a mapped task group or a loop"):
        runner.check_input(looped, 1)


def test_an_input_for_a_task_after_a_loop_of_a_serialized_dag_is_taken():
    runner.check_input(build_serialized_loop_dag().task_dict["after"], 1)


def write_run_request(tmp_path: Path, source: Path, *, debug: bool) -> tuple[Path, Path]:
    """Write a request as the launcher does; return its path and the path the result will be written to."""
    request = tmp_path / "request.json"
    result_path = tmp_path / "result.pickle"
    request.write_text(
        json.dumps(
            {
                "version": PROTOCOL_VERSION,
                "source": str(source),
                "dag_id": None,
                "run_conf": None,
                "triggered_by": "test",
                "debug": debug,
                "result_path": str(result_path),
                "started_at": time.monotonic(),
            }
        )
    )
    return request, result_path


def write_sleepy_dag(project: Path, started: Path) -> Path:
    """Write a Dag whose first task records its pid in ``started`` and then sleeps."""
    return write_dag_file(
        project,
        "sleepy.py",
        f"""
        import os
        import time
        from pathlib import Path
        from airflow.sdk import dag, task

        @task
        def slow():
            Path({str(started)!r}).write_text(str(os.getpid()))
            time.sleep(120)

        @task(trigger_rule="all_done")
        def after():
            return 1

        @dag(schedule=None)
        def sleepy():
            slow() >> after()

        workflow = sleepy()
        """,
    )


def start_sleepy_run(project: Path, tmp_path: Path, *, debug: bool) -> tuple[subprocess.Popen, Path, Path]:
    """
    Start a run of a slow task in its own process, as the launcher does, and wait until the task is running.

    Returns the run's process, the file its result will be written to, and the file holding the task's pid.
    """
    started = tmp_path / "started"
    child, result_path = start_run(
        project, tmp_path, write_sleepy_dag(project, started), started, debug=debug
    )
    return child, result_path, started


def wait_until_started(process: subprocess.Popen, started: Path) -> None:
    deadline = time.monotonic() + 120
    while not started.exists() or not started.read_text():
        assert process.poll() is None, "the process exited before the task started"
        assert time.monotonic() < deadline, "task did not start"
        time.sleep(0.2)


def start_run(
    project: Path, tmp_path: Path, source: Path, started: Path, *, debug: bool
) -> tuple[subprocess.Popen, Path]:
    """Start a run in its own process, as the launcher does, and wait until its task writes to ``started``."""
    request, result_path = write_run_request(tmp_path, source, debug=debug)
    child = subprocess.Popen(
        [sys.executable, "-m", CHILD_MODULE, str(request)],
        env=build_child_environment(os.environ, home=prepare_project_home(project), root=project),
    )
    wait_until_started(child, started)
    return child, result_path


@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_interrupted_child_records_a_failed_run(project, tmp_path, debug):
    child, result_path, started = start_sleepy_run(project, tmp_path, debug=debug)

    child.send_signal(signal.SIGINT)

    assert child.wait(timeout=60) == 130
    payload = pickle.loads(result_path.read_bytes())
    assert payload["cancelled"] is True
    assert payload["state"] == "failed"
    assert query(project, "SELECT state FROM dag_run") == [("failed",)]
    assert query(project, "SELECT state FROM job") == [("success",)]
    # Without stopping, the all_done task would run after the interrupted one.
    assert dict(query(project, "SELECT task_id, state FROM task_instance")) == {
        "slow": "failed",
        "after": "skipped",
    }
    # A supervised try runs in a process group of its own, which the interrupt did not reach directly.
    with pytest.raises(ProcessLookupError):
        os.kill(int(started.read_text()), 0)


# Each starts a command in a session of its own, which the run's interrupt does not reach.
STARTS_A_COMMAND = {
    # The command holds the try's sockets, so a supervised run waits for it.
    "bash-operator": """
        from airflow.providers.standard.operators.bash import BashOperator
        from airflow.sdk import dag

        @dag(schedule=None)
        def starts_a_command():
            BashOperator(task_id="starts", bash_command="echo $$ > {started}; exec sleep 120")

        workflow = starts_a_command()
        """,
    # Unlike BashOperator's, nothing in the task stops the command when it is killed.
    "detached-process": """
        import subprocess
        import time
        from pathlib import Path
        from airflow.sdk import dag, task

        @task
        def starts():
            command = subprocess.Popen(
                ["sleep", "120"],
                start_new_session=True,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            Path({started!r}).write_text(str(command.pid))
            time.sleep(120)

        @dag(schedule=None)
        def starts_a_command():
            starts()

        workflow = starts_a_command()
        """,
}


@pytest.mark.parametrize("starts_a_command", list(STARTS_A_COMMAND.values()), ids=list(STARTS_A_COMMAND))
@pytest.mark.parametrize("debug", [False, True], ids=["supervised", "debug"])
def test_interrupt_stops_the_command_a_task_started(project, tmp_path, starts_a_command, debug):
    started = tmp_path / "started"
    source = write_dag_file(project, "starts_a_command.py", starts_a_command.format(started=str(started)))
    child, result_path = start_run(project, tmp_path, source, started, debug=debug)
    command = psutil.Process(int(started.read_text()))

    child.send_signal(signal.SIGINT)

    assert child.wait(timeout=60) == 130
    assert pickle.loads(result_path.read_bytes())["cancelled"] is True
    command.wait(timeout=10)


LAUNCHER = """
import signal
import sys
from airflow.sdk.definitions.local_run import run_dag_file

# A shell started with nohup passes an ignored SIGHUP on to every command it runs.
signal.signal(signal.SIGHUP, signal.SIG_DFL)
try:
    run_dag_file(sys.argv[1], keep_history=sys.argv[2] == "history")
except KeyboardInterrupt:
    sys.exit(130)
"""


def start_launcher(
    project: Path, tmp_path: Path, *, keep_history: bool, new_session: bool = False
) -> tuple[subprocess.Popen, Path, Path]:
    """
    Start a run of a slow task through the launcher, in a process of its own, and wait until the task runs.

    Returns the launcher's process, the file holding the task's pid, and the folder its temporary files go in.
    """
    started = tmp_path / "started"
    source = write_sleepy_dag(project, started)
    temporary = tmp_path / "tmp"
    temporary.mkdir()
    launcher = subprocess.Popen(
        [sys.executable, "-c", LAUNCHER, str(source), "history" if keep_history else "no-history"],
        env={**os.environ, "TMPDIR": str(temporary)},
        start_new_session=new_session,
    )
    wait_until_started(launcher, started)
    return launcher, started, temporary


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP], ids=["sigterm", "sighup"])
def test_a_terminated_launcher_interrupts_the_run_as_ctrl_c_does(project, tmp_path, signum):
    launcher, started, _ = start_launcher(project, tmp_path, keep_history=True)

    launcher.send_signal(signum)

    assert launcher.wait(timeout=60) == 130
    assert query(project, "SELECT state FROM dag_run") == [("failed",)]
    with pytest.raises(ProcessLookupError):
        os.kill(int(started.read_text()), 0)


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP], ids=["sigterm", "sighup"])
def test_a_signal_to_the_whole_process_group_stops_the_run_too(project, tmp_path, signum):
    # What a terminal does when it closes, and what GNU timeout does when it expires.
    launcher, started, _ = start_launcher(project, tmp_path, keep_history=True, new_session=True)

    os.killpg(launcher.pid, signum)

    assert launcher.wait(timeout=60) == 130
    assert query(project, "SELECT state FROM dag_run") == [("failed",)]
    with pytest.raises(ProcessLookupError):
        os.kill(int(started.read_text()), 0)


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGKILL], ids=["sigterm", "sigkill"])
def test_a_run_without_history_leaves_nothing_behind_when_its_launcher_is_terminated(
    project, tmp_path, signum
):
    launcher, started, temporary = start_launcher(project, tmp_path, keep_history=False)
    assert list(temporary.glob("airflow-run-*"))
    task = psutil.Process(int(started.read_text()))

    launcher.send_signal(signum)
    launcher.wait(timeout=60)

    # A killed launcher cannot stop its run; the run notices that it is gone.
    task.wait(timeout=60)
    deadline = time.monotonic() + 60
    while list(temporary.glob("airflow-run-*")):
        assert time.monotonic() < deadline, "the temporary directory of the run was not removed"
        time.sleep(0.2)


def test_a_run_whose_launcher_is_gone_interrupts_itself():
    stop = mock.create_autospec(threading.Event, instance=True)
    stop.wait.side_effect = [False]
    orphaned = threading.Event()

    with mock.patch.object(runner.os, "kill", autospec=True) as kill:
        runner.interrupt_when_orphaned(os.getppid() + 1, orphaned, stop)

    assert orphaned.is_set()
    kill.assert_called_once_with(os.getpid(), signal.SIGINT)


@pytest.mark.parametrize(
    ("parent_pid", "orphaned"),
    [
        pytest.param(os.getppid() + 1, True, id="another-parent"),
        pytest.param(os.getppid(), False, id="the-launcher-is-there"),
        pytest.param(None, False, id="no-launcher-to-watch"),
    ],
)
def test_a_launcher_that_went_since_the_last_check_is_noticed(parent_pid, orphaned):
    assert runner.LauncherWatch(parent_pid).is_orphaned() is orphaned


def test_a_run_without_a_launcher_to_watch_starts_no_thread():
    threads = threading.active_count()

    runner.LauncherWatch(None).start()

    assert threading.active_count() == threads


def test_a_run_whose_launcher_is_there_is_left_alone():
    stop = mock.create_autospec(threading.Event, instance=True)
    stop.wait.side_effect = [False, False, True]
    orphaned = threading.Event()

    with mock.patch.object(runner.os, "kill", autospec=True) as kill:
        runner.interrupt_when_orphaned(os.getppid(), orphaned, stop)

    assert not orphaned.is_set()
    kill.assert_not_called()


def test_a_damaged_history_database_is_a_setup_error_that_says_how_to_start_over(project):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    (prepare_project_home(project) / "airflow.db").write_text("not a database")

    with pytest.raises(
        LocalRunConfigError, match=r"database in .* cannot be used: .*\. .* delete .* new history"
    ):
        run_dag_file(source)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write to any file")
@pytest.mark.parametrize(
    ("name", "match"),
    [
        pytest.param(".lock", r"The project directory .* cannot be used: .*Permission denied", id="lock"),
        pytest.param(
            "airflow.db", r"The project database .* cannot be used: .* Check the permissions", id="db"
        ),
    ],
)
def test_a_history_that_cannot_be_written_is_a_setup_error(project, name, match):
    source = write_dag_file(project, "pipeline.py", PIPELINE)
    run_dag_file(source)
    (project / ".airflow" / name).chmod(0o444)

    with pytest.raises(LocalRunConfigError, match=match):
        run_dag_file(source)


@pytest.mark.parametrize(
    ("message", "advice"),
    [
        pytest.param("database is locked", "Another airflow run is writing to it", id="locked"),
        pytest.param("attempt to write a readonly database", "Check the permissions and", id="readonly"),
        pytest.param("unable to open database file", "Check the permissions and", id="unopenable"),
        pytest.param("database or disk is full", "Check the permissions and", id="full"),
        pytest.param("file is not a database", "delete .* to start a new history", id="damaged"),
    ],
)
def test_the_advice_with_a_database_error_depends_on_the_error(tmp_path, message, advice):
    error = OperationalError("SELECT 1", {}, sqlite3.OperationalError(message))

    with pytest.raises(runner.ConfigSetupError, match=advice):
        with runner.explain_history_errors(tmp_path):
            raise error


def test_an_os_error_that_is_not_about_the_history_is_not_explained_away(tmp_path):
    with pytest.raises(ConnectionRefusedError):
        with runner.explain_history_errors(tmp_path):
            raise ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")


@pytest.fixture
def restore_interrupt_signals():
    saved = {signum: signal.getsignal(signum) for signum in runner.INTERRUPT_SIGNALS}
    yield
    for signum, handler in saved.items():
        signal.signal(signum, handler)


def stop_the_run(signum, frame):
    raise KeyboardInterrupt


@pytest.mark.parametrize(
    ("hangup", "handled"),
    [pytest.param(signal.SIG_DFL, True, id="default"), pytest.param(signal.SIG_IGN, False, id="ignored")],
)
def test_a_hangup_that_was_ignored_on_purpose_stays_ignored(restore_interrupt_signals, hangup, handled):
    signal.signal(signal.SIGHUP, hangup)

    runner.install_interrupt_handlers(stop_the_run)

    assert signal.getsignal(signal.SIGINT) is stop_the_run
    assert signal.getsignal(signal.SIGTERM) is stop_the_run
    assert (signal.getsignal(signal.SIGHUP) is stop_the_run) is handled


@pytest.mark.parametrize("keep_history", [True, False], ids=["history", "no-history"])
def test_task_logs_stay_in_the_run_whatever_the_shell_says_about_logging(
    project, tmp_path, monkeypatch, keep_history
):
    elsewhere = tmp_path / "elsewhere"
    monkeypatch.setenv("AIRFLOW__LOGGING__BASE_LOG_FOLDER", str(elsewhere))
    monkeypatch.setenv("AIRFLOW__LOGGING__REMOTE_LOGGING", "True")
    monkeypatch.setenv("AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER", "s3://a-deployments-logs/airflow")

    result = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), keep_history=keep_history)

    assert result.state == "success"
    assert not elsewhere.exists()
    if keep_history:
        assert list((project / ".airflow" / "logs").rglob("*.log"))


def test_printed_outputs_are_masked_as_the_task_log_is(project, tmp_path):
    # A password the repr would escape, and a token it would cut the middle out of; a task runs after the one
    # that returns them, so the masking has to outlast the try that learned the secrets.
    quoted = "pa'ss\"w\\ord"
    long = "tok-" + "x1" * 60
    connections = tmp_path / "connections.json"
    connections.write_text(
        json.dumps(
            {
                "quoted": {"conn_type": "http", "host": "example.com", "password": quoted},
                "long": {"conn_type": "http", "host": "example.com", "password": long},
            }
        )
    )
    source = write_dag_file(
        project,
        "leaky.py",
        """
        from airflow.sdk import Connection, dag, task

        @task
        def leak():
            return {
                "quoted": Connection.get("quoted").password,
                "tokens": [Connection.get("long").password],
            }

        @task
        def after(leaked):
            return len(leaked)

        @dag(schedule=None)
        def leaky():
            after(leak())

        workflow = leaky()
        """,
    )

    result = run_dag_file(source, connections_file=connections)

    assert result.output("leak") == {"quoted": quoted, "tokens": [long]}
    assert result.output_reprs[("leak", -1, "return_value")] == "{'quoted': '***', 'tokens': ['***']}"
    logs = [path.read_text() for path in (project / ".airflow" / "logs").rglob("*.log")]
    assert logs
    assert not [log for log in logs if quoted in log or long in log]


class Holder:
    def __repr__(self):
        return "Holder(" + "a" * 23 + "S3cr3t-value-123456" + "b" * 100 + ")"


@mock.patch.object(
    runner, "redact", autospec=True, side_effect=lambda text: text.replace("S3cr3t-value-123456", "***")
)
def test_an_object_in_an_output_is_masked_before_its_repr_is_shortened(_):
    shown = runner.OUTPUT_REPR.repr([Holder()])

    assert "S3cr3t" not in shown
    assert "***" in shown


class Broken:
    shown = 0

    def __repr__(self):
        Broken.shown += 1
        raise ValueError("no repr")


def test_an_object_whose_repr_fails_is_shown_without_asking_twice():
    assert re.fullmatch(r"\[<Broken instance at 0x[0-9a-f]+>\]", runner.OUTPUT_REPR.repr([Broken()]))
    assert Broken.shown == 1


class Password(str):
    pass


@mock.patch.object(
    runner, "redact", autospec=True, side_effect=lambda text: text.replace("pa'ss\"w\\ord", "***")
)
def test_a_string_subclass_in_an_output_is_masked_as_a_string_is(_):
    assert runner.OUTPUT_REPR.repr([Password("pa'ss\"w\\ord")]) == "['***']"


def test_a_script_runs_a_dag_that_a_factory_module_builds(project):
    write_dag_file(
        project,
        "factory.py",
        """
        from airflow.sdk import DAG, task

        def make(dag_id):
            with DAG(dag_id, schedule=None) as dag:

                @task
                def hello():
                    return "hello"

                hello()
            return dag
        """,
    )
    script = write_dag_file(
        project,
        "pipeline.py",
        """
        from factory import make

        workflow = make("from_factory")

        if __name__ == "__main__":
            print("state:", workflow.run().state)
        """,
    )

    finished = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, timeout=180, check=False
    )

    assert finished.returncode == 0, finished.stderr
    assert "state: success" in finished.stdout


BREAKPOINT_DAG = """
from airflow.sdk import dag, task

@task
def stop_here():
    x = 41
    breakpoint()
    return x + 1

@dag(schedule=None)
def stopping():
    stop_here()

workflow = stopping()
"""


def test_breakpoint_in_a_supervised_try_says_how_to_debug(project, monkeypatch):
    monkeypatch.delenv("PYTHONBREAKPOINT", raising=False)
    source = write_dag_file(project, "stopping.py", BREAKPOINT_DAG)

    with pytest.raises(
        DagExecutionError,
        match=r"stop_here \(RuntimeError: breakpoint\(\) in a task needs a debugger that can reach it: .*"
        r"\.run\(debug=True\) or airflow run --debug to use pdb in the terminal\.\)$",
    ):
        run_dag_file(source)


def test_breakpoint_hook_of_the_users_own_is_kept(project, monkeypatch):
    monkeypatch.setenv("PYTHONBREAKPOINT", "0")

    assert run_dag_file(write_dag_file(project, "stopping.py", BREAKPOINT_DAG)).output("stop_here") == 42


def test_breakpoint_in_debug_mode_opens_the_debugger(project, tmp_path):
    source = write_dag_file(project, "stopping.py", BREAKPOINT_DAG)
    request, _ = write_run_request(tmp_path, source, debug=True)
    env = build_child_environment(os.environ, home=prepare_project_home(project), root=project)
    env.pop("PYTHONBREAKPOINT", None)

    child = subprocess.run(
        [sys.executable, "-m", CHILD_MODULE, str(request)],
        env=env,
        input="p x * 10\nc\n",
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert child.returncode == 0, child.stderr
    assert "(Pdb) 410" in child.stdout


@mock.patch.object(runner, "report_abandoned_runs", autospec=True)
@mock.patch.object(runner, "fail_abandoned_runs", autospec=True, return_value=[])
@mock.patch.object(runner, "lock_run", autospec=True)
@mock.patch.object(runner, "create_dag_run", autospec=True)
@mock.patch.object(runner, "register_dags", autospec=True)
def test_start_run_retries_in_a_new_transaction_when_the_database_is_locked(
    register, create, lock, fail_abandoned, report_abandoned, tmp_path
):
    session = mock.create_autospec(Session, instance=True)
    locked = OperationalError("INSERT INTO dag_run", {}, sqlite3.OperationalError("database is locked"))
    create.side_effect = [locked, (mock.sentinel.scheduler_dag, mock.sentinel.dag_run)]

    scoped = mock.create_autospec(scoped_session, instance=True, return_value=session)
    with mock.patch.object(runner.settings, "Session", new=scoped):
        started = runner.start_run(
            mock.sentinel.bag,
            mock.sentinel.dag,
            source=tmp_path / "pipeline.py",
            root=tmp_path,
            home=tmp_path,
            bundles=mock.sentinel.bundles,
            run_conf=None,
            triggered_by=DagRunTriggeredByType.TEST,
        )

    assert started == (mock.sentinel.scheduler_dag, mock.sentinel.dag_run)
    assert register.call_count == 2
    assert fail_abandoned.call_count == 2
    report_abandoned.assert_called_once_with([])
    lock.assert_called_once_with(tmp_path, mock.sentinel.dag_run)
    session.rollback.assert_called_once_with()


@pytest.mark.parametrize("error", [KeyError("getpwuid(): uid not found: 1500"), OSError("no passwd entry")])
@mock.patch.object(runner.getpass, "getuser", autospec=True)
def test_a_user_the_system_has_no_name_for_runs_without_a_name(getuser, error):
    getuser.side_effect = error

    assert runner.find_login_name() is None


@mock.patch.object(runner.getpass, "getuser", autospec=True, return_value="ada")
def test_the_login_name_is_the_users(getuser):
    assert runner.find_login_name() == "ada"


# What storing the Dags of a new file leaves of an attempt that lost the insert to the Dag processor's.
LOST_INSERT = PendingRollbackError(
    "This Session's transaction has been rolled back due to a previous exception"
)


def is_project_locked(home: Path) -> bool:
    with open(home / ".lock", "w") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


@pytest.mark.db_test
@pytest.mark.parametrize("start", ["start_run", "start_selected_run"])
class TestStartingARun:
    @pytest.fixture
    def collaborators(self, tmp_path):
        """What a start calls, patched, and the start's session; the rest of a start is the same for both."""
        dag_run = mock.create_autospec(DagRun, instance=True)
        patched = {
            "report_abandoned_runs": {},
            "fail_abandoned_runs": {"return_value": []},
            "lock_run": {},
            "register_dags": {},
            "create_dag_run": {"return_value": (mock.sentinel.scheduler_dag, dag_run)},
            "build_scheduler_dag": {},
            "expand_task_selection": {"return_value": []},
            "find_reused_upstream": {"return_value": []},
            "find_rerun_target": {"return_value": None},
            "describe_new_run": {"return_value": "heading"},
            "start_run_for_selection": {"return_value": (mock.sentinel.scheduler_dag, dag_run, [])},
        }
        with ExitStack() as stack:
            mocks = {
                name: stack.enter_context(mock.patch.object(runner, name, autospec=True, **kwargs))
                for name, kwargs in patched.items()
            }
            session = mock.create_autospec(Session, instance=True)
            stack.enter_context(
                mock.patch.object(runner.settings, "Session", spec=scoped_session, return_value=session)
            )
            mocks["session"] = session
            mocks["dag_run"] = dag_run
            yield mocks

    @staticmethod
    def start(start: str, home: Path):
        arguments = {
            "source": home / "pipeline.py",
            "root": home,
            "home": home,
            "bundles": mock.sentinel.bundles,
            "run_conf": None,
            "triggered_by": DagRunTriggeredByType.TEST,
        }
        if start == "start_run":
            return runner.start_run(mock.sentinel.bag, mock.sentinel.dag, **arguments)
        selection = runner.TaskSelection(
            task_ids=("task",),
            task_group_ids=(),
            include_upstream=False,
            include_downstream=False,
            run_id=None,
        )
        return runner.start_selected_run(mock.sentinel.bag, mock.sentinel.dag, selection, **arguments)

    def test_retries_when_the_dag_processor_stored_the_dag_first(self, collaborators, start, tmp_path):
        collaborators["register_dags"].side_effect = [LOST_INSERT, None]

        self.start(start, tmp_path)

        assert collaborators["register_dags"].call_count == 2
        collaborators["session"].rollback.assert_called_once_with()
        collaborators["lock_run"].assert_called_once_with(tmp_path, collaborators["dag_run"])

    def test_reports_the_runs_an_attempt_recorded_as_failed_though_it_is_retried(
        self, collaborators, start, tmp_path
    ):
        collaborators["fail_abandoned_runs"].side_effect = [[mock.sentinel.abandoned], []]
        collaborators["register_dags"].side_effect = [LOST_INSERT, None]

        self.start(start, tmp_path)

        collaborators["report_abandoned_runs"].assert_called_once_with([mock.sentinel.abandoned])

    def test_records_abandoned_runs_and_locks_its_run_under_the_project_lock(
        self, collaborators, start, tmp_path
    ):
        held = []

        def fail_abandoned_runs(home, *, session):
            held.append(("recorded", is_project_locked(home)))
            return []

        def lock_run(home, dag_run):
            held.append(("locked", is_project_locked(home)))

        collaborators["fail_abandoned_runs"].side_effect = fail_abandoned_runs
        collaborators["lock_run"].side_effect = lock_run

        self.start(start, tmp_path)

        assert held == [("recorded", True), ("locked", True)]
        assert not is_project_locked(tmp_path)


class TestEnsureDatabase:
    @pytest.mark.db_test
    @mock.patch.object(runner, "upgradedb", autospec=True)
    @mock.patch.object(runner, "initdb", autospec=True)
    @mock.patch.object(runner, "_get_script_object", autospec=True)
    @mock.patch.object(runner, "read_schema_revision", autospec=True)
    @pytest.mark.parametrize(
        ("current", "expected_call", "reads_migrations"),
        [
            pytest.param(None, "initdb", False, id="new-database"),
            pytest.param(runner.get_newest_revision(), None, False, id="newest"),
            pytest.param("head", None, True, id="head-missing-from-revision-map"),
            pytest.param("older", "upgradedb", True, id="older"),
        ],
    )
    def test_brings_schema_to_this_version(
        self, read_revision, get_script, initdb, upgradedb, tmp_path, current, expected_call, reads_migrations
    ):
        read_revision.return_value = current
        get_script.return_value.get_heads.return_value = ["head"]

        runner.ensure_database(tmp_path)

        assert initdb.called is (expected_call == "initdb")
        assert upgradedb.called is (expected_call == "upgradedb")
        assert get_script.called is reads_migrations

    @pytest.mark.db_test
    @mock.patch.object(runner, "upgradedb", autospec=True)
    @mock.patch.object(runner, "_get_script_object", autospec=True)
    @mock.patch.object(runner, "read_schema_revision", autospec=True, return_value="unknown")
    def test_unknown_revision_is_refused(self, _, get_script, upgradedb, tmp_path):
        get_script.return_value.get_heads.return_value = ["head"]
        get_script.return_value.get_revision.side_effect = CommandError("no such revision")

        with pytest.raises(runner.ConfigSetupError, match="newer Airflow version"):
            runner.ensure_database(tmp_path)

        upgradedb.assert_not_called()


@pytest.mark.parametrize(
    ("params", "run_conf", "error", "match"),
    [
        pytest.param(
            {"n": Param(1, type="integer")},
            {"n": "nope"},
            runner.UsageSetupError,
            r"^The run's conf gives Dag 'p' an invalid 'n': 'nope' is not of type 'integer'$",
            id="conf",
        ),
        pytest.param(
            {"n": Param(type="integer")},
            None,
            runner.UsageSetupError,
            r"^Dag 'p' needs a value for param 'n' in the run's conf$",
            id="missing",
        ),
        pytest.param(
            {"n": Param("x", type="integer")},
            None,
            runner.DagFileSetupError,
            r"^Dag 'p' gives param 'n' an invalid default: 'x' is not of type 'integer'$",
            id="default",
        ),
        pytest.param(
            {"n": Param(1, type="integr")},
            {"n": 2},
            runner.DagFileSetupError,
            r"^Dag 'p' gives param 'n' an invalid schema: 'integr' is not valid under any of the given schemas$",
            id="schema",
        ),
    ],
)
def test_params_that_do_not_validate_say_what_to_fix(params, run_conf, error, match):
    scheduler_dag = runner.build_scheduler_dag(DAG("p", schedule=None, params=params))

    with pytest.raises(error, match=match) as ctx:
        runner.check_params(scheduler_dag, run_conf)

    assert type(ctx.value) is error


def test_newest_revision_is_the_migrations_head():
    assert runner._get_script_object().get_heads() == [runner.get_newest_revision()]


@pytest.mark.parametrize(
    ("request_overrides", "outcome", "expected_code", "expected_kind"),
    [
        pytest.param({"version": 99}, None, 2, "config", id="bad-version"),
        pytest.param({"version": 1}, None, 2, "config", id="runtime-only-sdk"),
        pytest.param({}, KeyboardInterrupt, 130, None, id="interrupted-before-run"),
        pytest.param({}, runner.LocalRunSetupError("nope"), 2, None, id="setup-error"),
        pytest.param({}, runner.UsageSetupError("nope"), 2, "usage", id="usage-error"),
        pytest.param({}, runner.DagFileSetupError("nope"), 2, "dag_file", id="dag-file-error"),
        pytest.param({}, {"state": "success"}, 0, None, id="success"),
        pytest.param({}, {"state": "failed"}, 1, None, id="failed"),
    ],
)
def test_main_exit_codes(tmp_path, request_overrides, outcome, expected_code, expected_kind):
    request = {
        "version": PROTOCOL_VERSION,
        "result_path": str(tmp_path / "result.pickle"),
    } | request_overrides
    (tmp_path / "request.json").write_text(json.dumps(request))
    side_effect = outcome if isinstance(outcome, BaseException) or outcome is KeyboardInterrupt else None
    return_value = {"version": PROTOCOL_VERSION, **outcome} if isinstance(outcome, dict) else None

    with mock.patch.object(
        runner, "execute", autospec=True, side_effect=side_effect, return_value=return_value
    ) as execute:
        assert runner.main([str(tmp_path / "request.json")]) == expected_code
        if request_overrides:
            execute.assert_not_called()

    payload = pickle.loads((tmp_path / "result.pickle").read_bytes())
    assert payload["version"] == PROTOCOL_VERSION
    assert payload.get("error_kind") == expected_kind


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(
            {"cancelled": False, "state": "success", "task_states": {}},
            "Succeeded in 1.5s (4.2s total)",
            id="success",
        ),
        pytest.param(
            {
                "cancelled": False,
                "state": "failed",
                "task_states": {("b", -1): "failed", ("a", 2): "failed", ("c", -1): "upstream_failed"},
            },
            "Failed in 1.5s (4.2s total): a[2], b",
            id="failed",
        ),
        pytest.param(
            {"cancelled": True, "state": "failed", "task_states": {}},
            "Cancelled after 1.5s (4.2s total)",
            id="cancelled",
        ),
    ],
)
def test_summarize_run(payload, expected):
    summary = runner.summarize_run(payload, 1.49, 4.16, Path("/p/.airflow"))

    assert summary == f"{expected}. History: /p/.airflow"


def test_summarize_run_links_to_the_runs_page_when_the_ui_serves():
    payload = {"cancelled": False, "state": "success", "task_states": {}}

    summary = runner.summarize_run(
        payload, 1.49, 4.16, Path("/p/.airflow"), run_url="http://127.0.0.1:8080/dags/e/runs/r"
    )

    assert summary == "Succeeded in 1.5s (4.2s total). View it at http://127.0.0.1:8080/dags/e/runs/r"


@mock.patch.object(runner, "is_ide_debugger_attached", autospec=True)
@pytest.mark.parametrize(
    ("task_state", "debugger", "hints"),
    [
        pytest.param("failed", True, True, id="failed-under-debugger"),
        pytest.param("failed", False, False, id="failed"),
        pytest.param("success", True, False, id="succeeded-under-debugger"),
    ],
)
def test_summarize_run_says_how_to_stop_where_a_task_fails(is_attached, task_state, debugger, hints):
    is_attached.return_value = debugger
    payload = {"cancelled": False, "state": task_state, "task_states": {("b", -1): task_state}}

    summary = runner.summarize_run(payload, 1.49, 4.16, Path("/p/.airflow"))

    assert summary.endswith("History: /p/.airflow") is not hints
    assert (
        summary.endswith(
            "\nTo stop where a task fails, turn on User Uncaught Exceptions in VS Code's Breakpoints view, "
            "or On raise and Ignore library files on PyCharm's Python exception breakpoint."
        )
        is hints
    )


@pytest.mark.parametrize(
    ("state", "cancelled", "retry_in", "expected"),
    [
        pytest.param("success", False, None, "  ✓ load", id="success"),
        pytest.param(
            "up_for_retry",
            False,
            datetime.timedelta(minutes=5),
            "  ↻ load failed attempt 1 of 3, retrying in 5m: ValueError: boom",
            id="retry",
        ),
        pytest.param(
            "up_for_retry",
            False,
            datetime.timedelta(hours=1, minutes=2, seconds=4.2),
            "  ↻ load failed attempt 1 of 3, retrying in 1h 2m 5s: ValueError: boom",
            id="retry-long-wait",
        ),
        pytest.param(
            "up_for_retry",
            False,
            datetime.timedelta(0),
            "  ↻ load failed attempt 1 of 3, retrying: ValueError: boom",
            id="retry-now",
        ),
        pytest.param("failed", True, None, "  ✗ load cancelled", id="cancelled"),
        pytest.param("up_for_retry", True, None, "  ✗ load cancelled", id="cancelled-with-retries-left"),
        pytest.param("skipped", False, None, "  · load skipped", id="other"),
    ],
)
def test_report_task(capsys, state, cancelled, retry_in, expected):
    ti = mock.Mock(spec=TaskInstance, task_id="load", map_index=-1, try_number=1, max_tries=2)
    failure = TaskFailure(summary="ValueError: boom", details="Traceback ...")

    runner.report_task(ti, state, failure, cancelled=cancelled, retry_in=retry_in)

    assert capsys.readouterr().err == f"{expected}\n"


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        pytest.param("success", "  ✓ load (try 2)", id="success"),
        pytest.param("failed", "  ✗ load (try 2) failed", id="failed"),
        pytest.param(
            "up_for_retry", "  ↻ load failed attempt 2 of 3, retrying: ValueError: boom", id="retry"
        ),
    ],
)
def test_report_task_numbers_a_later_try(capsys, state, expected):
    ti = mock.Mock(spec=TaskInstance, task_id="load", map_index=-1, try_number=2, max_tries=2)
    failure = TaskFailure(summary="ValueError: boom", details="Traceback ...")

    runner.report_task(ti, state, failure, cancelled=False, retry_in=datetime.timedelta(0))

    assert capsys.readouterr().err.splitlines()[0] == expected


def test_report_task_shows_the_failure_that_ended_the_task(capsys):
    ti = mock.Mock(spec=TaskInstance, task_id="load", map_index=3, try_number=1)
    failure = TaskFailure(
        summary="ValueError: boom", details="Traceback (most recent call last):\nValueError: boom"
    )

    runner.report_task(ti, "failed", failure, cancelled=False)

    assert (
        capsys.readouterr().err
        == "  ✗ load[3] failed\nTraceback (most recent call last):\nValueError: boom\n"
    )


@pytest.mark.parametrize(
    ("classname", "pattern"),
    [
        pytest.param("unusual_prefix_9770ab_scores.Score", "unusual_prefix_*_scores.Score", id="dag-file"),
        pytest.param("my_project.models.Score", "my_project.models.Score", id="module"),
    ],
)
def test_report_task_says_how_to_allow_a_class_a_task_could_not_deserialize(capsys, classname, pattern):
    ti = mock.Mock(spec=TaskInstance, task_id="report", map_index=-1, try_number=1)
    error = (
        f"ImportError: {classname} was not found in allow list for deserialization imports. To allow it, "
        "add it to allowed_deserialization_classes in the configuration"
    )

    runner.report_task(ti, "failed", TaskFailure(summary=error, details=error), cancelled=False)

    assert capsys.readouterr().err.splitlines()[-1] == (
        "To allow it, add it to pyproject.toml: [tool.airflow] allowed_deserialization_classes = "
        f'["{pattern}"]'
    )


@mock.patch.object(runner.settings, "dispose_async_engine", autospec=True)
@mock.patch.object(runner, "configure_local_run_logging", autospec=True)
@mock.patch.object(runner, "prepare_supervised_tries", autospec=True)
@mock.patch.object(runner, "run_requested_dag", autospec=True, side_effect=runner.LocalRunSetupError("nope"))
@pytest.mark.parametrize(("debug", "forks_tries"), [(False, True), (True, False)])
def test_execute_ends_fork_server_and_disposes_async_engine_even_when_setup_fails(
    _, prepare, configure_logging, mock_dispose, debug, forks_tries
):
    with pytest.raises(runner.LocalRunSetupError):
        runner.execute({"debug": debug})

    assert prepare.called is forks_tries
    assert prepare.return_value.close.called is forks_tries
    mock_dispose.assert_awaited_once_with()


@mock.patch.object(runner.settings, "dispose_async_engine", autospec=True)
@mock.patch.object(runner, "configure_local_run_logging", autospec=True)
@mock.patch.object(runner, "run_requested_dag", autospec=True)
@mock.patch.object(runner, "is_ide_debugger_attached", autospec=True)
@pytest.mark.parametrize(
    ("launcher_debugger", "run_debugger", "warns"),
    [(True, False, True), (True, True, False), (False, False, False)],
)
def test_execute_says_when_the_debugger_does_not_follow_the_run(
    is_attached, _run, _logging, _dispose, launcher_debugger, run_debugger, warns, capsys
):
    is_attached.return_value = run_debugger

    runner.execute({"debug": True, "ide_debugger": launcher_debugger})

    assert ("so it will not stop in tasks" in capsys.readouterr().err) is warns


@mock.patch.dict(os.environ)
@mock.patch.object(runner.settings, "dispose_async_engine", autospec=True)
@mock.patch.object(runner, "configure_local_run_logging", autospec=True)
@mock.patch.object(runner, "run_requested_dag", autospec=True)
@mock.patch.object(runner, "prepare_supervised_tries", autospec=True)
def test_execute_marks_its_tries_as_local_before_forking_them(prepare, _run, _logging, _dispose):
    os.environ.pop("_AIRFLOW__LOCAL_RUN", None)
    seen = []
    prepare.side_effect = lambda: seen.append(os.environ.get("_AIRFLOW__LOCAL_RUN"))

    runner.execute({})

    assert seen == ["1"]


@mock.patch.object(runner.os, "_exit", autospec=True)
@mock.patch.object(runner.logging, "shutdown", autospec=True)
@mock.patch.object(runner.settings, "dispose_orm", autospec=True)
def test_exit_without_teardown_closes_connections_and_logging_first(mock_dispose, mock_shutdown, mock_exit):
    calls = mock.NonCallableMock(spec=["attach_mock", "mock_calls"])
    calls.attach_mock(mock_dispose, "dispose_orm")
    calls.attach_mock(mock_shutdown, "shutdown_logging")
    calls.attach_mock(mock_exit, "exit")

    runner.exit_without_teardown(3)

    assert calls.mock_calls == [mock.call.dispose_orm(), mock.call.shutdown_logging(), mock.call.exit(3)]
