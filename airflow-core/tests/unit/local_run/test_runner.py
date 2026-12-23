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
import importlib.util
import json
import os
import pickle
import signal
import sqlite3
import stat
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path
from unittest import mock

import psutil
import pytest
from alembic.util import CommandError
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, scoped_session

from airflow.local_run import runner
from airflow.sdk import DAG, Param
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
from airflow.utils.types import DagRunTriggeredByType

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
    child, _ = start_run(project, tmp_path, source, source.with_suffix(".started"))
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
    child, _ = start_run(project, tmp_path, source, source.with_suffix(".started"))
    child.send_signal(signal.SIGINT)
    assert child.wait(timeout=60) == 130
    assert source.with_suffix(".cleaned").exists()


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


def test_loop_outputs_keep_each_iteration_and_mapped_position(project):
    source = write_dag_file(
        project,
        "pipeline.py",
        """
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
                    return value * 10

                process.expand(value=items())

            batch.loop(max_iterations=2)

        workflow = example()
        """,
    )
    result = run_dag_file(source)
    assert result.output("batch.items") == [[1, 2], [2, 3]]
    assert result.output("batch.process") == [10, 20, 20, 30]
    assert result.output("batch.process", (2, 0)) == 20
    assert result.task_states["batch.process", (1, 0)] == "success"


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
def test_broken_trigger_follows_normal_task_retry_policy(project, action):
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
    assert run_dag_file(source).output("deferred") == "retried"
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


def test_run_without_history_leaves_the_project_alone(project):
    result = run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE), keep_history=False)

    assert result.output("total") == 12
    assert result.project_home is None
    assert not (project / ".airflow").exists()


RUN_JOBS = """
SELECT dag_run.dag_id, dag_run.state, job.job_type, job.state FROM dag_run
JOIN job ON job.id = dag_run.creating_job_id ORDER BY dag_run.run_after
"""


def test_run_is_driven_by_a_job_that_ends_with_it(project):
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))

    assert query(project, RUN_JOBS) == [("example", "success", "LocalRunJob", "success")]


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


def test_failed_run_raises_with_result(project):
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

    with pytest.raises(DagExecutionError, match="failed tasks: boom$") as ctx:
        run_dag_file(source)

    assert ctx.value.result.task_states == {
        ("boom", -1): "failed",
        ("after", -1): "upstream_failed",
        ("last", -1): "upstream_failed",
    }
    with pytest.raises(KeyError, match="task state: upstream_failed"):
        ctx.value.result.output("after")


def test_module_state_starts_fresh_for_each_supervised_try(project):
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

    with pytest.raises(DagExecutionError) as ctx:
        run_dag_file(source)

    assert ctx.value.result.task_states == {("counter", -1): "failed"}
    assert query(project, "SELECT COUNT(*) FROM task_instance") == [(3,)]


def test_task_that_ends_its_process_fails_only_its_own_try(project):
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
    ],
)
def test_setup_errors_say_what_to_fix(project, source, dag_id, error, match):
    path = write_dag_file(project, "broken.py", source)

    with pytest.raises(error, match=match):
        run_dag_file(path, dag_id=dag_id)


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


def test_history_is_private_to_its_owner(project):
    run_dag_file(write_dag_file(project, "pipeline.py", PIPELINE))

    assert stat.S_IMODE((project / ".airflow").stat().st_mode) == 0o700


def write_run_request(tmp_path: Path, source: Path) -> tuple[Path, Path]:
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
                "result_path": str(result_path),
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


def start_sleepy_run(project: Path, tmp_path: Path) -> tuple[subprocess.Popen, Path, Path]:
    """
    Start a run of a slow task in its own process, as the launcher does, and wait until the task is running.

    Returns the run's process, the file its result will be written to, and the file holding the task's pid.
    """
    started = tmp_path / "started"
    child, result_path = start_run(project, tmp_path, write_sleepy_dag(project, started), started)
    return child, result_path, started


def wait_until_started(process: subprocess.Popen, started: Path) -> None:
    deadline = time.monotonic() + 120
    while not started.exists() or not started.read_text():
        assert process.poll() is None, "the process exited before the task started"
        assert time.monotonic() < deadline, "task did not start"
        time.sleep(0.2)


def start_run(project: Path, tmp_path: Path, source: Path, started: Path) -> tuple[subprocess.Popen, Path]:
    """Start a run in its own process, as the launcher does, and wait until its task writes to ``started``."""
    request, result_path = write_run_request(tmp_path, source)
    child = subprocess.Popen(
        [sys.executable, "-m", CHILD_MODULE, str(request)],
        env=build_child_environment(os.environ, home=prepare_project_home(project), root=project),
    )
    wait_until_started(child, started)
    return child, result_path


def test_interrupted_child_records_a_failed_run(project, tmp_path):
    child, result_path, started = start_sleepy_run(project, tmp_path)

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
def test_interrupt_stops_the_command_a_task_started(project, tmp_path, starts_a_command):
    started = tmp_path / "started"
    source = write_dag_file(project, "starts_a_command.py", starts_a_command.format(started=str(started)))
    child, result_path = start_run(project, tmp_path, source, started)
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
        pytest.param("database is locked", "Another local run is writing to it", id="locked"),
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


@mock.patch.object(runner, "create_dag_run", autospec=True)
@mock.patch.object(runner, "register_dags", autospec=True)
def test_start_run_retries_in_a_new_transaction_when_the_database_is_locked(register, create, tmp_path):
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
    session.rollback.assert_called_once_with()


@pytest.mark.parametrize("error", [KeyError("getpwuid(): uid not found: 1500"), OSError("no passwd entry")])
@mock.patch.object(runner.getpass, "getuser", autospec=True)
def test_a_user_the_system_has_no_name_for_runs_without_a_name(getuser, error):
    getuser.side_effect = error

    assert runner.find_login_name() is None


@mock.patch.object(runner.getpass, "getuser", autospec=True, return_value="ada")
def test_the_login_name_is_the_users(getuser):
    assert runner.find_login_name() == "ada"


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


@mock.patch.object(runner.settings, "dispose_async_engine", autospec=True)
@mock.patch.object(runner, "run_requested_dag", autospec=True, side_effect=runner.LocalRunSetupError("nope"))
def test_execute_disposes_async_engine_even_when_setup_fails(_, mock_dispose):
    with pytest.raises(runner.LocalRunSetupError):
        runner.execute({})

    mock_dispose.assert_awaited_once_with()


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
