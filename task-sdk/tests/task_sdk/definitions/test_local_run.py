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
import os
import pickle
import runpy
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import types
from pathlib import Path
from typing import Any
from unittest import mock

import psutil
import pytest
import time_machine

from airflow.sdk.definitions import local_run
from airflow.sdk.definitions.local_run import (
    CHILD_MODULE,
    INTERRUPT_GRACE_SECONDS,
    PROTOCOL_VERSION,
    DagRunResult,
    build_result,
    find_dag_source,
    find_project_root,
    get_setup_error_kind,
    is_ide_debugger_attached,
    is_unguarded_module_level_call,
    prepare_project_home,
    run_dag_file,
    wait_for_child,
)
from airflow.sdk.exceptions import (
    DagExecutionError,
    LocalRunConfigError,
    LocalRunDagFileError,
    LocalRunError,
    LocalRunUsageError,
)

REAL_POPEN = subprocess.Popen
REAL_PROCESS = psutil.Process


def make_result(**kwargs) -> DagRunResult:
    values: dict[str, Any] = {
        "dag_id": "example",
        "run_id": "manual__1",
        "state": "success",
        "task_states": {("numbers", -1): "success", ("double", 0): "success", ("skipped", -1): "skipped"},
        "project_home": Path("/project/.airflow"),
        "outputs": {("numbers", -1, "return_value"): [1, 2], ("double", 0, "return_value"): 2},
    }
    values.update(kwargs)
    return DagRunResult(**values)


def make_payload(**kwargs) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "version": PROTOCOL_VERSION,
        "dag_id": "example",
        "run_id": "manual__1",
        "state": "success",
        "task_states": {("numbers", -1): "success"},
        "outputs": {("numbers", -1, "return_value"): pickle.dumps([1, 2])},
        "output_reprs": {("numbers", -1, "return_value"): "[1, 2]"},
        "output_errors": {},
        "dag_module": None,
        "ran": frozenset({("numbers", -1)}),
        "cancelled": False,
    }
    payload.update(kwargs)
    return payload


def define_summary_class(module_name: str, file: str | None = None) -> types.ModuleType:
    module = types.ModuleType(module_name)
    if file is not None:
        module.__file__ = file
    exec("class Summary:\n    def __init__(self, rows):\n        self.rows = rows\n", module.__dict__)
    return module


class TestDagRunResult:
    @pytest.mark.parametrize(
        ("args", "expected"),
        [
            pytest.param(("numbers",), [1, 2], id="unmapped"),
            pytest.param(("double", 0), 2, id="mapped"),
            pytest.param(("double", 0, "return_value"), 2, id="explicit-key"),
        ],
    )
    def test_output_returns_pushed_value(self, args, expected):
        assert make_result().output(*args) == expected

    def test_output_is_none_for_succeeded_task_without_xcom(self):
        result = make_result(task_states={("noop", -1): "success"}, outputs={})

        assert result.output("noop") is None

    @pytest.mark.parametrize(
        ("args", "match"),
        [
            pytest.param(("missing",), "has no task 'missing'", id="unknown-task"),
            pytest.param(("double", 5), r"no map index 5; available: \[0\]", id="unknown-map-index"),
            pytest.param(("skipped",), r"task state: skipped", id="not-succeeded"),
            pytest.param(("numbers", -1, "custom"), "has no output 'custom'", id="unknown-key"),
        ],
    )
    def test_output_raises_key_error(self, args, match):
        with pytest.raises(KeyError, match=match):
            make_result().output(*args)

    def test_output_of_mapped_task_lists_its_instances(self):
        result = make_result(
            task_states={("double", 0): "success", ("double", 1): "success"},
            outputs={("double", 1, "return_value"): 4, ("double", 0, "return_value"): 2},
        )

        assert result.output("double") == [2, 4]

    def test_output_raises_value_error_for_untransferable_value(self):
        result = make_result(output_errors={("numbers", -1, "return_value"): "TypeError: nope"})

        with pytest.raises(ValueError, match="could not be transferred: TypeError: nope"):
            result.output("numbers")

    @pytest.mark.parametrize(("state", "expected"), [("success", True), ("failed", False)])
    def test_succeeded(self, state, expected):
        assert make_result(state=state).succeeded is expected


class TestProjectHome:
    def test_find_project_root_uses_nearest_pyproject(self, tmp_path):
        (tmp_path / "pyproject.toml").touch()
        (tmp_path / "pkg" / "inner").mkdir(parents=True)
        (tmp_path / "pkg" / "pyproject.toml").touch()

        assert find_project_root(tmp_path / "pkg" / "inner" / "pipeline.py") == tmp_path / "pkg"

    def test_find_project_root_falls_back_to_file_directory(self, tmp_path):
        source = tmp_path / "pipeline.py"

        assert find_project_root(source) == tmp_path

    def test_prepare_project_home_ignores_its_contents(self, tmp_path):
        home = prepare_project_home(tmp_path)
        prepare_project_home(tmp_path)

        assert home == tmp_path / ".airflow"
        assert (home / ".gitignore").read_text() == "*\n"

    def test_prepare_project_home_creates_a_directory_for_its_owner_alone(self, tmp_path):
        home = prepare_project_home(tmp_path)

        assert stat.S_IMODE(home.stat().st_mode) == 0o700

    def test_prepare_project_home_makes_a_directory_others_can_reach_private(self, tmp_path):
        (tmp_path / ".airflow").mkdir(mode=0o755)
        (tmp_path / ".airflow").chmod(0o755)

        home = prepare_project_home(tmp_path)

        assert stat.S_IMODE(home.stat().st_mode) == 0o700

    def test_prepare_project_home_refuses_a_directory_of_another_user(self, tmp_path):
        (tmp_path / ".airflow").mkdir()

        with mock.patch.object(local_run.os, "getuid", autospec=True, return_value=os.getuid() + 1):
            with pytest.raises(LocalRunConfigError, match="belongs to another user"):
                prepare_project_home(tmp_path)


class TestWaitForChild:
    @pytest.fixture(autouse=True)
    def default_termination_signals(self):
        # A shell started with nohup passes an ignored SIGHUP on to every command it runs.
        saved = {signum: signal.signal(signum, signal.SIG_DFL) for signum in (signal.SIGTERM, signal.SIGHUP)}
        yield
        for signum, handler in saved.items():
            signal.signal(signum, handler)

    @pytest.fixture
    def process_tree(self):
        with mock.patch.object(psutil, "Process", autospec=True) as process_tree:
            process_tree.return_value.children.return_value = []
            yield process_tree

    def test_returns_exit_code(self):
        process = mock.create_autospec(subprocess.Popen, instance=True)
        process.wait.return_value = 1

        assert wait_for_child(process) == 1
        process.send_signal.assert_not_called()

    def test_interrupt_lets_child_finish_then_reraises(self):
        process = mock.create_autospec(subprocess.Popen, instance=True)
        process.wait.side_effect = [KeyboardInterrupt, 130]

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process.send_signal.assert_called_once_with(signal.SIGINT)
        assert process.wait.call_args_list == [mock.call(), mock.call(timeout=INTERRUPT_GRACE_SECONDS)]
        process.kill.assert_not_called()

    def test_second_interrupt_kills_child(self, process_tree):
        process = mock.create_autospec(subprocess.Popen, instance=True, pid=4242)
        process.wait.side_effect = [KeyboardInterrupt, KeyboardInterrupt, -9]

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process.kill.assert_called_once_with()

    def test_child_exceeding_grace_period_is_killed(self, process_tree):
        process = mock.create_autospec(subprocess.Popen, instance=True, pid=4242)
        process.wait.side_effect = [KeyboardInterrupt, subprocess.TimeoutExpired("cmd", 30), -9]

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process.kill.assert_called_once_with()

    def test_killing_the_child_kills_what_it_started(self, process_tree):
        process = mock.create_autospec(subprocess.Popen, instance=True, pid=4242)
        process.wait.side_effect = [KeyboardInterrupt, KeyboardInterrupt, -9]
        fork_server = mock.create_autospec(REAL_PROCESS, instance=True)
        task = mock.create_autospec(REAL_PROCESS, instance=True)
        task.kill.side_effect = psutil.NoSuchProcess(1)
        process_tree.return_value.children.return_value = [fork_server, task]

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process_tree.assert_called_once_with(4242)
        process_tree.return_value.children.assert_called_once_with(recursive=True)
        fork_server.kill.assert_called_once_with()
        task.kill.assert_called_once_with()

    def test_child_that_ended_before_it_is_killed_has_nothing_to_kill(self, process_tree):
        process = mock.create_autospec(subprocess.Popen, instance=True, pid=4242)
        process.wait.side_effect = [KeyboardInterrupt, KeyboardInterrupt, -9]
        process_tree.side_effect = psutil.NoSuchProcess(4242)

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process.kill.assert_called_once_with()

    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP], ids=["sigterm", "sighup"])
    def test_termination_is_an_interrupt(self, signum):
        process = mock.create_autospec(subprocess.Popen, instance=True)
        before = signal.getsignal(signum)

        def terminated(timeout=None):
            if timeout is None:
                signal.getsignal(signum)(signum, None)
            return 130

        process.wait.side_effect = terminated

        with pytest.raises(KeyboardInterrupt):
            wait_for_child(process)

        process.send_signal.assert_called_once_with(signal.SIGINT)
        process.kill.assert_not_called()
        assert signal.getsignal(signum) == before

    def test_hangup_the_caller_ignores_stays_ignored(self):
        process = mock.create_autospec(subprocess.Popen, instance=True)
        process.wait.side_effect = lambda: signal.getsignal(signal.SIGHUP)
        before = signal.signal(signal.SIGHUP, signal.SIG_IGN)
        try:
            assert wait_for_child(process) is signal.SIG_IGN
        finally:
            signal.signal(signal.SIGHUP, before)

    def test_signal_handlers_are_left_alone_off_the_main_thread(self):
        process = mock.create_autospec(subprocess.Popen, instance=True)
        process.wait.side_effect = lambda: signal.getsignal(signal.SIGTERM)
        before = signal.getsignal(signal.SIGTERM)
        seen = []

        thread = threading.Thread(target=lambda: seen.append(wait_for_child(process)))
        thread.start()
        thread.join()

        assert seen == [before]


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (LocalRunUsageError("x"), "usage"),
        (LocalRunDagFileError("x"), "dag_file"),
        (LocalRunConfigError("x"), "config"),
        (LocalRunError("x"), None),
        (OSError("x"), None),
    ],
)
def test_setup_error_kind_is_the_one_its_caller_raises_again(error, kind):
    assert get_setup_error_kind(error) == kind


class TestBuildResult:
    def test_success(self, tmp_path):
        result = build_result(make_payload(), 0, tmp_path, tmp_path / "dag.py")

        assert result.output("numbers") == [1, 2]
        assert result.project_home == tmp_path
        assert result.ran == {("numbers", -1)}

    def test_failed_run_raises_with_result(self, tmp_path):
        payload = make_payload(
            state="failed",
            task_states={("numbers", -1): "failed", ("double", 1): "failed"},
            failures={("double", 1): "ValueError: boom"},
        )

        with pytest.raises(
            DagExecutionError, match=r"failed tasks: double\[1\] \(ValueError: boom\), numbers$"
        ) as ctx:
            build_result(payload, 1, tmp_path, tmp_path / "dag.py")

        assert ctx.value.result.task_states[("numbers", -1)] == "failed"
        assert ctx.value.result.failures == {("double", 1): "ValueError: boom"}

    @pytest.mark.parametrize(
        ("payload", "error", "match"),
        [
            pytest.param(
                None, LocalRunError, "exited with code 1 without reporting a result", id="no-result"
            ),
            pytest.param(
                {"version": 99}, LocalRunConfigError, "Unsupported local run result version 99", id="version"
            ),
            pytest.param(
                {"version": PROTOCOL_VERSION, "error": "Dag 'x' has no task 'y'", "error_kind": "usage"},
                LocalRunUsageError,
                "has no task",
                id="usage",
            ),
            pytest.param(
                {"version": PROTOCOL_VERSION, "error": "No Dags found", "error_kind": "dag_file"},
                LocalRunDagFileError,
                "No Dags found",
                id="dag-file",
            ),
            pytest.param(
                {"version": PROTOCOL_VERSION, "error": "The secrets backend", "error_kind": "config"},
                LocalRunConfigError,
                "The secrets backend",
                id="config",
            ),
            pytest.param(
                {"version": PROTOCOL_VERSION, "error": "No Dags found"},
                LocalRunError,
                "No Dags",
                id="no-kind",
            ),
        ],
    )
    def test_setup_problems_raise_what_the_user_has_to_fix(self, tmp_path, payload, error, match):
        with pytest.raises(error, match=match) as ctx:
            build_result(payload, 1, tmp_path, tmp_path / "dag.py")

        assert type(ctx.value) is error

    def test_cancelled_run_raises_keyboard_interrupt(self, tmp_path):
        with pytest.raises(KeyboardInterrupt):
            build_result({"version": PROTOCOL_VERSION, "cancelled": True}, 130, tmp_path, tmp_path / "dag.py")

    def test_classes_from_the_dag_file_load_from_this_process_module_for_it(self, tmp_path, monkeypatch):
        source = (tmp_path / "dag.py").resolve()
        imported_by_run = define_summary_class("unusual_prefix_0_dag")
        with monkeypatch.context() as m:
            m.setitem(sys.modules, "unusual_prefix_0_dag", imported_by_run)
            data = pickle.dumps(imported_by_run.Summary(3))
        callers = define_summary_class("callers_dag", file=str(source))
        monkeypatch.setitem(sys.modules, "callers_dag", callers)
        payload = make_payload(
            task_states={("summary", -1): "success"},
            outputs={("summary", -1, "return_value"): data},
            dag_module="unusual_prefix_0_dag",
        )

        summary = build_result(payload, 0, tmp_path, source).output("summary")

        assert type(summary) is callers.Summary
        assert summary.rows == 3

    def test_output_that_cannot_load_here_spares_the_others_and_keeps_its_repr(self, tmp_path, monkeypatch):
        imported_by_run = define_summary_class("unusual_prefix_0_dag")
        with monkeypatch.context() as m:
            m.setitem(sys.modules, "unusual_prefix_0_dag", imported_by_run)
            data = pickle.dumps(imported_by_run.Summary(3))
        reprs = {
            ("numbers", -1, "return_value"): "[1, 2]",
            ("summary", -1, "return_value"): "Summary(rows=3)",
        }
        payload = make_payload(
            task_states={("numbers", -1): "success", ("summary", -1): "success"},
            outputs={
                ("numbers", -1, "return_value"): pickle.dumps([1, 2]),
                ("summary", -1, "return_value"): data,
            },
            output_reprs=reprs,
            dag_module="unusual_prefix_0_dag",
        )

        result = build_result(payload, 0, tmp_path, tmp_path / "dag.py")

        assert result.output("numbers") == [1, 2]
        with pytest.raises(
            ValueError, match="Summary is defined in dag.py, which this process has not imported"
        ):
            result.output("summary")
        assert result.output_reprs == reprs


class TestIsIdeDebuggerAttached:
    @pytest.fixture
    def debugger_tool_id(self):
        if sys.monitoring.get_tool(sys.monitoring.DEBUGGER_ID) is not None:
            pytest.skip("A debugger already holds the sys.monitoring debugger ID")
        yield sys.monitoring.DEBUGGER_ID
        if sys.monitoring.get_tool(sys.monitoring.DEBUGGER_ID) is not None:
            sys.monitoring.free_tool_id(sys.monitoring.DEBUGGER_ID)

    @pytest.mark.skipif(sys.version_info < (3, 12), reason="sys.monitoring is new in Python 3.12")
    @pytest.mark.parametrize(("tool", "attached"), [("pydevd", True), ("other", False), (None, False)])
    def test_monitoring_tool(self, debugger_tool_id, tool, attached):
        if tool is not None:
            sys.monitoring.use_tool_id(debugger_tool_id, tool)

        assert is_ide_debugger_attached() is attached

    @pytest.mark.parametrize(
        ("tracer_module", "attached"),
        [
            ("_pydevd_bundle.pydevd_trace_dispatch_regular", True),
            ("coverage.pytracer", False),
            (None, False),
        ],
    )
    def test_trace_function(self, tracer_module, attached):
        tracer = None
        if tracer_module is not None:

            def tracer(frame, event, arg):
                return None

            tracer.__module__ = tracer_module

        with mock.patch.object(sys, "gettrace", autospec=True, return_value=tracer):
            assert is_ide_debugger_attached() is attached


class TestIsUnguardedModuleLevelCall:
    @pytest.mark.parametrize(
        ("statement", "expected"),
        [
            pytest.param("check()", True, id="top-level"),
            pytest.param("result = [check()]", True, id="assignment"),
            pytest.param('if __name__ == "__main__":\n    check()', False, id="guarded"),
            pytest.param('check() if __name__ == "__main__" else None', False, id="conditional-expression"),
            pytest.param("def main():\n    check()\n\nmain()", False, id="inside-a-function"),
            pytest.param("try:\n    check()\nexcept Exception:\n    pass", False, id="compound-statement"),
        ],
    )
    def test_detects_calls_that_importing_the_file_also_makes(self, tmp_path, statement, expected):
        path = tmp_path / "dag.py"
        path.write_text(
            textwrap.dedent(
                """\
                import sys

                found = []

                def check():
                    found.append(is_unguarded_module_level_call(__file__, sys._getframe(1)))

                """
            )
            + statement
            + "\n"
        )

        namespace = runpy.run_path(
            str(path),
            init_globals={"is_unguarded_module_level_call": is_unguarded_module_level_call},
            run_name="__main__",
        )

        assert namespace["found"] == [expected]


SELECTION_KEYS = (
    "task_ids",
    "task_group_ids",
    "include_upstream",
    "include_downstream",
    "run_id",
    "inputs",
    "keep_task_state",
)


class TestFindDagSource:
    @pytest.fixture
    def dag(self):
        return object()

    @staticmethod
    def make_module(name: str, file: Path | None, **bound: Any) -> types.ModuleType:
        module = types.ModuleType(name)
        if file is not None:
            module.__file__ = str(file)
        module.__dict__.update(bound)
        return module

    def test_a_script_that_binds_a_dag_built_in_a_factory_module_is_the_source(
        self, monkeypatch, tmp_path, dag
    ):
        factory = self.make_module("factory", tmp_path / "factory.py")
        script = self.make_module("__main__", tmp_path / "pipeline.py", workflow=dag)
        monkeypatch.setitem(sys.modules, "factory", factory)
        monkeypatch.setitem(sys.modules, "__main__", script)

        assert find_dag_source(dag, str(tmp_path / "factory.py")) == str(tmp_path / "pipeline.py")

    def test_the_file_a_dag_was_built_in_stays_the_source_when_it_binds_the_dag_itself(
        self, monkeypatch, tmp_path, dag
    ):
        dags = self.make_module("dags", tmp_path / "dags.py", workflow=dag)
        script = self.make_module("__main__", tmp_path / "pipeline.py", workflow=dag)
        monkeypatch.setitem(sys.modules, "dags", dags)
        monkeypatch.setitem(sys.modules, "__main__", script)

        assert find_dag_source(dag, str(tmp_path / "dags.py")) == str(tmp_path / "dags.py")

    def test_the_script_a_dag_was_built_in_is_the_source(self, monkeypatch, tmp_path, dag):
        script = self.make_module("__main__", tmp_path / "pipeline.py", workflow=dag)
        monkeypatch.setitem(sys.modules, "__main__", script)

        assert find_dag_source(dag, str(tmp_path / "pipeline.py")) == str(tmp_path / "pipeline.py")

    def test_a_script_that_does_not_bind_the_dag_is_not_the_source(self, monkeypatch, tmp_path, dag):
        script = self.make_module("__main__", tmp_path / "pipeline.py", workflow=object())
        monkeypatch.setitem(sys.modules, "__main__", script)

        assert find_dag_source(dag, str(tmp_path / "factory.py")) == str(tmp_path / "factory.py")

    def test_a_main_module_without_a_file_is_not_the_source(self, monkeypatch, tmp_path, dag):
        monkeypatch.setitem(sys.modules, "__main__", self.make_module("__main__", None, workflow=dag))

        assert find_dag_source(dag, str(tmp_path / "factory.py")) == str(tmp_path / "factory.py")


class TestRunDagFile:
    @pytest.fixture
    def source(self, tmp_path):
        (tmp_path / "pyproject.toml").touch()
        source = tmp_path / "pipeline.py"
        source.touch()
        return source

    @time_machine.travel("2026-11-09T10:00:00Z", tick=False)
    @mock.patch(
        "airflow.sdk.definitions.local_run.is_ide_debugger_attached", autospec=True, return_value=True
    )
    @mock.patch("airflow.sdk.definitions.local_run.subprocess.Popen", autospec=True)
    def test_runs_child_with_request_and_project_environment(self, mock_popen, _, source, tmp_path):
        seen = {}

        def fake_child(command, env):
            request = json.loads(Path(command[-1]).read_text())
            seen.update(command=command, env=env, request=request)
            Path(request["result_path"]).write_bytes(pickle.dumps(make_payload()))
            process = mock.create_autospec(REAL_POPEN, instance=True)
            process.wait.return_value = 0
            return process

        mock_popen.side_effect = fake_child

        before = time.monotonic()
        result = run_dag_file(
            source, dag_id="example", run_conf={"n": 1}, triggered_by="cli", debug=True, retries=False
        )
        after = time.monotonic()

        assert result.output("numbers") == [1, 2]
        assert result.project_home == tmp_path / ".airflow"
        assert seen["command"][:3] == [sys.executable, "-m", CHILD_MODULE]
        assert seen["env"]["AIRFLOW_HOME"] == str(tmp_path / ".airflow")
        assert seen["request"] == {
            "version": PROTOCOL_VERSION,
            "source": str(source),
            "dag_id": "example",
            "run_conf": {"n": 1},
            "triggered_by": "cli",
            "debug": True,
            "keep_history": True,
            "retries": False,
            "result_path": seen["request"]["result_path"],
            "started_at": mock.ANY,
            "parent_pid": os.getpid(),
            "ide_debugger": True,
        }
        assert before <= seen["request"]["started_at"] <= after
        assert not Path(seen["request"]["result_path"]).parent.exists()

    @mock.patch(
        "airflow.sdk.definitions.local_run.tempfile.TemporaryDirectory",
        autospec=True,
        side_effect=tempfile.TemporaryDirectory,
    )
    @mock.patch("airflow.sdk.definitions.local_run.subprocess.Popen", autospec=True)
    def test_run_without_history_gets_a_home_of_its_own(self, mock_popen, mock_tmp, source, tmp_path):
        seen = {}

        def fake_child(command, env):
            request = json.loads(Path(command[-1]).read_text())
            seen.update(env=env, request=request)
            Path(request["result_path"]).write_bytes(pickle.dumps(make_payload()))
            process = mock.create_autospec(REAL_POPEN, instance=True)
            process.wait.return_value = 0
            return process

        mock_popen.side_effect = fake_child

        result = run_dag_file(source, keep_history=False)

        run_dir = Path(seen["request"]["result_path"]).parent
        assert seen["env"]["AIRFLOW_HOME"] == str(run_dir / "home")
        assert seen["request"]["keep_history"] is False
        assert result.project_home is None
        assert not (tmp_path / ".airflow").exists()
        assert not run_dir.exists()
        mock_tmp.assert_called_once_with(prefix="airflow-run-", ignore_cleanup_errors=True)

    @mock.patch("airflow.sdk.definitions.local_run.sys.platform", "win32")
    def test_refuses_windows_before_anything_else(self, tmp_path):
        # Any other check would refuse this file first.
        with pytest.raises(LocalRunConfigError, match="needs Linux or macOS; on Windows, run it in WSL2"):
            run_dag_file(tmp_path / "missing.txt")

    def test_rejects_a_path_that_is_not_a_file(self, tmp_path):
        with pytest.raises(LocalRunUsageError, match="needs a Dag file; .* is not a file"):
            run_dag_file(tmp_path)

    @pytest.mark.parametrize("blocked", [".airflow", ".airflow/fernet.key"])
    def test_unusable_history_is_a_setup_error(self, source, blocked):
        path = source.parent / blocked
        if path.name == ".airflow":
            path.touch()
        else:
            path.mkdir(parents=True)
        with pytest.raises(LocalRunConfigError, match="Cannot prepare"):
            run_dag_file(source)

    def test_rejects_non_dict_run_conf(self, source):
        with pytest.raises(TypeError, match="run_conf must be a dict, not list"):
            run_dag_file(source, run_conf=[1])

    def test_rejects_a_number_of_retries(self, source):
        with pytest.raises(TypeError, match="retries takes True, .* or False, for one attempt; not 1$"):
            run_dag_file(source, retries=1)

    @mock.patch("airflow.sdk.definitions.local_run.subprocess.Popen", autospec=True)
    def test_task_selection_reaches_the_request(self, mock_popen, source):
        seen = {}

        def fake_child(command, env):
            seen.update(json.loads(Path(command[-1]).read_text()))
            Path(seen["result_path"]).write_bytes(pickle.dumps(make_payload()))
            process = mock.create_autospec(REAL_POPEN, instance=True)
            process.wait.return_value = 0
            return process

        mock_popen.side_effect = fake_child

        run_dag_file(
            source,
            task_ids=["total", ("double", 1)],
            task_group_ids=["transform"],
            include_downstream=True,
            run_id="manual__1",
            keep_task_state=True,
        )

        # JSON carries the (task_id, map_index) tuple as a list.
        assert {key: seen[key] for key in SELECTION_KEYS} == {
            "task_ids": ["total", ["double", 1]],
            "task_group_ids": ["transform"],
            "include_upstream": False,
            "include_downstream": True,
            "run_id": "manual__1",
            "inputs": None,
            "keep_task_state": True,
        }

    @mock.patch("airflow.sdk.definitions.local_run.subprocess.Popen", autospec=True)
    def test_inputs_reach_the_request_serialized_as_xcom_values(self, mock_popen, source):
        seen = {}

        def fake_child(command, env):
            seen.update(json.loads(Path(command[-1]).read_text()))
            Path(seen["result_path"]).write_bytes(pickle.dumps(make_payload()))
            process = mock.create_autospec(REAL_POPEN, instance=True)
            process.wait.return_value = 0
            return process

        mock_popen.side_effect = fake_child

        run_dag_file(source, task_ids=["total"], inputs={"double": [2, 4], "pair": (1, 2)})

        # A tuple is serialized with its class, as a task's return value is for XCom.
        assert seen["inputs"] == {
            "double": [2, 4],
            "pair": {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1, 2]},
        }

    @pytest.mark.parametrize(
        ("kwargs", "error", "match"),
        [
            pytest.param({"task_ids": "total"}, TypeError, "take a list", id="string-task-ids"),
            pytest.param({"task_group_ids": "group"}, TypeError, "take a list", id="string-group-ids"),
            pytest.param(
                {"task_ids": [("double", "1")]}, TypeError, "not \\('double', '1'\\)", id="bad-index"
            ),
            pytest.param(
                {"task_ids": [("double", True)]}, TypeError, "not \\('double', True\\)", id="bool-index"
            ),
            pytest.param(
                {"include_upstream": True}, ValueError, "apply to selected tasks", id="no-selection"
            ),
            pytest.param({"run_id": "manual__1"}, ValueError, "apply to selected tasks", id="run-id-alone"),
            pytest.param(
                {"task_ids": ["total"], "run_id": "manual__1", "run_conf": {"n": 1}},
                ValueError,
                "Run manual__1 keeps the conf it ran with",
                id="conf-for-an-earlier-run",
            ),
            pytest.param(
                {"task_ids": ["total"], "run_id": "manual__1", "keep_history": False},
                ValueError,
                "run_id names a run in the project's history",
                id="run-id-without-history",
            ),
            pytest.param(
                {"inputs": {"double": [2]}}, ValueError, "apply to selected tasks", id="inputs-alone"
            ),
            pytest.param(
                {"task_ids": ["total"], "inputs": [("double", [2])]},
                TypeError,
                "inputs takes a dict of task IDs to their outputs",
                id="inputs-not-a-dict",
            ),
            pytest.param(
                {"task_ids": ["total"], "inputs": {"double": [2]}, "run_id": "manual__1"},
                ValueError,
                "inputs run the selected tasks in a new run; leave out run_id",
                id="inputs-for-an-earlier-run",
            ),
            pytest.param(
                {"task_ids": ["total"], "inputs": {"double": [2]}, "include_upstream": True},
                ValueError,
                "so those tasks do not run; leave out include_upstream",
                id="inputs-with-upstream",
            ),
            pytest.param(
                {"keep_task_state": True},
                LocalRunUsageError,
                "a run of the whole Dag is a new run, which has none; pass task_ids or task_group_ids",
                id="keep-task-state-alone",
            ),
            pytest.param(
                {"task_ids": ["total"], "keep_task_state": True, "keep_history": False},
                LocalRunUsageError,
                "keep_task_state keeps task state from a run in the project's history",
                id="keep-task-state-without-history",
            ),
            pytest.param(
                {"task_ids": ["total"], "keep_task_state": True, "run_conf": {"n": 1}},
                LocalRunUsageError,
                "run_conf runs the selected tasks in a new run, which has no task state to keep",
                id="keep-task-state-with-conf",
            ),
            pytest.param(
                {"task_ids": ["total"], "keep_task_state": True, "inputs": {"double": [2]}},
                LocalRunUsageError,
                "inputs run the selected tasks in a new run, which has no task state to keep",
                id="keep-task-state-with-inputs",
            ),
            pytest.param(
                {"task_ids": ["total"], "inputs": {"double": object()}},
                TypeError,
                "The input for double cannot be stored as an XCom: ",
                id="input-not-serializable",
            ),
        ],
    )
    @mock.patch("airflow.sdk.definitions.local_run.subprocess.Popen", autospec=True)
    def test_invalid_task_selection_is_refused_before_the_run_starts(
        self, mock_popen, source, kwargs, error, match
    ):
        with pytest.raises(error, match=match):
            run_dag_file(source, **kwargs)

        mock_popen.assert_not_called()

    @pytest.mark.parametrize(
        ("argument", "resource"), [("connections_file", "connections"), ("variables_file", "variables")]
    )
    def test_missing_resource_file_is_refused(self, source, tmp_path, argument, resource):
        with pytest.raises(LocalRunUsageError, match=f"The {resource} file .*missing.yaml does not exist$"):
            run_dag_file(source, **{argument: tmp_path / "missing.yaml"})

    @mock.patch(
        "airflow.sdk.definitions.local_run.importlib.util.find_spec", autospec=True, return_value=None
    )
    def test_requires_airflow_core(self, _, source):
        with pytest.raises(LocalRunConfigError, match="needs apache-airflow-core"):
            run_dag_file(source)
