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
Run a Dag from its source file against a project-owned Airflow environment.

The calling process keeps whatever Airflow configuration it imported with. The run itself happens in
a child interpreter (``python -m airflow.local_run``) whose environment selects the project's home and
database before Airflow is imported, so Airflow's normal initialization applies unchanged. The settings
of that environment are in :mod:`airflow.sdk.definitions._internal.local_run_settings`.
"""

from __future__ import annotations

import ast
import contextlib
import importlib.util
import io
import json
import os
import pickle
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, NoReturn

from airflow.sdk.definitions._internal.local_run_settings import build_child_environment
from airflow.sdk.exceptions import (
    DagExecutionError,
    LocalRunConfigError,
    LocalRunDagFileError,
    LocalRunError,
    LocalRunUsageError,
)

PROTOCOL_VERSION = 2
TaskIndex = int | tuple[int, ...]
PROJECT_HOME_NAME = ".airflow"
CHILD_MODULE = "airflow.local_run"
# What the launcher names the directory it makes for a run's request, result and, without history, database.
LAUNCHER_DIRECTORY_PREFIX = "airflow-run-"
# Set to "1" in the environment of a local run's process, which its task tries inherit.
LOCAL_RUN_ENV = "_AIRFLOW__LOCAL_RUN"

# How long a child gets to record a cancelled run after Ctrl-C before it is killed.
INTERRUPT_GRACE_SECONDS = 30.0

# What the run's process says the user has to fix, when the run could not start.
_SETUP_ERRORS: dict[str, type[LocalRunError]] = {
    "usage": LocalRunUsageError,
    "dag_file": LocalRunDagFileError,
    "config": LocalRunConfigError,
}


def get_setup_error_kind(error: Exception) -> str | None:
    """Return the kind a run's process reports ``error`` as, which its caller raises again; ``None`` if none."""
    return next((kind for kind, error_type in _SETUP_ERRORS.items() if isinstance(error, error_type)), None)


@dataclass(frozen=True)
class DagRunResult:
    """Detached outcome of a local Dag run; it stays usable after the run's resources are released."""

    dag_id: str
    run_id: str
    state: str
    task_states: Mapping[tuple[str, TaskIndex], str]
    # None when the run kept no history.
    project_home: Path | None
    outputs: Mapping[tuple[str, TaskIndex, str], Any] = field(default_factory=dict, repr=False)
    # A short repr of each output, made by the run's process, so it also shows the outputs that this process
    # cannot load, e.g. of a class the Dag file defines when this process has not imported the file.
    output_reprs: Mapping[tuple[str, TaskIndex, str], str] = field(default_factory=dict, repr=False)
    output_errors: Mapping[tuple[str, TaskIndex, str], str] = field(default_factory=dict, repr=False)
    # The error each failed task instance's last attempt ended with, e.g. "ValueError: boom".
    failures: Mapping[tuple[str, TaskIndex], str] = field(default_factory=dict, repr=False)
    # The task instances this call ran: in a rerun, the selected ones; otherwise every one that ran.
    ran: frozenset[tuple[str, TaskIndex]] = field(default_factory=frozenset, repr=False)

    @property
    def succeeded(self) -> bool:
        return self.state == "success"

    def output(self, task_id: str, map_index: TaskIndex = -1, key: str = "return_value") -> Any:
        """
        Return the XCom value a task instance pushed during this run.

        A task that succeeded without pushing ``return_value`` returned ``None``: Airflow does not
        store ``None`` return values. For a mapped task, the default ``map_index`` returns the values of
        all its instances, in map index order. Inside a loop, pass the iteration number for a plain task
        or a tuple of enclosing iteration numbers followed by the mapped position for a mapped task.

        :raises KeyError: the run has no such task instance, or it did not succeed and pushed nothing.
        :raises ValueError: the value exists but could not be transferred out of the run.
        """
        state = self.task_states.get((task_id, map_index))
        if state is None:
            indexes = sorted(i for t, i in self.task_states if t == task_id)
            if not indexes:
                raise KeyError(f"Dag {self.dag_id!r} has no task {task_id!r} in run {self.run_id}")
            if map_index == -1:
                return [self.output(task_id, index, key) for index in indexes]
            raise KeyError(f"Task {task_id!r} has no map index {map_index}; available: {indexes}")
        output_key = (task_id, map_index, key)
        if output_key in self.output_errors:
            raise ValueError(
                f"Output {key!r} of task {task_id!r} could not be transferred: {self.output_errors[output_key]}"
            )
        if output_key in self.outputs:
            return self.outputs[output_key]
        if key == "return_value" and state == "success":
            return None
        raise KeyError(f"Task {task_id!r} has no output {key!r} (task state: {state})")


def find_project_root(source: Path) -> Path:
    """Return the nearest ancestor of ``source`` that holds a ``pyproject.toml``, else its directory."""
    for directory in source.parents:
        if (directory / "pyproject.toml").is_file():
            return directory
    return source.parent


def prepare_project_home(root: Path) -> Path:
    """
    Return the project's ``.airflow/`` directory, created for its owner alone if it is new.

    The database, logs and Fernet key of the history are inside, so a directory of another user, or one that
    others can reach, is not used as it is: the first is refused and the second made private.
    """
    home = root / PROJECT_HOME_NAME
    home.mkdir(mode=0o700, exist_ok=True)
    info = home.stat()
    if info.st_uid != os.getuid():
        raise LocalRunConfigError(
            f"{home} belongs to another user, and a project's history is for its owner alone. "
            "Remove it, or run the Dag as the user who owns it."
        )
    if stat.S_IMODE(info.st_mode) & 0o077:
        home.chmod(0o700)
    gitignore = home / ".gitignore"
    if not gitignore.exists():
        gitignore.write_text("*\n")
    return home


def run_dag_file(
    source: str | os.PathLike[str],
    *,
    dag_id: str | None = None,
    run_conf: dict[str, Any] | None = None,
    connections_file: str | os.PathLike[str] | None = None,
    variables_file: str | os.PathLike[str] | None = None,
    task_ids: Sequence[str | tuple[str, int]] | None = None,
    task_group_ids: Sequence[str] | None = None,
    include_upstream: bool = False,
    include_downstream: bool = False,
    run_id: str | None = None,
    inputs: Mapping[str, Any] | None = None,
    keep_task_state: bool = False,
    triggered_by: str = "test",
    debug: bool = False,
    keep_history: bool = True,
    retries: bool = True,
) -> DagRunResult:
    """
    Run one Dag defined in ``source`` in its project's environment and wait for it to finish.

    With ``task_ids`` or ``task_group_ids``, rerun only those tasks, as Clear does in the UI, in the latest
    finished run that has the outputs of their upstream tasks, or in ``run_id``. With ``run_conf``, or when no
    earlier run has those outputs, a new run runs them and the tasks they need, and records the others as
    skipped. With ``inputs``, a new run runs them alone, and the inputs are the outputs of the tasks they read.
    The rerun tasks start with no task state, as Clear's default does, unless ``keep_task_state``.

    :param dag_id: required when the file defines more than one Dag.
    :param task_ids: task IDs, or ``(task_id, map_index)`` tuples for one mapped task instance.
    :param task_group_ids: task groups whose tasks to rerun.
    :param include_upstream: also rerun the upstream tasks of the selected ones.
    :param include_downstream: also rerun the downstream tasks of the selected ones.
    :param run_id: the run to rerun the selected tasks in.
    :param inputs: the return value of each task directly upstream of the selected ones that they read, by
        task ID; a mapped task's is the list of its map indexes' return values. Those tasks do not run.
    :param keep_task_state: keep the task state of the rerun tasks in their earlier run, so that they resume
        from it. Needs an earlier run to rerun them in.
    :param debug: run task tries inside the run's process rather than each in a process of its own.
    :param keep_history: record the run in the project's history. Otherwise it runs against a database of its
        own, deleted when it ends; selected tasks then always run in a new run, with the tasks they need.
    :param retries: retry failed tasks as their ``retries`` say. Otherwise each task gets one attempt.
    :raises DagExecutionError: the run finished in a failed state.
    :raises LocalRunUsageError: the run cannot start as asked, e.g. the Dag lacks a selected task.
    :raises LocalRunDagFileError: the file failed to import, does not define the Dag, or defines an invalid one.
    :raises LocalRunConfigError: the project is not set up for the run, e.g. its secrets backend.
    :raises LocalRunError: the run's process ended without reporting a result.
    :raises KeyboardInterrupt: the run was interrupted; it is recorded as failed.
    """
    # The run locks its project with fcntl and starts task tries by fork in process groups of their own.
    if sys.platform == "win32":
        raise LocalRunConfigError("Running a Dag locally needs Linux or macOS; on Windows, run it in WSL2")
    started_at = time.monotonic()
    source_path = Path(source).resolve()
    if not source_path.is_file():
        raise LocalRunUsageError(f"A local run needs a Dag file; {source_path} is not a file")
    if run_conf is not None and not isinstance(run_conf, dict):
        raise TypeError(f"run_conf must be a dict, not {type(run_conf).__name__}")
    if not isinstance(retries, bool):
        raise TypeError(
            f"retries takes True, to retry as each task's retries say, or False, for one attempt; not {retries!r}"
        )
    if run_id is not None and not keep_history:
        raise ValueError(
            "run_id names a run in the project's history, which a run without history cannot use"
        )
    if keep_task_state and not keep_history:
        raise LocalRunUsageError(
            "keep_task_state keeps task state from a run in the project's history, which a run without "
            "history does not use"
        )
    selection = build_task_selection(
        task_ids,
        task_group_ids,
        include_upstream=include_upstream,
        include_downstream=include_downstream,
        run_id=run_id,
        run_conf=run_conf,
        inputs=inputs,
        keep_task_state=keep_task_state,
    )
    connections_path = resolve_resource_file(connections_file, "connections")
    variables_path = resolve_resource_file(variables_file, "variables")
    if importlib.util.find_spec(CHILD_MODULE) is None:
        raise LocalRunConfigError(
            "Running a Dag locally needs apache-airflow-core installed in this environment"
        )

    root = find_project_root(source_path)

    # A try left running by a second Ctrl-C can still write to a home in here while it is being removed.
    with tempfile.TemporaryDirectory(prefix=LAUNCHER_DIRECTORY_PREFIX, ignore_cleanup_errors=True) as tmp:
        try:
            if keep_history:
                home = prepare_project_home(root)
            else:
                home = Path(tmp, "home")
                home.mkdir()
            env = build_child_environment(
                os.environ,
                home=home,
                root=root,
                connections_file=connections_path,
                variables_file=variables_path,
            )
        except OSError as error:
            raise LocalRunConfigError(f"Cannot prepare the local run in {root}: {error}") from error
        request_path = Path(tmp, "request.json")
        result_path = Path(tmp, "result.pickle")
        request_path.write_text(
            json.dumps(
                {
                    "version": PROTOCOL_VERSION,
                    "source": str(source_path),
                    "dag_id": dag_id,
                    "run_conf": run_conf,
                    **selection,
                    "triggered_by": triggered_by,
                    "debug": debug,
                    "keep_history": keep_history,
                    "retries": retries,
                    "result_path": str(result_path),
                    "started_at": started_at,
                    # So that the run's process can tell when this one is gone and stop what it started.
                    "parent_pid": os.getpid(),
                    # So that the run's process can say when the debugger does not follow it.
                    "ide_debugger": is_ide_debugger_attached(),
                }
            )
        )
        process = subprocess.Popen([sys.executable, "-m", CHILD_MODULE, str(request_path)], env=env)
        return_code = wait_for_child(process)
        payload = pickle.loads(result_path.read_bytes()) if result_path.exists() else None
    return build_result(payload, return_code, home if keep_history else None, source_path)


def resolve_resource_file(path: str | os.PathLike[str] | None, resource: str) -> Path | None:
    """Return the absolute path of a connections or variables file given for the run; a missing one is refused."""
    if not path:
        return None
    try:
        return Path(path).resolve(strict=True)
    except FileNotFoundError:
        raise LocalRunUsageError(f"The {resource} file {path} does not exist") from None


def build_task_selection(
    task_ids: Sequence[str | tuple[str, int]] | None,
    task_group_ids: Sequence[str] | None,
    *,
    include_upstream: bool,
    include_downstream: bool,
    run_id: str | None,
    run_conf: dict[str, Any] | None,
    inputs: Mapping[str, Any] | None = None,
    keep_task_state: bool = False,
) -> dict[str, Any]:
    """Check a selection of tasks to rerun, and return it as the run's request carries it."""
    if inputs is not None and (
        not isinstance(inputs, Mapping) or not all(isinstance(task_id, str) for task_id in inputs)
    ):
        raise TypeError("inputs takes a dict of task IDs to their outputs, e.g. inputs={'double': [2, 4]}")
    if isinstance(task_ids, str) or isinstance(task_group_ids, str):
        raise TypeError("task_ids and task_group_ids take a list, e.g. task_ids=['total']")
    markers: list[str | list[str | int]] = []
    for marker in task_ids or ():
        if isinstance(marker, str):
            markers.append(marker)
        elif (
            isinstance(marker, tuple)
            and len(marker) == 2
            and isinstance(marker[0], str)
            and isinstance(marker[1], int)
            and not isinstance(marker[1], bool)
        ):
            markers.append([marker[0], marker[1]])
        else:
            raise TypeError(f"A task ID or a (task_id, map_index) tuple is expected, not {marker!r}")
    group_ids = list(task_group_ids or ())
    if not markers and not group_ids:
        if include_upstream or include_downstream or run_id is not None or inputs:
            raise ValueError(
                "include_upstream, include_downstream, run_id and inputs apply to selected tasks; "
                "pass task_ids or task_group_ids"
            )
        if keep_task_state:
            raise LocalRunUsageError(
                "keep_task_state keeps the task state of rerun tasks, and a run of the whole Dag is a new run, "
                "which has none; pass task_ids or task_group_ids"
            )
        return {}
    if run_conf is not None and run_id is not None:
        raise ValueError(
            f"Run {run_id} keeps the conf it ran with; leave out run_id to run the tasks in a new run "
            "with this conf"
        )
    if inputs and run_id is not None:
        raise ValueError("inputs run the selected tasks in a new run; leave out run_id")
    if inputs and include_upstream:
        raise ValueError(
            "inputs stand in for the upstream tasks' outputs, so those tasks do not run; "
            "leave out include_upstream"
        )
    if keep_task_state and run_conf is not None:
        raise LocalRunUsageError(
            "run_conf runs the selected tasks in a new run, which has no task state to keep; "
            "leave out keep_task_state"
        )
    if keep_task_state and inputs:
        raise LocalRunUsageError(
            "inputs run the selected tasks in a new run, which has no task state to keep; "
            "leave out keep_task_state"
        )
    return {
        "task_ids": markers,
        "task_group_ids": group_ids,
        "include_upstream": include_upstream,
        "include_downstream": include_downstream,
        "run_id": run_id,
        "inputs": serialize_inputs(inputs) if inputs else None,
        "keep_task_state": keep_task_state,
    }


def serialize_inputs(inputs: Mapping[str, Any]) -> dict[str, Any]:
    """Serialize each input as a task's return value is for XCom, so the run stores it as such."""
    # Imported only for inputs: every Dag file imports this module.
    from airflow.sdk.serde import serialize

    serialized = {}
    for task_id, value in inputs.items():
        try:
            serialized[task_id] = serialize(value)
        except (AttributeError, RecursionError, TypeError) as e:
            raise TypeError(f"The input for {task_id} cannot be stored as an XCom: {e}") from None
    return serialized


def wait_for_child(process: subprocess.Popen) -> int:
    """
    Wait for the child, letting it record a cancelled run when interrupted.

    A terminal Ctrl-C reaches the child too, because both share the foreground process group; that keeps
    ``breakpoint()`` in task code usable. The forwarded SIGINT covers an interrupt sent to this process
    only, as ``kill`` and a CI cancel send SIGTERM and a closing terminal sends SIGHUP: both are taken as an
    interrupt. The child ignores repeats while it cleans up. A second interrupt kills the child and what it
    started.
    """
    with interrupt_on_termination():
        try:
            return process.wait()
        except KeyboardInterrupt:
            pass
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=INTERRUPT_GRACE_SECONDS)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            kill_process_tree(process)
    raise KeyboardInterrupt


@contextlib.contextmanager
def interrupt_on_termination() -> Iterator[None]:
    """Take SIGTERM and SIGHUP as Ctrl-C, unless the caller ignores them or this is not the main thread."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def interrupt(signum: int, frame: FrameType | None) -> NoReturn:
        raise KeyboardInterrupt

    previous = {}
    for signum in (signal.SIGTERM, signal.SIGHUP):
        # ``nohup`` ignores SIGHUP so that a command outlives its terminal.
        if (handler := signal.getsignal(signum)) is not signal.SIG_IGN and handler is not None:
            previous[signum] = signal.signal(signum, interrupt)
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def kill_process_tree(process: subprocess.Popen) -> None:
    """Kill the child and what it started: each task try runs in a process group of its own."""
    # Imported only here: every Dag file imports this module.
    import psutil

    try:
        descendants = psutil.Process(process.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        descendants = []
    process.kill()
    process.wait()
    for descendant in descendants:
        with contextlib.suppress(psutil.NoSuchProcess):
            descendant.kill()


def build_result(
    payload: dict[str, Any] | None, return_code: int, home: Path | None, source: Path
) -> DagRunResult:
    if payload is None:
        raise LocalRunError(
            f"The local run process exited with code {return_code} without reporting a result"
        )
    if payload.get("version") != PROTOCOL_VERSION:
        raise LocalRunConfigError(f"Unsupported local run result version {payload.get('version')!r}")
    if payload.get("error"):
        error = _SETUP_ERRORS.get(payload.get("error_kind", ""), LocalRunError)
        raise error(payload["error"])
    if payload.get("cancelled"):
        raise KeyboardInterrupt
    outputs: dict[tuple[str, TaskIndex, str], Any] = {}
    output_errors = dict(payload["output_errors"])
    for key, data in payload["outputs"].items():
        try:
            outputs[key] = _OutputUnpickler(data, dag_module=payload["dag_module"], source=source).load()
        except Exception as e:
            output_errors[key] = f"{type(e).__name__}: {e}"
    result = DagRunResult(
        dag_id=payload["dag_id"],
        run_id=payload["run_id"],
        state=payload["state"],
        task_states=payload["task_states"],
        project_home=home,
        outputs=outputs,
        output_reprs=payload["output_reprs"],
        output_errors=output_errors,
        failures=payload.get("failures", {}),
        ran=payload["ran"],
    )
    if not result.succeeded:
        raise DagExecutionError(result)
    return result


class _OutputUnpickler(pickle.Unpickler):
    """
    Load an output pickled by the run's process.

    That process imported the Dag file under a generated module name, as Airflow does; classes defined in
    the file are looked up in this process's module for the same file instead, e.g. ``__main__``.
    """

    def __init__(self, data: bytes, *, dag_module: str | None, source: Path) -> None:
        super().__init__(io.BytesIO(data))
        self._dag_module = dag_module
        self._source = source

    def find_class(self, module: str, name: str) -> Any:
        if module == self._dag_module:
            local = find_loaded_module(self._source)
            if local is None:
                raise LocalRunError(
                    f"{name} is defined in {self._source.name}, which this process has not imported"
                )
            module = local
        return super().find_class(module, name)


def allow_classes_defined_in(module_name: str) -> None:
    """
    Let outputs load as instances of the classes the Dag file defines.

    A deployed task reads such an output only if ``allowed_deserialization_classes`` lists its class. The
    run is over, so this changes only what the caller gets back, not how the tasks ran.
    """
    from airflow.sdk.serde import allow_class

    for value in vars(sys.modules[module_name]).values():
        if isinstance(value, type) and value.__module__ == module_name:
            with contextlib.suppress(ValueError):
                allow_class(value)


def find_loaded_module(source: Path) -> str | None:
    """Return the name of the module this process imported from ``source``, if any."""
    for name, module in list(sys.modules.items()):
        file = getattr(module, "__file__", None)
        if file and os.path.basename(file) == source.name and Path(file).resolve() == source:
            return name
    return None


def find_dag_source(dag: object, fileloc: str) -> str:
    """
    Return the file a run imports to find ``dag``: where it was constructed, unless the script that runs binds it.

    A Dag built by a factory function in another module has that module as its ``fileloc``, and the module does
    not hold the Dag. The script that binds it at module level is the file that defines it, as Airflow's file
    discovery sees it.
    """
    script_file = getattr(sys.modules.get("__main__"), "__file__", None)
    if (
        not script_file
        or is_same_file(script_file, fileloc)
        or not binds_object(sys.modules["__main__"], dag)
    ):
        return fileloc
    constructed_in = next(
        (
            module
            for module in list(sys.modules.values())
            if isinstance(module, ModuleType) and is_same_file(module.__dict__.get("__file__"), fileloc)
        ),
        None,
    )
    if constructed_in is not None and binds_object(constructed_in, dag):
        return fileloc
    return script_file


def is_same_file(first: str | None, second: str | None) -> bool:
    return bool(first and second and Path(first).resolve() == Path(second).resolve())


def binds_object(module: ModuleType, value: object) -> bool:
    return any(bound is value for bound in list(module.__dict__.values()))


def is_unguarded_module_level_call(source: str | os.PathLike[str], caller: FrameType) -> bool:
    """
    Whether ``caller`` is ``source``'s module-level code calling in a statement that also runs on import.

    The run's process imports ``source``, so such a call would only be refused there, after that process
    started. Only a top-level simple statement without a condition is certain to run on import; any other
    call is left to the check made while importing.
    """
    code = caller.f_code
    path = Path(source).resolve()
    if code.co_name != "<module>" or Path(code.co_filename).resolve() != path:
        return False
    try:
        module = ast.parse(path.read_bytes(), filename=str(path))
    except (OSError, SyntaxError, ValueError):
        return False
    line = caller.f_lineno
    statement = next((s for s in module.body if s.lineno <= line <= (s.end_lineno or s.lineno)), None)
    if not isinstance(statement, (ast.Expr, ast.Assign, ast.AnnAssign, ast.AugAssign)):
        return False
    return not any(
        isinstance(node, (ast.IfExp, ast.BoolOp)) or (isinstance(node, ast.Name) and node.id == "__name__")
        for node in ast.walk(statement)
    )


def is_dropped_call_under_main_guard(caller: FrameType) -> bool:
    """
    Whether ``caller`` is a script's ``if __name__ == "__main__":`` block calling in a bare statement.

    A script drops a call's result like that only when it expects the call to do the work itself.
    """
    if caller.f_globals.get("__name__") != "__main__":
        return False
    code = caller.f_code
    # One position per two-byte code unit; the frame's last instruction is the call being made.
    position = list(code.co_positions())[caller.f_lasti // 2]
    if position[0] is None:
        return False
    try:
        module = ast.parse(Path(code.co_filename).read_bytes(), filename=code.co_filename)
    except (OSError, SyntaxError, ValueError):
        return False
    guards = [node for node in module.body if isinstance(node, ast.If) and _is_main_guard(node.test)]
    return any(
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Call)
        and (node.value.lineno, node.value.end_lineno, node.value.col_offset, node.value.end_col_offset)
        == position
        for guard in guards
        for node in ast.walk(guard)
    )


def _is_main_guard(test: ast.expr) -> bool:
    if not isinstance(test, ast.Compare) or len(test.comparators) != 1:
        return False
    sides = (test.left, test.comparators[0])
    return any(isinstance(side, ast.Name) and side.id == "__name__" for side in sides) and any(
        isinstance(side, ast.Constant) and side.value == "__main__" for side in sides
    )


def is_ide_debugger_attached() -> bool:
    """
    Whether a pydevd-based debugger, such as VS Code's debugpy or PyCharm's debugger, is attached to this process.

    Such a debugger talks to the IDE over a socket and follows subprocesses, so it can stop in a task try that
    runs in a process of its own. ``pdb`` and coverage tools are not one.
    """
    monitoring = getattr(sys, "monitoring", None)
    # pydevd registers itself as a sys.monitoring tool on Python 3.12+, and traces with sys.settrace before.
    if monitoring is not None and monitoring.get_tool(monitoring.DEBUGGER_ID) == "pydevd":
        return True
    tracer = sys.gettrace()
    if tracer is None:
        return False
    module = getattr(tracer, "__module__", None) or type(tracer).__module__
    return "pydevd" in module


def is_debugged_local_try() -> bool:
    """Whether this process runs a local run's task try under an IDE's debugger, which can pause it for any time."""
    return os.environ.get(LOCAL_RUN_ENV) == "1" and is_ide_debugger_attached()


def refuse_breakpoint(*args: Any, **kwargs: Any) -> NoReturn:
    """
    Stand in for ``breakpoint()`` in a task try that runs in a process of its own, without an IDE's debugger.

    That process does not read the terminal, so a terminal debugger such as ``pdb`` could never take input.
    """
    raise RuntimeError(
        "breakpoint() in a task needs a debugger that can reach it: run the Dag under your IDE's debugger, "
        "or with .run(debug=True) or airflow run --debug to use pdb in the terminal."
    )
