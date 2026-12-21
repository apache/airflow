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
"""Supervise and run Tasks in a subprocess."""

from __future__ import annotations

import atexit
import contextlib
import functools
import importlib.util
import io
import logging
import math
import os
import pkgutil
import selectors
import signal
import sys
import threading
import time
import weakref
from collections import deque
from collections.abc import Callable, Generator
from contextlib import aclosing, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from enum import Enum, auto
from http import HTTPStatus
from socket import socket, socketpair
from typing import (
    TYPE_CHECKING,
    Any,
    BinaryIO,
    ClassVar,
    NoReturn,
    Protocol,
    TextIO,
    TypeAlias,
    TypeVar,
    cast,
)
from urllib.parse import urlparse
from uuid import UUID

import attrs
import httpx2
import msgspec
import psutil
import structlog
from pydantic import BaseModel, TypeAdapter

from airflow.sdk._shared.logging.structlog import reconfigure_logger
from airflow.sdk._shared.secrets_masker import redact
from airflow.sdk.api.client import Client, ServerResponseError
from airflow.sdk.api.datamodels._generated import (
    API_VERSION,
    AssetResponse,
    ConnectionResponse,
    LoopDecisionPayload,
    TaskInstance,
    TaskInstanceState,
    TerminalStateNonSuccess,
)
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import ErrorType, TaskDeferralTimeout
from airflow.sdk.execution_time import comms
from airflow.sdk.execution_time.comms import (
    AssetEventsResult,
    AssetResult,
    AssetStateStoreResult,
    AwaitInputTask,
    ClearAssetStateStoreByName,
    ClearAssetStateStoreByUri,
    ClearTaskStateStore,
    ConnectionResult,
    CreateHITLDetailPayload,
    DagResult,
    DagRunResult,
    DeferTask,
    DeleteAssetStateStoreByName,
    DeleteAssetStateStoreByUri,
    DeleteTaskStateStore,
    DeleteVariable,
    DeleteXCom,
    ErrorResponse,
    GetAssetByName,
    GetAssetByUri,
    GetAssetEventByAsset,
    GetAssetEventByAssetAlias,
    GetAssetsByAlias,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetConnection,
    GetDag,
    GetDagRun,
    GetDagRunState,
    GetDRCount,
    GetHITLDetailResponse,
    GetPreviousDagRun,
    GetPreviousTI,
    GetPrevSuccessfulDagRun,
    GetTaskBreadcrumbs,
    GetTaskRescheduleStartDate,
    GetTaskStates,
    GetTaskStateStore,
    GetTICount,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    HITLDetailRequestResult,
    InactiveAssetsResult,
    MaskSecret,
    OKResponse,
    PutVariable,
    RescheduleTask,
    ResendLoggingFD,
    RetryTask,
    SentFDs,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetExecutionTimeout,
    SetRenderedFields,
    SetRenderedMapIndex,
    SetTaskStateStore,
    SetXCom,
    SkipDownstreamTasks,
    StartupDetails,
    SucceedTask,
    TaskBreadcrumbsResult,
    TaskState,
    TaskStateStoreResult,
    ToSupervisor,
    TriggerDagRun,
    UpdateDagRunNote,
    ValidateInletsAndOutlets,
    _RequestFrame,
    _ResponseFrame,
)
from airflow.sdk.execution_time.coordinator import TaskLaunchError, get_coordinator_manager
from airflow.sdk.execution_time.request_handlers import (
    handle_delete_variable,
    handle_delete_xcom,
    handle_get_connection,
    handle_get_dag_run_state,
    handle_get_dr_count,
    handle_get_hitl_detail_response,
    handle_get_prev_successful_dag_run,
    handle_get_previous_dag_run,
    handle_get_previous_ti,
    handle_get_task_states,
    handle_get_ti_count,
    handle_get_variable,
    handle_get_variable_keys,
    handle_get_xcom,
    handle_get_xcom_count,
    handle_get_xcom_sequence_item,
    handle_get_xcom_sequence_slice,
    handle_mask_secret,
    handle_put_variable,
    handle_set_xcom,
    handle_update_dag_run_note,
)
from airflow.sdk.execution_time.schema import get_schema_version_migrator, resolve_body_class
from airflow.sdk.log import _supervisor_comms

try:
    from socket import send_fds
except ImportError:
    send_fds = None  # type: ignore[assignment]

from opentelemetry import context as otel_context, trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_trace_propagator = TraceContextTextMapPropagator()

if TYPE_CHECKING:
    from contextlib import AbstractContextManager
    from typing import Self

    from structlog.typing import FilteringBoundLogger, WrappedLogger

    from airflow.executors.workloads import BundleInfo
    from airflow.sdk.api.datamodels._generated import TIRunContext
    from airflow.sdk.bases.secrets_backend import BaseSecretsBackend
    from airflow.sdk.definitions.connection import Connection
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI


class ResponseSent(Enum):
    ALREADY_SENT = auto()


_RequestProcess = TypeVar("_RequestProcess")
_RequestMessage = TypeVar("_RequestMessage", bound=BaseModel)
RequestResult: TypeAlias = tuple[BaseModel | None, dict[str, bool]]
RequestHandler: TypeAlias = Callable[
    [_RequestProcess, BaseModel, "FilteringBoundLogger", int], RequestResult | ResponseSent
]


class _ClientSubprocess(Protocol):
    @property
    def client(self) -> Client: ...

    @property
    def id(self) -> UUID: ...


def _register_request_handler(
    message_type: type[_RequestMessage],
    handler: Callable[
        [_RequestProcess, _RequestMessage, FilteringBoundLogger, int], RequestResult | ResponseSent
    ],
) -> tuple[type[BaseModel], RequestHandler[_RequestProcess]]:
    def dispatch(
        process: _RequestProcess, msg: BaseModel, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        # Registration checks the message/handler pair before the heterogeneous registry erases its type.
        return handler(process, cast("_RequestMessage", msg), log, req_id)

    return message_type, dispatch


def register_request_method(
    message_type: type[_RequestMessage],
    method: Callable[
        [_RequestProcess, _RequestMessage, FilteringBoundLogger, int], RequestResult | ResponseSent
    ],
) -> tuple[type[BaseModel], RequestHandler[_RequestProcess]]:
    def dispatch(
        process: _RequestProcess, msg: _RequestMessage, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        bound_method = cast(
            "Callable[[_RequestMessage, FilteringBoundLogger, int], RequestResult | ResponseSent]",
            getattr(process, method.__name__),
        )
        return bound_method(msg, log, req_id)

    return _register_request_handler(message_type, dispatch)


def _register_client_handler(
    message_type: type[_RequestMessage],
    handler: Callable[[Client, _RequestMessage], RequestResult],
) -> tuple[type[BaseModel], RequestHandler[_ClientSubprocess]]:
    def dispatch(
        process: _ClientSubprocess, msg: _RequestMessage, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        return handler(process.client, msg)

    return _register_request_handler(message_type, dispatch)


def _handle_previous_successful_dag_run_request(
    process: _ClientSubprocess, msg: GetPrevSuccessfulDagRun, log: FilteringBoundLogger, req_id: int
) -> RequestResult:
    return handle_get_prev_successful_dag_run(process.client, process.id)


def _handle_mask_secret_request(
    process: object, msg: MaskSecret, log: FilteringBoundLogger, req_id: int
) -> RequestResult:
    handle_mask_secret(msg)
    return None, {}


__all__ = [
    "ActivitySubprocess",
    "RequestHandler",
    "RequestResult",
    "ResponseSent",
    "WatchedSubprocess",
    "register_request_method",
    "supervise",
    "supervise_task",
]

log: FilteringBoundLogger = structlog.get_logger(logger_name="supervisor")

HEARTBEAT_TIMEOUT: int = conf.getint("scheduler", "task_instance_heartbeat_timeout")
# Don't heartbeat more often than this
MIN_HEARTBEAT_INTERVAL: int = conf.getint("workers", "min_heartbeat_interval")
MAX_FAILED_HEARTBEATS: int = conf.getint("workers", "max_failed_heartbeats")

SOCKET_CLEANUP_TIMEOUT: float = conf.getfloat("workers", "socket_cleanup_timeout")

# Maximum possible time (in seconds) that task will have for execution of auxiliary processes
# like listeners after task is complete.
TASK_OVERTIME_THRESHOLD: float = conf.getfloat("core", "task_success_overtime")

# How long a task process gets to clean up when the supervisor stops it: after the server says it should no
# longer run, SIGTERM to SIGKILL; after execution_timeout elapses, both before SIGTERM and before SIGKILL.
KILLED_TASK_CLEANUP_TIME: float = conf.getfloat("core", "killed_task_cleanup_time")

SERVER_TERMINATED = TerminalStateNonSuccess.SERVER_TERMINATED.value

# These are the task instance states that require some additional information to transition into.
# "Directly" here means that the PATCH API calls to transition into these states are
# made from _handle_request() itself and don't have to come all the way to wait().
STATES_SENT_DIRECTLY: frozenset[TaskInstanceState | str] = frozenset(
    {
        TaskInstanceState.DEFERRED,
        TaskInstanceState.AWAITING_INPUT,
        TaskInstanceState.UP_FOR_RESCHEDULE,
        TaskInstanceState.UP_FOR_RETRY,
        TaskInstanceState.SUCCESS,
    }
)

# Setting a fair buffer size here to handle most message sizes. Intention is to enforce a buffer size
# that is big enough to handle small to medium messages while not enforcing hard latency issues
BUFFER_SIZE = 4096

SIGSEGV_MESSAGE = """
******************************************* Received SIGSEGV *******************************************
SIGSEGV (Segmentation Violation) signal indicates Segmentation Fault error which refers to
an attempt by a program/library to write or read outside its allocated memory.

In Python environment usually this signal refers to libraries which use low level C API.
Make sure that you use right libraries/Docker Images
for your architecture (Intel/ARM) and/or Operational System (Linux/macOS).

Suggested way to debug
======================
  - Set environment variable 'PYTHONFAULTHANDLER' to 'true'.
  - Start airflow services.
  - Restart failed airflow task.
  - Check 'scheduler' and 'worker' services logs for additional traceback
    which might contain information about module/library where actual error happen.

Known Issues
============

Note: Only Linux-based distros supported as "Production" execution environment for Airflow.

macOS
-----
 Apple's Objective-C runtime and system frameworks (Security.framework,
 CoreFoundation, libdispatch) are not safe to use after fork() without exec().
 Airflow's task supervisor uses fork+exec on macOS to avoid this, but other
 code paths (DAG processor, triggerer) still use bare fork.  If you see
 crashes mentioning "+[NSNumber initialize]" or "_scproxy", the most likely
 cause is a bare fork touching Apple frameworks.

 Common triggers: socket.getaddrinfo (DNS resolver), urllib proxy lookup,
 SSL context initialization via Security.framework.

 See: https://github.com/python/cpython/issues/105912
      https://github.com/python/cpython/issues/58037
********************************************************************************************************"""


def _subprocess_main():
    from airflow.sdk.execution_time.task_runner import main

    main()


def _import_task_runner_before_fork() -> None:
    """
    Import the task runner so that a child forked from this process inherits it.

    Task and callback processes both import it, so importing it once here saves every forked child
    from importing it again. It is not imported at module level because secrets lookups outside a
    task import this module, and they must not load the task runtime.
    """
    # If it fails to import, the child imports it again and reports the error in its own log.
    with suppress(ImportError):
        import airflow.sdk.execution_time.task_runner  # noqa: F401


def _reset_signals():
    # Uninstall the rich etc. exception handler
    sys.excepthook = sys.__excepthook__
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    signal.signal(signal.SIGUSR2, signal.SIG_DFL)


def _configure_logs_over_json_channel(log_fd: int):
    # A channel that the task can send JSON-formatted logs over.
    #
    # JSON logs sent this way will be handled nicely
    from airflow.sdk.log import configure_logging, reset_logging

    log_io = os.fdopen(log_fd, "wb", buffering=0)
    reset_logging()
    configure_logging(json_output=True, output=log_io, sending_to_supervisor=True)


def _reopen_std_io_handles(child_stdin, child_stdout, child_stderr):
    # Ensure that sys.stdout et al (and the underlying filehandles for C libraries etc) are connected to the
    # pipes from the supervisor
    for handle_name, fd, sock, mode in (
        # Yes, we want to re-open stdin in write mode! This is cause it is a bi-directional socket, so we can
        # read and write to it.
        ("stdin", 0, child_stdin, "w"),
        ("stdout", 1, child_stdout, "w"),
        ("stderr", 2, child_stderr, "w"),
    ):
        os.dup2(sock.fileno(), fd)
        del sock

        # We open the socket/fd as binary, and then pass it to a TextIOWrapper so that it looks more like a
        # normal sys.stdout etc.
        binary = os.fdopen(fd, mode + "b")
        handle = io.TextIOWrapper(binary, line_buffering=True)
        setattr(sys, handle_name, handle)


def _get_last_chance_stderr() -> TextIO:
    stream = sys.__stderr__ or sys.stderr

    try:
        # We want to open another copy of the underlying filedescriptor if we can, to ensure it stays open!
        return os.fdopen(os.dup(stream.fileno()), "w", buffering=1)
    except Exception:
        # If that didn't work, do the best we can
        return stream


class BlockedDBSession:
    """:meta private:"""  # noqa: D400

    def __init__(self):
        raise RuntimeError("Direct database access via the ORM is not allowed in Airflow 3.0")

    def remove(*args, **kwargs):
        pass

    def get_bind(
        self,
        mapper=None,
        clause=None,
        bind=None,
        _sa_skip_events=None,
        _sa_skip_for_implicit_returning=False,
    ):
        pass


def block_orm_access():
    """
    Disable direct DB access as best as possible from task code.

    While we still don't have 100% code separation between TaskSDK and "core" Airflow, it is still possible to
    import the models and use them. This does what it can to disable that if it is not blocked at the network
    level
    """
    # A fake URL schema that might give users some clue what's going on. Hopefully
    conn = "airflow-db-not-allowed:///"
    if "airflow.settings" in sys.modules:
        from airflow import settings

        # This one needs to be from core, because we are checking if settings is loaded to disallow ORM
        # If settings is loaded, airflow.configuration will be too
        from airflow.configuration import conf

        to_block = frozenset(("engine", "async_engine", "Session", "AsyncSession", "NonScopedSession"))
        for attr in to_block:
            if hasattr(settings, attr):
                delattr(settings, attr)

        def configure_orm(*args, **kwargs):
            raise RuntimeError("Database access is disabled from Dags and Triggers")

        settings.configure_orm = configure_orm
        settings.Session = BlockedDBSession
        if conf.has_section("database"):
            conf.set("database", "sql_alchemy_conn", conn)
            conf.set("database", "sql_alchemy_conn_cmd", "/bin/false")
            conf.set("database", "sql_alchemy_conn_secret", "db-access-blocked")

        # This only gets called when the module does not already have an attribute, and for these values
        # lets give a custom error message
        def __getattr__(name: str):
            if name in to_block:
                raise AttributeError("Access to the Airflow Metadatabase from dags is not allowed!")
            raise AttributeError(f"module {settings.__name__!r} has no attribute {name!r}")

        settings.__getattr__ = __getattr__

        settings.SQL_ALCHEMY_CONN = conn
        settings.SQL_ALCHEMY_CONN_ASYNC = conn

    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = conn
    os.environ["AIRFLOW__CORE__SQL_ALCHEMY_CONN"] = conn


# From <linux/prctl.h>
_PR_SET_DUMPABLE = 4
_PR_GET_DUMPABLE = 3


def _make_process_nondumpable() -> None:
    """Mark the current process as non-dumpable to prevent same-UID memory access."""
    if sys.platform != "linux":
        return
    try:
        import ctypes

        # CDLL(None) is dlopen(NULL) — a handle to the current process, which always
        # includes libc symbols since CPython is linked against it.
        libc = ctypes.CDLL(None, use_errno=True)
        rc = libc.prctl(_PR_SET_DUMPABLE, 0, 0, 0, 0)
        if rc != 0:
            log.warning("Failed to set PR_SET_DUMPABLE=0", errno=ctypes.get_errno())
    except Exception:
        log.warning("Unable to set PR_SET_DUMPABLE=0", exc_info=True)


def _fork_main(
    requests: socket,
    child_stdout: socket,
    child_stderr: socket,
    log_fd: int,
    target: Callable[[], None],
) -> NoReturn:
    """
    "Entrypoint" of the child process.

    Ultimately this process will be running the user's code in the operators ``execute()`` function.

    The responsibility of this function is to:

    - Reset any signals handlers we inherited from the parent process (so they don't fire twice - once in
      parent, and once in child)
    - Set up the out/err handles to the streams created in the parent (to capture stdout and stderr for
      logging)
    - Configure the loggers in the child (both stdlib logging and Structlog) to send JSON logs back to the
      supervisor for processing/output.
    - Catch un-handled exceptions and attempt to show _something_ in case of error
    - Finally, run the actual task runner code (``target`` argument, defaults to ``.task_runner:main`)
    """
    # Store original stderr for last-chance exception handling
    last_chance_stderr = _get_last_chance_stderr()

    _reset_signals()
    if log_fd:
        _configure_logs_over_json_channel(log_fd)
    _reopen_std_io_handles(requests, child_stdout, child_stderr)

    def exit(n: int) -> NoReturn:
        with suppress(ValueError, OSError):
            sys.stdout.flush()
        with suppress(ValueError, OSError):
            sys.stderr.flush()
        with suppress(ValueError, OSError):
            last_chance_stderr.flush()

        # Explicitly close the child-end of our supervisor sockets so
        # the parent sees EOF on "logs" channel.
        with suppress(OSError):
            os.close(log_fd)
        with suppress(OSError):
            os.close(requests.fileno())
        os._exit(n)

    if hasattr(atexit, "_clear"):
        # Since we're in a fork we want to try and clear them. If we can't do it cleanly, then we won't try
        # and run new atexit handlers.
        with suppress(Exception):
            atexit._clear()
            base_exit = exit

            def exit(n: int) -> NoReturn:
                # This will only run any atexit funcs registered after we've forked.
                atexit._run_exitfuncs()
                base_exit(n)

    try:
        block_orm_access()

        target()
        exit(0)
    except SystemExit as e:
        code = 1
        if isinstance(e.code, int):
            code = e.code
        elif e.code:
            print(e.code, file=sys.stderr)
        exit(code)
    except Exception:
        # Last ditch log attempt
        exc, v, tb = sys.exc_info()

        import traceback

        try:
            last_chance_stderr.write("--- Supervised process Last chance exception handler ---\n")
            traceback.print_exception(exc, value=v, tb=tb, file=last_chance_stderr)
            # Exit code 126 and 125 don't have any "special" meaning, they are only meant to serve as an
            # identifier that the task process died in a really odd way.
            exit(126)
        except Exception as e:
            with suppress(Exception):
                print(
                    f"--- Last chance exception handler failed --- {repr(str(e))}\n", file=last_chance_stderr
                )
            exit(125)


_FORK_EXEC_PLATFORMS = {"darwin"}
"""Platforms where we fork+exec instead of bare ``os.fork`` for task execution.

macOS system libraries (Security.framework, CoreFoundation, ``_scproxy``) use
Objective-C, which is not fork-safe.  A bare ``os.fork()`` copies the parent's
ObjC runtime state; if the child then triggers ObjC class initialization
(e.g. via ``socket.getaddrinfo`` -> system DNS resolver -> proxy lookup), the
runtime detects the corrupted state and crashes with SIGABRT.

Starting a fresh interpreter via ``os.posix_spawn`` gives it clean ObjC state --
and, unlike ``fork()`` followed by ``execv()``, never runs
``os.register_at_fork()``/``pthread_atfork()`` handlers at all.  The socketpairs
are remapped onto fixed FDs the spawned child reconstructs, via ``posix_spawn``'s
own ``file_actions`` (``POSIX_SPAWN_DUP2``): 0 (requests/stdin), 1 (stdout),
2 (stderr), 3 (structured logs) -- no separate ``set_inheritable`` call is
needed, since the remapping runs as part of the spawn itself.

Task execution (``ActivitySubprocess``), the DAG processor
(``DagFileProcessorProcess``) and the triggerer (``TriggerRunnerSupervisor``)
all opt in -- each runs a different child entry point, named by ``module:qualname``
in the ``_AIRFLOW_CHILD_TARGET`` env var and rehydrated by :func:`_child_exec_main`.

See: https://github.com/python/cpython/issues/105912
     https://github.com/apache/airflow/discussions/24463
     https://github.com/apache/airflow/issues/65691
"""


def _should_use_exec() -> bool:
    """Whether forked children should ``exec`` a fresh interpreter on this platform."""
    return sys.platform in _FORK_EXEC_PLATFORMS


def task_process_uses_exec() -> bool:
    """
    Whether the task process should ``exec`` a fresh interpreter after the fork.

    Forced where bare fork is unsafe (macOS); elsewhere a deployment opts in with
    ``[core] execute_tasks_new_python_interpreter``. exec replaces the child's address
    space, so it cannot inherit a lock a supervisor thread held at fork time (e.g.
    OpenSSL's, which otherwise hangs the task at its first TLS call; #71707). Only the
    task process reads the option -- it has always described task execution -- so the Dag
    processor (one child per file per parse loop) and the triggerer keep the platform gate.
    """
    return _should_use_exec() or conf.getboolean(
        "core", "execute_tasks_new_python_interpreter", fallback=False
    )


def _resolve_child_target(dotted: str) -> Callable[[], None]:
    """
    Resolve a ``module:qualname`` string to the callable the exec'd child runs.

    Empty input falls back to :func:`_subprocess_main` (task execution).  The
    qualname may name a nested attribute (e.g. ``ClassName.classmethod``) so
    classmethod entry points like ``TriggerRunnerSupervisor.run_in_process``
    rehydrate correctly across ``execv``.
    """
    if not dotted:
        return _subprocess_main
    return pkgutil.resolve_name(dotted)


# Runs in the exec'd child before anything else. execve reset PR_SET_DUMPABLE (4 in
# <linux/prctl.h>); restore it before the Airflow import so the window in which a same-UID
# sibling can open /proc/<pid>/mem or ptrace-attach is interpreter start only (a descriptor
# or attach taken in that window survives a later prctl -- the kernel checks once, at open).
# _child_exec_main() repeats the call as the logged fallback.
_CHILD_EXEC_PRELUDE = """\
import sys
if sys.platform == "linux":
    try:
        import ctypes

        ctypes.CDLL(None, use_errno=True).prctl(4, 0, 0, 0, 0)
    except Exception:
        pass
"""
_CHILD_EXEC_BOOTSTRAP = _CHILD_EXEC_PRELUDE + (
    "from airflow.sdk.execution_time.supervisor import _child_exec_main\n_child_exec_main()\n"
)


def _child_exec_main():
    """
    Entry point for the child process when using ``os.posix_spawn``.

    FDs 0/1/2/3 are the requests/stdout/stderr/log sockets ``posix_spawn``'s own
    ``file_actions`` (``POSIX_SPAWN_DUP2``) remapped there as part of the spawn.
    The target to run is named in ``_AIRFLOW_CHILD_TARGET`` (``module:qualname``);
    it is rehydrated and handed to :func:`_fork_main`, which sets up the structured
    log channel from FD 3 exactly as the bare-fork path does.
    """
    # The bootstrap already restored PR_SET_DUMPABLE before importing Airflow; this is the
    # logged fallback (posix_spawn's own exec had reset what supervise_task() set beforehand).
    _make_process_nondumpable()
    # FDs 0, 1, 2 were remapped onto the socketpairs by posix_spawn's file_actions.
    child_requests = socket(fileno=0)
    child_stdout = socket(fileno=1)
    child_stderr = socket(fileno=2)

    target = _resolve_child_target(os.environ.pop("_AIRFLOW_CHILD_TARGET", ""))

    # _fork_main always exits via os._exit(), so the socket objects above are
    # never GC'd (which would close their underlying FDs). This is safe but
    # depends on that invariant -- do not refactor _fork_main to return.
    #
    # FD 3 is the inherited structured-log socket; _fork_main configures logging
    # over it just as it would with the FD inherited across a bare fork.
    _fork_main(child_requests, child_stdout, child_stderr, 3, target)


class NeverRaised(Exception):
    """
    An exception type that's never raised.

    This is used in :class:`_ProcessTracker` as a stand-in when an exception is
    not supposed to be raised by an implementation.

    :meta private:
    """


class ProcessTracker:
    """
    Common interface to track a process.

    This protocol works for both :class:`psutil.Process` (used by the forking
    model) and :class:`subprocess.Popen` (used by the subprocess model). A
    custom class may also be implemented if needed in the future.

    :meta private:
    """

    ProcessNotFound: type[Exception]
    TimeoutExpired: type[Exception]

    @property
    def pid(self) -> int:
        raise NotImplementedError

    def send_signal(self, s: signal.Signals) -> None:
        raise NotImplementedError

    def wait(self, timeout: float | None) -> int:
        raise NotImplementedError


class PsutilTracker(ProcessTracker):
    """
    Process tracker backed by :class:`psutil.Process`.

    :meta private:
    """

    ProcessNotFound = psutil.NoSuchProcess
    TimeoutExpired = psutil.TimeoutExpired

    def __init__(self, impl: psutil.Process) -> None:
        self._impl = impl

    @property
    def pid(self) -> int:
        return self._impl.pid

    def send_signal(self, s: signal.Signals) -> None:
        self._impl.send_signal(s)

    def wait(self, timeout: float | None) -> int:
        return self._impl.wait(timeout)


class ChildLauncher(Protocol):
    """
    Starts a supervised child somewhere other than in a fork of this process, e.g. in a fork server.

    The child runs ``_fork_main`` with copies of these sockets and ``target``, which must be importable by name.
    The caller closes its own copies once this returns.

    :meta private:
    """

    def launch(
        self,
        target: Callable[[], None],
        requests: socket,
        stdout: socket,
        stderr: socket,
        logs: socket,
        *,
        new_process_group: bool,
    ) -> ProcessTracker: ...


def signal_process_tree(pid: int, sig: signal.Signals, *, fallback: Callable[[signal.Signals], None]) -> None:
    """
    Deliver ``sig`` to *pid*'s process group, so every process it spawned is reached too.

    Calls *fallback* instead when the group cannot be resolved or signalled, and -- critically --
    when *pid* is still in the caller's own process group, because ``killpg`` on our own group
    would signal the caller itself and its siblings.
    """
    try:
        pgid = os.getpgid(pid)
    except (ProcessLookupError, PermissionError):
        pgid = None
    if pgid is not None and pgid != os.getpgid(0):
        try:
            os.killpg(pgid, sig)
            return
        except (ProcessLookupError, PermissionError):
            pass
    fallback(sig)


def _validate_schema_version(instance, _, value) -> str | None:
    if value is None:
        return None
    return get_schema_version_migrator().resolve_version(str(value))


@attrs.define(kw_only=True)
class WatchedSubprocess:
    """
    Base class for managing subprocesses in Airflow's TaskSDK.

    This class handles common functionalities required for subprocess management, such as
    socket handling, process monitoring, and request handling.
    """

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[Any]] | None] = None
    _shared_request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[_ClientSubprocess]]] = dict(
        [
            _register_client_handler(DeleteVariable, handle_delete_variable),
            _register_client_handler(DeleteXCom, handle_delete_xcom),
            _register_client_handler(GetConnection, handle_get_connection),
            _register_client_handler(GetDagRunState, handle_get_dag_run_state),
            _register_client_handler(GetDRCount, handle_get_dr_count),
            _register_client_handler(GetHITLDetailResponse, handle_get_hitl_detail_response),
            _register_client_handler(GetPreviousDagRun, handle_get_previous_dag_run),
            _register_client_handler(GetPreviousTI, handle_get_previous_ti),
            _register_client_handler(GetTaskStates, handle_get_task_states),
            _register_client_handler(GetTICount, handle_get_ti_count),
            _register_client_handler(GetVariable, handle_get_variable),
            _register_client_handler(GetVariableKeys, handle_get_variable_keys),
            _register_client_handler(GetXCom, handle_get_xcom),
            _register_client_handler(GetXComCount, handle_get_xcom_count),
            _register_client_handler(GetXComSequenceItem, handle_get_xcom_sequence_item),
            _register_client_handler(GetXComSequenceSlice, handle_get_xcom_sequence_slice),
            _register_client_handler(PutVariable, handle_put_variable),
            _register_client_handler(SetXCom, handle_set_xcom),
            _register_request_handler(GetPrevSuccessfulDagRun, _handle_previous_successful_dag_run_request),
            _register_request_handler(MaskSecret, _handle_mask_secret_request),
        ]
    )

    @classmethod
    def _get_shared_request_handlers(
        cls, *message_types: type[BaseModel]
    ) -> dict[type[BaseModel], RequestHandler[_ClientSubprocess]]:
        return {message_type: cls._shared_request_handlers[message_type] for message_type in message_types}

    id: UUID

    pid: int
    """The process ID of the child process"""

    stdin: socket
    """The handle connected to stdin of the child process"""

    decoder: ClassVar[TypeAdapter]
    """The decoder to use for incoming messages from the child process."""

    _process: ProcessTracker = attrs.field(repr=False)
    """Handler to track the process."""

    _subprocess_schema_version: str | None = attrs.field(default=None, validator=_validate_schema_version)
    """
    Schema version for the subprocess to specify the schema version it uses.

    This is used for the supervisor (server) to upgrade messages from the client
    to match the server schema, and downgrade server messages before they are
    sent so the client can understand them.

    No migration is attempted if this is set to *None* (default).
    """

    _exit_code: int | None = attrs.field(default=None, init=False)
    _process_exit_monotonic: float | None = attrs.field(default=None, init=False)
    _open_sockets: weakref.WeakKeyDictionary[socket, str] = attrs.field(
        factory=weakref.WeakKeyDictionary, init=False
    )

    selector: selectors.BaseSelector = attrs.field(factory=selectors.DefaultSelector, repr=False)

    _frame_encoder: msgspec.msgpack.Encoder = attrs.field(factory=comms._new_encoder, repr=False)

    process_log: FilteringBoundLogger = attrs.field(repr=False)

    subprocess_logs_to_stdout: bool = False
    """Duplicate log messages to stdout, or only send them to ``self.process_log``."""

    tee_stdio: bool = False
    """Copy the child's raw output to the corresponding terminal stream before log filtering."""

    _new_process_group: bool = False
    """Whether the child was placed in its own process group at fork time (see ``start``)."""

    start_time: float = attrs.field(factory=time.monotonic)
    """The start time of the child process."""

    @classmethod
    def start(
        cls,
        *,
        target: Callable[[], None] = _subprocess_main,
        logger: FilteringBoundLogger | None = None,
        use_exec: bool = False,
        new_process_group: bool = False,
        launcher: ChildLauncher | None = None,
        **constructor_kwargs,
    ) -> Self:
        """
        Fork and start a new subprocess with the specified target function.

        :param use_exec: If True, start a fresh Python interpreter via ``os.posix_spawn``
            instead of a bare ``os.fork``: forced on platforms that need it (macOS, whose
            Objective-C frameworks are not fork-safe) and opted into for the task process
            elsewhere via ``[core] execute_tasks_new_python_interpreter``. Unlike
            ``fork()`` followed by ``execv()``, ``posix_spawn`` never runs
            ``os.register_at_fork()``/``pthread_atfork()`` handlers at all.
            ``target`` is rehydrated in the spawned child from its ``module:qualname``,
            so any importable entry point (task execution, DAG processor, triggerer)
            is supported.
        :param new_process_group: If True, place the child in its own process
            group (PGID == its PID, like
            ``airflow.utils.process_utils.set_new_process_group``) so signals
            can be delivered to the child's whole process tree via
            ``os.killpg``. Task execution opts in; DAG processor and triggerer
            keep the supervisor's process group and are signalled directly.
        :param launcher: If given, it starts the child instead, and ``use_exec`` is ignored.
        """
        if (use_exec or launcher is not None) and "<" in getattr(target, "__qualname__", "<"):
            # Closures/lambdas (``<locals>`` / ``<lambda>`` in the qualname) and
            # objects without a qualname can't be named for the spawned child.
            raise ValueError(
                f"use_exec=True or a launcher requires a top-level importable target, got {target!r}"
            )
        # Create socketpairs/"pipes" to connect to the stdin and out from the subprocess
        child_stdout, read_stdout = socketpair()
        child_stderr, read_stderr = socketpair()

        # Place for child to send requests/read responses, and the server side to read/respond
        child_requests, read_requests = socketpair()

        # Open the socketpair before starting the child, so that it is open when we do.
        child_logs, read_logs = socketpair()

        launched: ProcessTracker | None = None
        if launcher is not None:
            launched = launcher.launch(
                target,
                child_requests,
                child_stdout,
                child_stderr,
                child_logs,
                new_process_group=new_process_group,
            )
            pid = launched.pid
        elif use_exec:
            # file_actions run as part of the spawn itself -- no forked child to run
            # imperative dup2 code in. All four source FDs here are guaranteed >= 3
            # (0/1/2 are already open in every launch path), so no dup2 target below
            # clobbers a source that hasn't been placed onto its own target FD yet.
            file_actions = [
                (os.POSIX_SPAWN_DUP2, child_requests.fileno(), 0),
                (os.POSIX_SPAWN_DUP2, child_stdout.fileno(), 1),
                (os.POSIX_SPAWN_DUP2, child_stderr.fileno(), 2),
                (os.POSIX_SPAWN_DUP2, child_logs.fileno(), 3),
            ]
            spawn_kwargs: dict[str, Any] = {"file_actions": file_actions}
            if new_process_group:
                # Atomic with the spawn -- no parent-side mirror needed, unlike the
                # bare-fork path below.
                spawn_kwargs["setpgroup"] = 0
            child_env = dict(os.environ, _AIRFLOW_CHILD_TARGET=f"{target.__module__}:{target.__qualname__}")
            pid = os.posix_spawn(
                sys.executable,
                [sys.executable, "-c", _CHILD_EXEC_BOOTSTRAP],
                child_env,
                **spawn_kwargs,
            )
        else:
            pid = os.fork()
            if pid == 0:
                if new_process_group:
                    # Put the task-runner into its own process group so its PGID
                    # equals its own PID. The supervisor can then deliver signals
                    # to the whole tree via os.killpg(), reaching every subprocess
                    # the task-runner spawned (e.g. venv children from
                    # PythonVirtualenvOperator). Without this, a SIGTERM from
                    # kill() only hits the task-runner and any Popen children are
                    # reparented to PID 1 and leak as orphans. Also set from the
                    # parent below so the group exists no matter which side of the
                    # fork runs first. See issue #65505.
                    with suppress(OSError):
                        os.setpgid(0, 0)

                # Close and delete of the parent end of the sockets.
                cls._close_unused_sockets(read_requests, read_stdout, read_stderr, read_logs)

                # Python GC should delete these for us, but lets make double sure that we don't keep anything
                # around in the forked processes, especially things that might involve open files or sockets!
                del constructor_kwargs
                del logger

                try:
                    # Run the child entrypoint
                    _fork_main(child_requests, child_stdout, child_stderr, child_logs.fileno(), target)
                except BaseException as e:
                    import traceback

                    with suppress(BaseException):
                        # We can't use log here, as if we except out of the child something _weird_ went on.
                        print("Exception in child process, exiting with code 124", file=sys.stderr)
                        traceback.print_exception(type(e), e, e.__traceback__, file=sys.stderr)

                # It's really super super important we never exit this block. We are in the forked child, and if we
                # do then _THINGS GET WEIRD_.. (Normally `_fork_main` itself will `_exit()` so we never get here)
                os._exit(124)

            if new_process_group:
                # Mirror of the child-side setpgid, so the group is guaranteed to
                # exist once start() returns. Without this, kill() invoked before
                # the child is first scheduled (e.g. task_instances.start()
                # failing synchronously in _on_child_started) would resolve the
                # child's PGID to the supervisor's own group and killpg it.
                with suppress(OSError):
                    os.setpgid(pid, pid)

        # Close the remaining parent-end of the sockets we've passed to the child. We still have the
        # other end of the pair open
        cls._close_unused_sockets(child_stdout, child_stderr, child_logs)

        logger = logger or cast("FilteringBoundLogger", structlog.get_logger(logger_name="task").bind())
        proc = cls(
            pid=pid,
            stdin=read_requests,
            process=launched or PsutilTracker(psutil.Process(pid)),
            process_log=logger,
            start_time=time.monotonic(),
            new_process_group=new_process_group,
            **constructor_kwargs,
        )

        proc._register_pipe_readers(
            read_stdout,
            read_stderr,
            read_requests,
            read_logs,
            data={},
        )

        return proc

    def _register_pipe_readers(
        self,
        stdout: socket,
        stderr: socket,
        requests: socket,
        logs: socket,
        *,
        data: dict[socket, bytes],
    ):
        """Register handlers for subprocess communication channels."""
        # self.selector is a way of registering a handler/callback to be called when the given IO channel has
        # activity to read on (https://www.man7.org/linux/man-pages/man2/select.2.html etc, but better
        # alternatives are used automatically) -- this is a way of having "event-based" code, but without
        # needing full async, to read and process output from each socket as it is received.

        # Track the open sockets, and for debugging what type each one is
        self._open_sockets.update(
            (
                (stdout, "stdout"),
                (stderr, "stderr"),
                (logs, "logs"),
                (requests, "requests"),
            )
        )

        target_loggers = self._get_target_loggers()

        self.selector.register(
            stdout,
            selectors.EVENT_READ,
            self._create_log_forwarder(target_loggers, "task.stdout", data=data.get(stdout, b"")),
        )
        self.selector.register(
            stderr,
            selectors.EVENT_READ,
            self._create_log_forwarder(
                target_loggers,
                "task.stderr",
                data=data.get(stderr, b""),
                log_level=logging.ERROR,
            ),
        )
        self.selector.register(
            logs,
            selectors.EVENT_READ,
            make_buffered_socket_reader(
                process_log_messages_from_subprocess(target_loggers), on_close=self._on_socket_closed
            ),
        )
        self.selector.register(
            requests,
            selectors.EVENT_READ,
            length_prefixed_frame_reader(self.handle_requests(log), on_close=self._on_socket_closed),
        )

    @staticmethod
    def _default_target_loggers(
        process_log: FilteringBoundLogger, subprocess_logs_to_stdout: bool
    ) -> tuple[FilteringBoundLogger, ...]:
        """
        Return the loggers child process output is forwarded to, before any subclass has its say.

        Call this only where there is no instance yet. Everything else goes through
        :meth:`_get_target_loggers`, which a subclass can override.
        """
        return (process_log, log) if subprocess_logs_to_stdout else (process_log,)

    def _get_target_loggers(self) -> tuple[FilteringBoundLogger, ...]:
        """Return the loggers that child process output should be forwarded to."""
        return self._default_target_loggers(self.process_log, self.subprocess_logs_to_stdout)

    def _create_log_forwarder(
        self,
        loggers: tuple[FilteringBoundLogger, ...],
        name: str,
        *,
        data: bytes,
        log_level: int = logging.INFO,
    ) -> Callable[[socket], bool]:
        """Create a socket handler that forwards logs to a logger."""
        stream = None
        if self.tee_stdio:
            stream = sys.stdout if name == "task.stdout" else sys.stderr
            loggers = (self.process_log,)
        loggers = tuple(
            reconfigure_logger(
                log,
                structlog.processors.CallsiteParameterAdder,
                level_override=logging.NOTSET if self.tee_stdio else None,
            )
            for log in loggers
        )
        return make_buffered_socket_reader(
            forward_to_log(loggers, logger=name, level=log_level, stream=stream),
            data=data,
            on_close=self._on_socket_closed,
        )

    def _on_socket_closed(self, sock: socket):
        # We want to keep servicing this process until we've read up to EOF from all the sockets.
        with suppress(KeyError):
            self.selector.unregister(sock)
            del self._open_sockets[sock]

    def _serialize_response(self, msg: BaseModel | ErrorResponse, **dump_opts) -> dict[str, Any]:
        if self._subprocess_schema_version is not None:
            migrator = get_schema_version_migrator()
            msg = migrator.downgrade(msg, self._subprocess_schema_version, **dump_opts)
        return msg.model_dump(**dump_opts)

    def send_msg(
        self,
        msg: BaseModel | None,
        request_id: int,
        error: ErrorResponse | None = None,
        **dump_opts,
    ):
        """
        Send the msg as a length-prefixed response frame.

        :param request_id: The ID sent in the request by the client. This has no
            meaning to the server, and is only included in the response frame
            for the client to identify what the response is for.
        """
        if msg:
            frame = _ResponseFrame(id=request_id, body=self._serialize_response(msg, **dump_opts))
        else:
            err_resp = self._serialize_response(error) if error else None
            frame = _ResponseFrame(id=request_id, error=err_resp)
        self._send_frame(frame.as_bytes())

    def _send_frame(self, data: bytes | bytearray) -> None:
        self.stdin.sendall(data)

    def _deserialize_request(self, body: dict[str, Any] | None) -> dict[str, Any] | None:
        if self._subprocess_schema_version is None or body is None:
            return body
        if (model := resolve_body_class(body)) is None:
            raise ValueError(f"Cannot resolve model without a valid 'type' discriminator: {body!r}")
        return get_schema_version_migrator().upgrade(body, model, self._subprocess_schema_version)

    def handle_requests(self, log: FilteringBoundLogger) -> Generator[None, _RequestFrame, None]:
        """Handle incoming requests from the task process, respond with the appropriate data."""
        while True:
            request = yield

            try:
                msg = self.decoder.validate_python(self._deserialize_request(request.body))
            except Exception as e:
                log.exception("Unable to decode message", body=request.body)
                with suppress(Exception):
                    self.send_msg(
                        msg=None,
                        error=ErrorResponse(
                            error=ErrorType.GENERIC_ERROR,
                            detail={
                                "status_code": None,
                                "message": f"Unable to decode message: {e}",
                                "exception_type": type(e).__name__,
                            },
                        ),
                        request_id=request.id,
                    )
                continue

            # Restore the task runner's trace context so that any outbound HTTP calls made while
            # handling this request are linked to the correct task span, not the supervisor's own span.
            token = None
            try:
                if request.context_carrier:
                    ctx = _trace_propagator.extract(request.context_carrier)
                    token = otel_context.attach(ctx)
                with self._request_scope(request):
                    self._handle_request(msg, log, request.id)
            except ServerResponseError as e:
                error = ErrorResponse.from_server_error(e)
                log.error("API server error", **(error.detail or {}))

                # Send error response back to task so that the error appears in the task logs
                self.send_msg(msg=None, error=error, request_id=request.id)
            except Exception as e:
                # Generic exception handling so a transient network error (httpx2.ConnectError /
                # httpx2.TimeoutException) or any other exception
                # doesn't crash this generator and crash the IPC communication between supervisor and task.
                log.exception(
                    "Unhandled exception while handling task request",
                    request_id=request.id,
                    exc_info=e,
                )
                with suppress(Exception):
                    self.send_msg(
                        msg=None,
                        error=ErrorResponse(
                            error=ErrorType.API_SERVER_ERROR,
                            detail={
                                "status_code": None,
                                "message": str(e),
                                "exception_type": type(e).__name__,
                            },
                        ),
                        request_id=request.id,
                    )
            finally:
                if token is not None:
                    otel_context.detach(token)

    def _request_scope(self, request: _RequestFrame) -> AbstractContextManager[None]:
        """Return a context manager that wraps the handling of ``request``; subclasses override to scope API calls."""
        return nullcontext()

    def _handle_request(self, msg, log: FilteringBoundLogger, req_id: int) -> None:
        if self._request_handlers is None:
            raise NotImplementedError(f"{type(self).__name__} must declare its request handlers")
        handler = self._request_handlers.get(type(msg))
        if handler is None:
            self._reject_request(msg, log, req_id)
            return
        result = handler(self, msg, log, req_id)
        if result is not ResponseSent.ALREADY_SENT:
            resp, dump_opts = result
            self.send_msg(resp, request_id=req_id, error=None, **dump_opts)

    def _reject_request(self, msg, log: FilteringBoundLogger, req_id: int) -> None:
        log.error("Unhandled request", msg=msg)
        self.send_msg(
            None,
            request_id=req_id,
            error=ErrorResponse(
                error=ErrorType.API_SERVER_ERROR,
                detail={"status_code": 400, "message": "Unhandled request"},
            ),
        )

    @staticmethod
    def _close_unused_sockets(*sockets):
        """Close unused ends of sockets after fork."""
        for sock in sockets:
            sock.close()

    def _cleanup_open_sockets(self):
        """Force-close any sockets that never reported EOF."""
        # In extremely busy environments the selector can fail to deliver a
        # final read event before the subprocess exits. Without closing these
        # sockets the supervisor would wait forever thinking they are still
        # active. This cleanup ensures we always release resources and exit.
        stuck_sockets = []
        for sock, socket_type in self._open_sockets.items():
            fileno = "unknown"
            with suppress(Exception):
                fileno = sock.fileno()
                # The selector stays open until ``wait()`` ends, and a new socket may reuse this fd.
                self.selector.unregister(sock)
            with suppress(Exception):
                sock.close()
            stuck_sockets.append(f"{socket_type}(fd={fileno})")

        if stuck_sockets:
            log.warning("Force-closed stuck sockets", pid=self.pid, sockets=stuck_sockets)

        self._open_sockets.clear()
        self.stdin.close()

    def _signal_subprocess(self, sig: signal.Signals) -> None:
        """
        Deliver ``sig`` to the child process, or to its whole process group when it has its own.

        When ``new_process_group`` was set at ``start()`` time, the signal reaches the subprocesses
        the child spawned too (venv children, bash shells, etc.); see issue #65505.
        """
        if self._new_process_group:
            signal_process_tree(self._process.pid, sig, fallback=self._process.send_signal)
        else:
            self._process.send_signal(sig)

    def cleanup_sockets_after_kill(self) -> None:
        """Drain log-bearing sockets, then close every remaining socket after a forced kill."""
        for sock, socket_type in list(self._open_sockets.items()):
            try:
                key = self.selector.get_key(sock)
            except KeyError:
                key = None

            if key is not None:
                socket_handler, on_close = key.data
                try:
                    if socket_type != "requests":
                        sock.setblocking(False)
                        while True:
                            try:
                                if not socket_handler(sock):
                                    break
                            except (BlockingIOError, InterruptedError, OSError):
                                break

                    if on_close is not None:
                        on_close(sock)
                    else:
                        with suppress(KeyError):
                            self.selector.unregister(sock)
                        self._open_sockets.pop(sock, None)
                except Exception:
                    log.exception(
                        "Failed to clean up killed subprocess socket",
                        pid=self.pid,
                        socket_type=socket_type,
                    )
                    with suppress(KeyError):
                        self.selector.unregister(sock)
                    self._open_sockets.pop(sock, None)
            with suppress(OSError, ValueError):
                sock.close()

        self._open_sockets.clear()

    def kill(
        self,
        signal_to_send: signal.Signals = signal.SIGINT,
        escalation_delay: float = 5.0,
        force: bool = False,
    ):
        """
        Attempt to terminate the subprocess with a given signal.

        Only `signal_to_send` is sent unless `force` is set. With `force=True`, if the process does not exit
        within `escalation_delay` seconds, escalate along SIGINT -> SIGTERM -> SIGKILL, starting from
        `signal_to_send`.

        :param signal_to_send: The signal to send initially (default is SIGINT).
        :param escalation_delay: Time in seconds to wait for the process to exit after each signal.
        :param force: If True, escalate through the remaining signals instead of sending only `signal_to_send`.
        """
        if self._exit_code is not None:
            return

        # Escalation sequence: SIGINT -> SIGTERM -> SIGKILL
        escalation_path: list[signal.Signals] = [signal.SIGINT, signal.SIGTERM, signal.SIGKILL]

        if force and signal_to_send in escalation_path:
            # Start from `signal_to_send` and escalate to the end of the escalation path
            escalation_path = escalation_path[escalation_path.index(signal_to_send) :]
        else:
            escalation_path = [signal_to_send]

        for sig in escalation_path:
            try:
                self._signal_subprocess(sig)

                start = time.monotonic()
                end = start + escalation_delay
                now = start

                while now < end:
                    # Service subprocess events during the escalation delay. This will return as soon as it's
                    # read from any of the sockets, so we need to re-run it if the process is still alive
                    if (
                        exit_code := self._service_subprocess(
                            max_wait_time=end - now, raise_on_timeout=False, expect_signal=sig
                        )
                    ) is not None:
                        log.info("Process exited", pid=self.pid, exit_code=exit_code, signal_sent=sig.name)
                        return

                    now = time.monotonic()

                msg = "Process did not terminate in time"
                if sig != escalation_path[-1]:
                    msg += "; escalating"
                log.warning(msg, pid=self.pid, signal=sig.name)
            except self._process.ProcessNotFound:
                log.debug("Process already terminated", pid=self.pid)
                self._exit_code = -1
                return

        log.error("Failed to terminate process after full escalation", pid=self.pid)

    def wait(self) -> int:
        raise NotImplementedError()

    def __rich_repr__(self):
        yield "id", self.id
        yield "pid", self.pid
        # only include this if it's not the default (third argument)
        yield "exit_code", self._exit_code, None

    __rich_repr__.angular = True  # type: ignore[attr-defined]

    def __repr__(self) -> str:
        rep = f"<{type(self).__name__} id={self.id} pid={self.pid}"
        if self._exit_code is not None:
            rep += f" exit_code={self._exit_code}"
        return rep + " >"

    def _service_subprocess(
        self, max_wait_time: float, raise_on_timeout: bool = False, expect_signal: None | int = None
    ):
        """
        Service subprocess events by processing socket activity and checking for process exit.

        This method:
        - Waits for activity on the registered file objects (via `self.selector.select`).
        - Processes any events triggered on these file objects.
        - Checks if the subprocess has exited during the wait.

        :param max_wait_time: Maximum time to block while waiting for events, in seconds.
        :param raise_on_timeout: If True, raise an exception if the subprocess does not exit within the timeout.
        :param expect_signal: Signal not to log if the task exits with this code.
        :returns: The process exit code, or None if it's still alive
        """
        # Ensure minimum timeout to prevent CPU spike with tight loop when timeout is 0 or negative
        timeout = max(0.01, max_wait_time)
        events = self.selector.select(timeout=timeout)
        for key, _ in events:
            # Retrieve the handler responsible for processing this file object (e.g., stdout, stderr)
            socket_handler, on_close = key.data

            # Example of handler behavior:
            # If the subprocess writes "Hello, World!" to stdout:
            # - `socket_handler` reads and processes the message.
            # - If EOF is reached, the handler returns False to signal no more reads are expected.
            # - BrokenPipeError should be caught and treated as if the handler returned false, similar
            # to EOF case
            try:
                need_more = socket_handler(key.fileobj)
            except BlockingIOError:
                need_more = True
            except (BrokenPipeError, ConnectionResetError):
                need_more = False

            # If the handler signals that the file object is no longer needed (EOF, closed, etc.)
            # unregister it from the selector to stop monitoring; `wait()` blocks until all selectors
            # are removed.
            if not need_more:
                sock: socket = key.fileobj  # type: ignore[assignment]
                on_close(sock)
                sock.close()

        # Check if the subprocess has exited
        return self._check_subprocess_exit(raise_on_timeout=raise_on_timeout, expect_signal=expect_signal)

    def _check_subprocess_exit(
        self, raise_on_timeout: bool = False, expect_signal: None | int = None
    ) -> int | None:
        """Check if the subprocess has exited."""
        if self._exit_code is not None:
            return self._exit_code

        try:
            self._exit_code = self._process.wait(timeout=0)
        except self._process.TimeoutExpired:
            if raise_on_timeout:
                raise
        else:
            self._process_exit_monotonic = time.monotonic()

            if expect_signal is not None and self._exit_code == -expect_signal:
                # Bypass logging, the caller expected us to exit with this
                return self._exit_code

            # Put a message in the viewable task logs

            if self._exit_code == -signal.SIGSEGV:
                self.process_log.critical(SIGSEGV_MESSAGE)
            # psutil turns signal exit codes into an enum for us. Handy. (Otherwise it's a plain integer) if exit_code and (name := getattr(exit_code, "name")):
            elif name := getattr(self._exit_code, "name", None):
                message = "Process terminated by signal."
                level = logging.ERROR
                if self._exit_code == -signal.SIGKILL:
                    message += " Likely out of memory error (OOM)."
                    level = logging.CRITICAL
                message += " For more information, see https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#process-terminated-by-signal."
                self.process_log.log(level, message, signal=int(self._exit_code), signal_name=name)
            elif self._exit_code:
                # Run of the mill exit code (1, 42, etc).
                # Most task errors should be caught in the task runner and _that_ exits with 0.
                self.process_log.warning("Process exited abnormally", exit_code=self._exit_code)
        return self._exit_code


_REMOTE_LOGGING_CONN_CACHE: dict[str, Connection | None] = {}


def _fetch_remote_logging_conn(conn_id: str, client: Client) -> Connection | None:
    """
    Fetch and cache connection for remote logging.

    Args:
        conn_id: Connection ID to fetch
        client: API client for making requests

    Returns:
        Connection object or None if not found.
    """
    # Since we need to use the API Client directly, we can't use Connection.get as that would try to use
    # SUPERVISOR_COMMS

    # TODO: Store in the SecretsCache if its enabled - see #48858

    if conn_id in _REMOTE_LOGGING_CONN_CACHE:
        return _REMOTE_LOGGING_CONN_CACHE[conn_id]

    backends = ensure_secrets_backend_loaded()
    for secrets_backend in backends:
        try:
            conn = secrets_backend.get_connection(conn_id=conn_id)
            if conn:
                _REMOTE_LOGGING_CONN_CACHE[conn_id] = conn
                return conn
        except Exception:
            log.exception(
                "Unable to retrieve connection from secrets backend (%s). "
                "Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
            )

    conn = client.connections.get(conn_id)
    if isinstance(conn, ConnectionResponse):
        conn_result = ConnectionResult.from_conn_response(conn)
        from airflow.sdk.definitions.connection import Connection

        result: Connection | None = Connection(**conn_result.model_dump(exclude={"type"}, by_alias=True))
        _REMOTE_LOGGING_CONN_CACHE[conn_id] = result
    else:
        result = None

    return result


@contextlib.contextmanager
def _ensure_client(
    server: str | None,
    token: str,
    client: Client | None = None,
    dry_run: bool = False,
) -> Generator[Client, None, None]:
    """
    Yield an API client, creating one if not provided.

    If a client is created internally, it will be closed when the context exits.
    Pre-existing clients are yielded as-is and left open for the caller to manage.
    """
    if client:
        yield client
        return

    limits = httpx2.Limits(max_keepalive_connections=1, max_connections=10)
    new_client = Client(base_url=server or "", limits=limits, dry_run=dry_run, token=token)
    log.debug("Connecting to execution API server", server=server)
    try:
        yield new_client
    finally:
        with suppress(Exception):
            new_client.close()


@contextlib.contextmanager
def _remote_logging_conn(client: Client):
    """
    Pre-fetch the needed remote logging connection with caching.

    If a remote logger is in use, and has the logging/remote_logging option set, we try to fetch the
    connection it needs, now, directly from the API client, and store it in an env var, so that when the logging
    hook tries to get the connection it can find it easily from the env vars.

    This is needed as the BaseHook.get_connection looks for SUPERVISOR_COMMS, but we are still in the
    supervisor process when this is needed, so that doesn't exist yet.

    The connection details are fetched eagerly on every invocation to avoid retaining
    per-task API client instances in global caches.
    """
    from airflow.sdk.log import load_remote_conn_id, load_remote_log_handler

    if load_remote_log_handler() is None or not (conn_id := load_remote_conn_id()):
        # Nothing to do
        yield
        return

    # Fetch connection details on-demand without caching the entire API client instance
    conn = _fetch_remote_logging_conn(conn_id, client)

    if not conn:
        try:
            yield
        finally:
            # Ensure we don't leak the caller's client when no connection was fetched.
            del conn
            del client
        return

    key = f"AIRFLOW_CONN_{conn_id.upper()}"
    old_conn = os.getenv(key)
    old_context = os.getenv("_AIRFLOW_PROCESS_CONTEXT")

    os.environ[key] = conn.get_uri()
    # Set process context to "client" so that Connection deserialization uses SDK Connection class
    # which has from_uri() method, instead of core Connection class
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "client"
    try:
        yield
    finally:
        if old_conn is None:
            del os.environ[key]
        else:
            os.environ[key] = old_conn

        if old_context is None:
            del os.environ["_AIRFLOW_PROCESS_CONTEXT"]
        else:
            os.environ["_AIRFLOW_PROCESS_CONTEXT"] = old_context

        # Explicitly drop local references so the caller's client can be garbage collected.
        del conn
        del client


_START_REJECTED_AS_CLEARED_MESSAGE = (
    "Server rejected task start because the task was cleared. Task process stopped."
)


def _is_start_rejected_as_cleared(error: Exception) -> bool:
    """Return whether *error* is the server refusing to start a task that was cleared while it was queued."""
    return (
        isinstance(error, ServerResponseError)
        and error.response.status_code == HTTPStatus.CONFLICT
        and isinstance(error.detail, dict)
        and error.detail.get("reason") == "invalid_state"
        and error.detail.get("previous_state") == "restarting"
    )


@attrs.define(kw_only=True)
class ActivitySubprocess(WatchedSubprocess):
    client: Client
    """The HTTP client to use for communication with the API server."""

    _terminal_state: str | None = attrs.field(default=None, init=False)
    _wait_completed: bool = attrs.field(default=False, init=False)
    # Retain the full report until delivery succeeds, including reports deferred until process exit.
    _pending_terminal_state_msg: (
        TaskState | SucceedTask | RetryTask | DeferTask | RescheduleTask | AwaitInputTask | None
    ) = attrs.field(default=None, init=False)

    _last_successful_heartbeat: float = attrs.field(default=0, init=False)
    _last_heartbeat_attempt: float = attrs.field(default=0, init=False)

    _should_retry: bool = attrs.field(default=False, init=False)
    """Whether the task should retry or not as decided by the API server."""

    # After the failure of a heartbeat, we'll increment this counter. If it reaches `MAX_FAILED_HEARTBEATS`, we
    # will kill theprocess. This is to handle temporary network issues etc. ensuring that the process
    # does not hang around forever.
    failed_heartbeats: int = attrs.field(default=0, init=False)

    _task_end_time_monotonic: float | None = attrs.field(default=None, init=False)
    _overtime_killed: bool = attrs.field(default=False, init=False)
    _rendered_map_index: str | None = attrs.field(default=None, init=False)

    _execution_timeout_seconds: float | None = attrs.field(default=None, init=False)
    _execution_timeout_enforce_at: float | None = attrs.field(default=None, init=False)
    """Monotonic time at which the supervisor stops a task that has not reported a terminal state."""

    decoder: ClassVar[TypeAdapter[ToSupervisor]] = TypeAdapter(ToSupervisor)

    ti: RuntimeTI | None = None

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        what: TaskInstance,
        dag_rel_path: str | os.PathLike[str],
        bundle_info,
        client: Client,
        target: Callable[[], None] = _subprocess_main,
        logger: FilteringBoundLogger | None = None,
        sentry_integration: str = "",
        **kwargs,
    ) -> Self:
        """Fork and start a new subprocess to execute the given task."""
        # fork+exec where the platform needs it (macOS) or the deployment opted in.
        # Tests override `target` with a local stub to exercise the base
        # infrastructure; keep bare fork for those.
        use_exec = target is _subprocess_main and task_process_uses_exec()
        if target is _subprocess_main and not use_exec:
            _import_task_runner_before_fork()
        proc: Self = super().start(
            id=what.id,
            client=client,
            target=target,
            logger=logger,
            use_exec=use_exec,
            new_process_group=True,
            **kwargs,
        )
        # Tell the task process what it needs to do!
        proc._on_child_started(
            ti=what,
            dag_rel_path=dag_rel_path,
            bundle_info=bundle_info,
            sentry_integration=sentry_integration,
        )
        return proc

    def _on_child_started(
        self,
        *,
        ti: TaskInstance,
        dag_rel_path: str | os.PathLike[str],
        bundle_info,
        sentry_integration: str,
    ) -> None:
        """Send startup message to the subprocess."""
        self.ti = ti  # type: ignore[assignment]
        try:
            # We've forked, but the task won't start doing anything until we send it the StartupDetails
            # message. But before we do that, we need to tell the server it's started (so it has the chance to
            # tell us "no, stop!" for any reason)
            ti_context = self.client.task_instances.start(ti.id, self.pid, datetime.now(tz=UTC))
            self._should_retry = ti_context.should_retry
            self._last_successful_heartbeat = time.monotonic()
        except Exception as e:
            # On any error kill that subprocess!
            self.kill(signal.SIGKILL)
            if _is_start_rejected_as_cleared(e):
                self.process_log.info(_START_REJECTED_AS_CLEARED_MESSAGE)
                self._terminal_state = SERVER_TERMINATED
                return
            raise

        if (prepared := self._prepare_ti_context(ti, ti_context)) is None:
            return
        ti_context = prepared

        # ti_context.start_date is only populated by the server when resuming from a deferral (to preserve the
        # original start_date rather than using the resume time). We fall back to now() otherwise. This ensures
        # that `context["ti"].start_date` always reflects the *first* start time. See TIRunContext.start_date
        # for more context. Do not remove this without updating related comments and deferral handling.
        start_date = ti_context.start_date or datetime.now(tz=UTC)

        msg = StartupDetails.model_construct(
            ti=ti,
            dag_rel_path=os.fspath(dag_rel_path),
            bundle_info=bundle_info,
            ti_context=ti_context,
            start_date=start_date,
            sentry_integration=sentry_integration,
        )

        # Send the message to tell the process what it needs to execute
        log.debug("Sending", msg=msg)

        try:
            self.send_msg(msg, request_id=0)
        except (BrokenPipeError, ConnectionResetError):
            # Debug is fine, the process will have shown _something_ in it's last_chance exception handler
            log.debug("Couldn't send startup message to Subprocess - it died very early", pid=self.pid)

    def _prepare_ti_context(self, ti: TaskInstance, ti_context: TIRunContext) -> TIRunContext | None:
        """
        Return the context the supervisor sends to the task process, or None when the task must not run.

        An implementation that returns None must first stop the task process and record the outcome that
        will be reported. This base version returns the context unchanged, because the Python task runner
        itself deletes the XComs in ``ti_context.xcom_keys_to_clear`` with ``XCom.delete``, which also
        purges them from the XCom backend.
        """
        return ti_context

    def wait(self) -> int:
        if self._wait_completed and self._exit_code is not None:
            return self._exit_code

        try:
            self._monitor_subprocess()
        finally:
            self.selector.close()

        # self._monitor_subprocess() will set the exit code when the process has finished
        # If it hasn't, assume it's failed
        self._exit_code = self._exit_code if self._exit_code is not None else 1
        if self._exit_code != 0 and self._has_reported_state and not self._overtime_killed:
            self.process_log.warning(
                "Task process exited with a non-zero code after reporting its state; "
                "the exit code does not change the reported state",
                exit_code=self._exit_code,
                reported_state=self._terminal_state,
            )

        try:
            self.update_task_state_if_needed()
        finally:
            # Now at the last possible moment, when all logs and comms with the subprocess has finished,
            # lets upload the remote logs. Run this in a `finally` so the logs are uploaded even if the
            # state update above raised — a failed state update is exactly when the logs matter most.
            self._wait_completed = True
            self._upload_logs()

        return self._exit_code

    def update_task_state_if_needed(self):
        if self._terminal_state != SERVER_TERMINATED and self._pending_terminal_state_msg is not None:
            if isinstance(self._pending_terminal_state_msg, (TaskState, RetryTask)):
                self._send_terminal_state_msg(self._pending_terminal_state_msg)
            else:
                self._replay_pending_terminal_state_msg()
            if self._terminal_state != SERVER_TERMINATED:
                return

        if self._terminal_state == SERVER_TERMINATED:
            self._pending_terminal_state_msg = None
            try:
                self.client.task_instances.finish(
                    id=self.id,
                    state=SERVER_TERMINATED,
                    when=datetime.now(tz=UTC),
                    rendered_map_index=self._rendered_map_index,
                    pid=self.pid,
                )
            except ServerResponseError as error:
                if error.response.status_code not in (
                    HTTPStatus.NOT_FOUND,
                    HTTPStatus.CONFLICT,
                    HTTPStatus.GONE,
                ):
                    raise
                log.info(
                    "Termination acknowledgement rejected; task process has already stopped",
                    ti_id=self.id,
                    status_code=error.response.status_code,
                )
            return

        # Without a worker outcome, only report inferred states that finish() accepts.
        if self.final_state not in STATES_SENT_DIRECTLY:
            self.client.task_instances.finish(
                id=self.id,
                state=self.final_state,
                when=datetime.now(tz=UTC),
                rendered_map_index=self._rendered_map_index,
            )

    def _send_terminal_state_msg(
        self, msg: TaskState | SucceedTask | RetryTask | DeferTask | RescheduleTask | AwaitInputTask
    ) -> None:
        if self._terminal_state == SERVER_TERMINATED:
            return
        self._terminal_state = msg.state
        self._pending_terminal_state_msg = msg
        try:
            if isinstance(msg, TaskState):
                self.client.task_instances.finish(
                    id=self.id,
                    state=msg.state,
                    when=msg.end_date or datetime.now(tz=UTC),
                    rendered_map_index=self._rendered_map_index,
                    retry_reason=msg.retry_reason,
                    loop_decision=_redact_loop_decision(msg.loop_decision, self.process_log),
                )
            elif isinstance(msg, SucceedTask):
                self.client.task_instances.succeed(
                    id=self.id,
                    when=msg.end_date,
                    task_outlets=msg.task_outlets,
                    outlet_events=msg.outlet_events,
                    rendered_map_index=self._rendered_map_index,
                    loop_decision=_redact_loop_decision(msg.loop_decision, self.process_log),
                    external_clear_target=msg.external_clear_target,
                )
            elif isinstance(msg, RetryTask):
                self.client.task_instances.retry(
                    id=self.id,
                    end_date=msg.end_date,
                    rendered_map_index=self._rendered_map_index,
                    retry_delay_seconds=getattr(msg, "retry_delay_seconds", None),
                    retry_reason=getattr(msg, "retry_reason", None),
                )
            elif isinstance(msg, DeferTask):
                self.client.task_instances.defer(self.id, msg)
            elif isinstance(msg, RescheduleTask):
                self.client.task_instances.reschedule(self.id, msg)
            elif isinstance(msg, AwaitInputTask):
                self.client.task_instances.await_input(self.id, msg)
        except ServerResponseError as error:
            if error.response.status_code != HTTPStatus.CONFLICT:
                raise
            self._terminal_state = SERVER_TERMINATED
            self.process_log.info("Server rejected task outcome with a conflict. Discarding task outcome.")
        self._pending_terminal_state_msg = None

    def _replay_pending_terminal_state_msg(self) -> None:
        """
        Re-issue the dedicated API call for an unsynced terminal-state msg.

        Best-effort — if the second attempt also fails the exception is
        logged and we move on; the supervisor's overall failure handling
        (heartbeat, exit-code reporting) will eventually surface the issue.
        """
        msg = self._pending_terminal_state_msg
        if msg is None:
            return
        try:
            self._send_terminal_state_msg(msg)
        except Exception:
            log.exception(
                "Recovery retry of terminal-state API call failed; TI may be stuck on the server",
                ti_id=self.id,
                msg_type=type(msg).__name__,
            )

    def _upload_logs(self):
        """
        Upload all log files found to the remote storage.

        We upload logs from here after the task has finished to give us the best possible chance of logs being
        uploaded in case the task task.
        """
        from airflow.sdk.log import upload_to_remote

        try:
            with _remote_logging_conn(self.client):
                upload_to_remote(self.process_log, self.ti)
        except Exception:
            self.process_log.exception("Failed to upload remote logs", ti_id=self.id, pid=self.pid)

    def _monitor_subprocess(self):
        """
        Monitor the subprocess until it exits.

        This function:

        - Waits for activity on file objects (e.g., subprocess stdout, stderr, logs, requests) using the selector.
        - Processes events triggered on the monitored file objects, such as data availability or EOF.
        - Sends heartbeats to ensure the process is alive and checks if the subprocess has exited.
        """
        while self._exit_code is None or self._open_sockets:
            last_heartbeat_ago = time.monotonic() - self._last_successful_heartbeat
            # Monitor the task to see if it's done. Wait in a syscall (`select`) for as long as possible
            # so we notice the subprocess finishing as quick as we can.
            max_wait_time = max(
                0,  # Make sure this value is never negative,
                min(
                    # Ensure we heartbeat _at most_ 75% through the task instance heartbeat timeout time
                    HEARTBEAT_TIMEOUT - last_heartbeat_ago * 0.75,
                    MIN_HEARTBEAT_INTERVAL,
                    self._execution_timeout_due_in(),
                ),
            )
            # Block until events are ready or the timeout is reached
            # This listens for activity (e.g., subprocess output) on registered file objects
            alive = self._service_subprocess(max_wait_time=max_wait_time) is None

            if self._exit_code is not None and self._open_sockets:
                if (
                    self._process_exit_monotonic
                    and time.monotonic() - self._process_exit_monotonic > SOCKET_CLEANUP_TIMEOUT
                ):
                    log.warning(
                        "Process exited with open sockets; cleaning up after timeout",
                        pid=self.pid,
                        exit_code=self._exit_code,
                        socket_types=list(self._open_sockets.values()),
                        timeout_seconds=SOCKET_CLEANUP_TIMEOUT,
                    )
                    self._cleanup_open_sockets()
                    break

            if alive:
                # We don't need to heartbeat if the process has shutdown, as we are just finishing of reading the
                # logs
                self._send_heartbeat_if_needed()

                self._handle_process_overtime_if_needed()
                self._handle_execution_timeout_if_needed()

    def _handle_process_overtime_if_needed(self):
        """Handle termination of auxiliary processes if the task exceeds the configured overtime."""
        if self._task_end_time_monotonic is None:
            return
        if (time.monotonic() - self._task_end_time_monotonic) <= TASK_OVERTIME_THRESHOLD:
            return
        self._overtime_killed = True
        if self._terminal_state == TaskInstanceState.AWAITING_INPUT:
            self.process_log.warning(
                "Task process was still running after the task stopped to wait for input; ending it. "
                "The task is not affected and resumes once it is answered. "
                "Modify `task_success_overtime` setting in [core] section of "
                "Airflow configuration to change this limit.",
                overtime_seconds=TASK_OVERTIME_THRESHOLD,
            )
            # Not SIGTERM: the task runner answers it by calling the task's on_kill(), which
            # cancels what the task started before it parked, and then carries on running.
            self.kill(signal.SIGKILL)
        else:
            reported = self._has_reported_state
            self.process_log.warning(
                "Task success overtime reached; terminating process. "
                + ("The exit code from this kill does not change the reported state. " if reported else "")
                + "Modify `task_success_overtime` setting in [core] section of "
                "Airflow configuration to change this limit.",
                ti_id=self.id,
                reported_state=self._terminal_state if reported else None,
            )
            self.kill(signal.SIGTERM, force=True)

    @property
    def _has_reported_state(self) -> bool:
        return self._terminal_state not in (None, SERVER_TERMINATED)

    def _execution_timeout_due_in(self) -> float:
        """Seconds until the supervisor must stop an overrunning task, or infinity if there is nothing to enforce."""
        if self._execution_timeout_enforce_at is None or self._terminal_state or self._exit_code is not None:
            return math.inf
        return self._execution_timeout_enforce_at - time.monotonic()

    def _handle_execution_timeout_if_needed(self):
        """
        Enforce ``execution_timeout`` from outside the task process.

        A Python task process raises ``AirflowTaskTimeout`` itself when the timeout elapses, which is the
        only place ``on_kill``, the retry policy, callbacks and listeners can run. That needs a process that
        can still run Python signal handlers; one that has not reported a terminal state within the grace
        period is stuck (native code, SIGSEGV) and is sent SIGTERM, then SIGKILL.

        ``SetExecutionTimeout`` arms the deadline right before ``execute()`` with the timeout the task
        process enforces itself, so both use the same value; bundle loading and Dag parsing are not covered,
        as Dag parsing has its own ``dagbag_import_timeout``. The process is sent SIGTERM
        ``killed_task_cleanup_time`` after the timeout elapses.
        """
        if self._execution_timeout_due_in() > 0:
            return
        self._execution_timeout_enforce_at = None
        self.process_log.error(
            "Task did not stop before execution_timeout elapsed; terminating process",
            timeout_seconds=self._execution_timeout_seconds,
            grace_period_seconds=KILLED_TASK_CLEANUP_TIME,
        )
        self.kill(signal.SIGTERM, force=True, escalation_delay=KILLED_TASK_CLEANUP_TIME)

    def _send_heartbeat_if_needed(self):
        """Send a heartbeat to the client if heartbeat interval has passed."""
        # Respect the minimum interval between heartbeat attempts
        if (time.monotonic() - self._last_heartbeat_attempt) < MIN_HEARTBEAT_INTERVAL:
            return

        if self._terminal_state == SERVER_TERMINATED:
            return
        if self._terminal_state and self._pending_terminal_state_msg is None:
            return

        self._last_heartbeat_attempt = time.monotonic()
        try:
            self.client.task_instances.heartbeat(self.id, pid=self._process.pid)
            # Update the last heartbeat time on success
            self._last_successful_heartbeat = time.monotonic()

            # Reset the counter on success
            self.failed_heartbeats = 0
        except ServerResponseError as e:
            if e.response.status_code in {HTTPStatus.NOT_FOUND, HTTPStatus.GONE, HTTPStatus.CONFLICT}:
                log.error(
                    "Server indicated the task shouldn't be running anymore",
                    detail=e.detail,
                    status_code=e.response.status_code,
                    ti_id=self.id,
                )
                self.process_log.error(
                    "Server indicated the task shouldn't be running anymore. Terminating process",
                    detail=e.detail,
                )
                # kill() drains worker messages while waiting for the process to exit.
                self._terminal_state = SERVER_TERMINATED
                self._pending_terminal_state_msg = None
                self.kill(signal.SIGTERM, force=True, escalation_delay=KILLED_TASK_CLEANUP_TIME)
                self.process_log.error("Task killed!")
            else:
                # If we get any other error, we'll just log it and try again next time
                self._handle_heartbeat_failures(e)
        except Exception as e:
            self._handle_heartbeat_failures(e)

    def _handle_heartbeat_failures(self, exc: Exception):
        """Increment the failed heartbeats counter and kill the process if too many failures."""
        self.failed_heartbeats += 1
        log.warning(
            "Failed to send heartbeat. Will be retried",
            failed_heartbeats=self.failed_heartbeats,
            ti_id=self.id,
            max_retries=MAX_FAILED_HEARTBEATS,
            exc_info=exc,
        )
        # If we've failed to heartbeat too many times, kill the process
        if self.failed_heartbeats >= MAX_FAILED_HEARTBEATS:
            log.error(
                "Too many failed heartbeats; terminating process", failed_heartbeats=self.failed_heartbeats
            )
            self.kill(signal.SIGTERM, force=True)

    @property
    def final_state(self):
        """
        The final state of the TaskInstance.

        If the task reported a state, or the server stopped the task, that state is
        returned whatever the exit code, even if its delivery to the server failed.
        Otherwise it is derived from the exit code: 0 is success, anything else is
        failed or up for retry.

        Not valid before the process has finished.
        """
        if self._terminal_state is not None:
            return self._terminal_state
        if self._exit_code == 0:
            return TaskInstanceState.SUCCESS

        # Any non zero exit code indicates a failure
        # If retries are configured, mark as UP_FOR_RETRY
        # Negative exit codes indicate signal kills (often transient)
        # Positive exit codes can also be transient failures like network issues in a task communicating to
        # external services
        if self._exit_code != 0 and self._should_retry:
            return TaskInstanceState.UP_FOR_RETRY

        return TaskInstanceState.FAILED

    def _handle_request(self, msg: ToSupervisor, log: FilteringBoundLogger, req_id: int) -> None:
        if isinstance(msg, MaskSecret):
            log.debug("Received message from task runner (body omitted)", msg=type(msg))
        else:
            log.debug("Received message from task runner", msg=msg)
        super()._handle_request(msg, log, req_id)

    def _handle_task_state(
        self, msg: TaskState | RetryTask, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        if self._terminal_state != SERVER_TERMINATED:
            self._terminal_state = msg.state
            self._pending_terminal_state_msg = msg
            self._task_end_time_monotonic = time.monotonic()
            self._rendered_map_index = msg.rendered_map_index
        return None, {}

    def _handle_finished_task(
        self, msg: SucceedTask, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._task_end_time_monotonic = time.monotonic()
        self._rendered_map_index = msg.rendered_map_index
        self._send_terminal_state_msg(msg)
        return None, {}

    def _handle_suspended_task(
        self, msg: DeferTask | AwaitInputTask, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._rendered_map_index = msg.rendered_map_index
        self._send_terminal_state_msg(msg)
        if self._terminal_state == TaskInstanceState.AWAITING_INPUT:
            # The server accepted the park. What still runs in the task process (listeners, extra
            # links) gets the same overtime limit as after success, so a listener that hangs
            # cannot hold the worker slot.
            self._task_end_time_monotonic = time.monotonic()
        return None, {}

    def _handle_reschedule_task(
        self, msg: RescheduleTask, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._send_terminal_state_msg(msg)
        return None, {}

    def _handle_skip_downstream_tasks(
        self, msg: SkipDownstreamTasks, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.task_instances.skip_downstream_tasks(self.id, msg)
        return None, {}

    def _handle_set_execution_timeout(
        self, msg: SetExecutionTimeout, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._execution_timeout_seconds = msg.timeout_seconds
        self._arm_execution_timeout()
        return None, {}

    def _arm_execution_timeout(self) -> None:
        # Zero means no timeout, as a zero timedelta does for a Python task.
        if not self._execution_timeout_seconds:
            return
        # A negative timeout has already elapsed, so the task gets only the grace period.
        self._execution_timeout_enforce_at = (
            time.monotonic() + max(self._execution_timeout_seconds, 0.0) + KILLED_TASK_CLEANUP_TIME
        )

    def _handle_set_rendered_fields(
        self, msg: SetRenderedFields, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        try:
            self.client.task_instances.set_rtif(self.id, msg.rendered_fields)
        except ServerResponseError as e:
            # On retry/clear the server replaces the TI id (archiving the old one), so a late RTIF
            # overwrite from finalize() lands on an id that no longer exists. Supervisor kills such
            # a worker when handling 410 heartbeat response. We only need to skip this stale overwrite here.
            if e.response.status_code != HTTPStatus.GONE:
                raise
            log.debug("Skipping RTIF overwrite; task instance archived on retry/clear", ti_id=self.id)
        return None, {}

    def _handle_set_rendered_map_index(
        self, msg: SetRenderedMapIndex, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.task_instances.set_rendered_map_index(self.id, msg.rendered_map_index)
        return None, {}

    def _handle_get_asset_by_name(
        self, msg: GetAssetByName, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_resp = self.client.assets.get(name=msg.name)
        if isinstance(asset_resp, AssetResponse):
            return AssetResult.from_asset_response(asset_resp), {"exclude_unset": True}
        return asset_resp, {}

    def _handle_get_asset_by_uri(
        self, msg: GetAssetByUri, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_resp = self.client.assets.get(uri=msg.uri)
        if isinstance(asset_resp, AssetResponse):
            return AssetResult.from_asset_response(asset_resp), {"exclude_unset": True}
        return asset_resp, {}

    def _handle_get_assets_by_alias(
        self, msg: GetAssetsByAlias, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        resp = self.client.assets.get_by_alias(alias_name=msg.alias_name)
        return resp, {}

    def _handle_get_asset_event_by_asset(
        self, msg: GetAssetEventByAsset, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_event_resp = self.client.asset_events.get(
            uri=msg.uri,
            name=msg.name,
            after=msg.after,
            before=msg.before,
            ascending=msg.ascending,
            limit=msg.limit,
            partition_key=msg.partition_key,
            partition_key_regexp_pattern=msg.partition_key_regexp_pattern,
            extra=msg.extra,
        )
        return AssetEventsResult.from_asset_events_response(asset_event_resp), {"exclude_unset": True}

    def _handle_get_asset_event_by_asset_alias(
        self, msg: GetAssetEventByAssetAlias, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_event_resp = self.client.asset_events.get(
            alias_name=msg.alias_name,
            after=msg.after,
            before=msg.before,
            ascending=msg.ascending,
            limit=msg.limit,
            partition_key=msg.partition_key,
            partition_key_regexp_pattern=msg.partition_key_regexp_pattern,
            extra=msg.extra,
        )
        return AssetEventsResult.from_asset_events_response(asset_event_resp), {"exclude_unset": True}

    def _handle_trigger_dag_run(
        self, msg: TriggerDagRun, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        resp = self.client.dag_runs.trigger(
            msg.dag_id, msg.run_id, msg.conf, msg.logical_date, msg.run_after, msg.reset_dag_run, msg.note
        )
        return resp, {}

    def _handle_update_dag_run_note(
        self, msg: UpdateDagRunNote, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        return handle_update_dag_run_note(self.client, msg)

    def _handle_get_dag_run(self, msg: GetDagRun, log: FilteringBoundLogger, req_id: int) -> RequestResult:
        dr_resp = self.client.dag_runs.get_detail(msg.dag_id, msg.run_id)
        resp = DagRunResult.from_api_response(dr_resp)
        return resp, {}

    def _handle_get_task_reschedule_start_date(
        self, msg: GetTaskRescheduleStartDate, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        resp = self.client.task_instances.get_reschedule_start_date(msg.ti_id, msg.try_number)
        return resp, {}

    def _handle_get_task_breadcrumbs(
        self, msg: GetTaskBreadcrumbs, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        api_resp = self.client.task_instances.get_task_breakcrumbs(
            dag_id=msg.dag_id,
            run_id=msg.run_id,
        )
        resp = TaskBreadcrumbsResult.from_api_response(api_resp)
        return resp, {}

    def _handle_validate_inlets_and_outlets(
        self, msg: ValidateInletsAndOutlets, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        inactive_assets_resp = self.client.task_instances.validate_inlets_and_outlets(msg.ti_id)
        return InactiveAssetsResult.from_inactive_assets_response(inactive_assets_resp), {
            "exclude_unset": True
        }

    def _handle_resend_logging_fd(
        self, msg: ResendLoggingFD, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        if send_fds is not None:
            self._send_new_log_fd(req_id)
            return ResponseSent.ALREADY_SENT
        # Preserve the empty acknowledgment for this no-op when descriptor passing is unavailable.
        return None, {}

    def _handle_create_hitl_detail_payload(
        self, msg: CreateHITLDetailPayload, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        hitl_detail_request = self.client.hitl.add_response(
            ti_id=msg.ti_id,
            options=msg.options,
            subject=msg.subject,
            body=msg.body,
            defaults=msg.defaults,
            params=msg.params,
            multiple=msg.multiple,
            assigned_users=msg.assigned_users,
        )
        return HITLDetailRequestResult.from_api_response(hitl_detail_request), {"exclude_unset": True}

    def _handle_get_dag(self, msg: GetDag, log: FilteringBoundLogger, req_id: int) -> RequestResult:
        dag = self.client.dags.get(
            dag_id=msg.dag_id,
        )
        resp = DagResult.from_api_response(dag)
        return resp, {}

    def _handle_get_task_state_store(
        self, msg: GetTaskStateStore, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        task_store = self.client.task_state_store.get(msg.ti_id, msg.key)
        resp = (
            task_store
            if isinstance(task_store, ErrorResponse)
            else TaskStateStoreResult.from_task_state_store_response(task_store)
        )
        return resp, {}

    def _handle_set_task_state_store(
        self, msg: SetTaskStateStore, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.task_state_store.set(msg.ti_id, msg.key, msg.value, expires_at=msg.expires_at)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_delete_task_state_store(
        self, msg: DeleteTaskStateStore, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.task_state_store.delete(msg.ti_id, msg.key)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_clear_task_state_store(
        self, msg: ClearTaskStateStore, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.task_state_store.clear(msg.ti_id)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_get_asset_state_store_by_name(
        self, msg: GetAssetStateStoreByName, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_store = self.client.asset_state_store.get(msg.key, name=msg.name)
        resp = (
            asset_store
            if isinstance(asset_store, ErrorResponse)
            else AssetStateStoreResult.from_asset_state_store_response(asset_store)
        )
        return resp, {}

    def _handle_get_asset_state_store_by_uri(
        self, msg: GetAssetStateStoreByUri, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        asset_store = self.client.asset_state_store.get(msg.key, uri=msg.uri)
        resp = (
            asset_store
            if isinstance(asset_store, ErrorResponse)
            else AssetStateStoreResult.from_asset_state_store_response(asset_store)
        )
        return resp, {}

    def _handle_set_asset_state_store_by_name(
        self, msg: SetAssetStateStoreByName, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.set(msg.key, msg.value, name=msg.name)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_set_asset_state_store_by_uri(
        self, msg: SetAssetStateStoreByUri, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.set(msg.key, msg.value, uri=msg.uri)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_delete_asset_state_store_by_name(
        self, msg: DeleteAssetStateStoreByName, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.delete(msg.key, name=msg.name)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_delete_asset_state_store_by_uri(
        self, msg: DeleteAssetStateStoreByUri, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.delete(msg.key, uri=msg.uri)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_clear_asset_state_store_by_name(
        self, msg: ClearAssetStateStoreByName, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.clear(name=msg.name)
        resp = OKResponse(ok=True)
        return resp, {}

    def _handle_clear_asset_state_store_by_uri(
        self, msg: ClearAssetStateStoreByUri, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.client.asset_state_store.clear(uri=msg.uri)
        resp = OKResponse(ok=True)
        return resp, {}

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[ActivitySubprocess]]] = {
        **WatchedSubprocess._get_shared_request_handlers(
            DeleteVariable,
            DeleteXCom,
            GetConnection,
            GetDRCount,
            GetDagRunState,
            GetHITLDetailResponse,
            GetPrevSuccessfulDagRun,
            GetPreviousDagRun,
            GetPreviousTI,
            GetTICount,
            GetTaskStates,
            GetVariable,
            GetVariableKeys,
            GetXCom,
            GetXComCount,
            GetXComSequenceItem,
            GetXComSequenceSlice,
            MaskSecret,
            PutVariable,
            SetXCom,
        ),
        **dict(
            [
                register_request_method(AwaitInputTask, _handle_suspended_task),
                register_request_method(ClearAssetStateStoreByName, _handle_clear_asset_state_store_by_name),
                register_request_method(ClearAssetStateStoreByUri, _handle_clear_asset_state_store_by_uri),
                register_request_method(ClearTaskStateStore, _handle_clear_task_state_store),
                register_request_method(CreateHITLDetailPayload, _handle_create_hitl_detail_payload),
                register_request_method(DeferTask, _handle_suspended_task),
                register_request_method(
                    DeleteAssetStateStoreByName, _handle_delete_asset_state_store_by_name
                ),
                register_request_method(DeleteAssetStateStoreByUri, _handle_delete_asset_state_store_by_uri),
                register_request_method(DeleteTaskStateStore, _handle_delete_task_state_store),
                register_request_method(GetAssetByName, _handle_get_asset_by_name),
                register_request_method(GetAssetByUri, _handle_get_asset_by_uri),
                register_request_method(GetAssetEventByAsset, _handle_get_asset_event_by_asset),
                register_request_method(GetAssetEventByAssetAlias, _handle_get_asset_event_by_asset_alias),
                register_request_method(GetAssetsByAlias, _handle_get_assets_by_alias),
                register_request_method(GetAssetStateStoreByName, _handle_get_asset_state_store_by_name),
                register_request_method(GetAssetStateStoreByUri, _handle_get_asset_state_store_by_uri),
                register_request_method(GetDag, _handle_get_dag),
                register_request_method(GetDagRun, _handle_get_dag_run),
                register_request_method(GetTaskBreadcrumbs, _handle_get_task_breadcrumbs),
                register_request_method(GetTaskRescheduleStartDate, _handle_get_task_reschedule_start_date),
                register_request_method(GetTaskStateStore, _handle_get_task_state_store),
                register_request_method(RescheduleTask, _handle_reschedule_task),
                register_request_method(ResendLoggingFD, _handle_resend_logging_fd),
                register_request_method(RetryTask, _handle_task_state),
                register_request_method(SetAssetStateStoreByName, _handle_set_asset_state_store_by_name),
                register_request_method(SetAssetStateStoreByUri, _handle_set_asset_state_store_by_uri),
                register_request_method(SetRenderedFields, _handle_set_rendered_fields),
                register_request_method(SetRenderedMapIndex, _handle_set_rendered_map_index),
                register_request_method(SetTaskStateStore, _handle_set_task_state_store),
                register_request_method(SkipDownstreamTasks, _handle_skip_downstream_tasks),
                register_request_method(SetExecutionTimeout, _handle_set_execution_timeout),
                register_request_method(SucceedTask, _handle_finished_task),
                register_request_method(TaskState, _handle_task_state),
                register_request_method(TriggerDagRun, _handle_trigger_dag_run),
                register_request_method(UpdateDagRunNote, _handle_update_dag_run_note),
                register_request_method(ValidateInletsAndOutlets, _handle_validate_inlets_and_outlets),
            ]
        ),
    }

    def _send_new_log_fd(self, req_id: int) -> None:
        if send_fds is None:
            raise RuntimeError("send_fds is not available on this platform")
        child_logs, read_logs = socketpair()

        target_loggers: tuple[FilteringBoundLogger, ...] = (self.process_log,)
        if self.subprocess_logs_to_stdout:
            target_loggers += (log,)

        self.selector.register(
            read_logs,
            selectors.EVENT_READ,
            make_buffered_socket_reader(
                process_log_messages_from_subprocess(target_loggers), on_close=self._on_socket_closed
            ),
        )
        # We don't explicitly close the old log socket, that will get handled for us if/when the other end is
        # closed (such as `sudo` would do for us automatically.) This also means that this feature _can_ be
        # used outside of a exec context if it is useful, as we can then have multiple things sending us logs,
        # such as the task process and it's launched subprocess.

        frame = _ResponseFrame(id=req_id, body=SentFDs(fds=[child_logs.fileno()]).model_dump())
        send_fds(self.stdin, [frame.as_bytes()], [child_logs.fileno()])
        child_logs.close()  # Close this end now.


@functools.lru_cache(maxsize=1)
def in_process_api_server():
    from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI

    # Its only caller is this process's own client, so it never needs older API versions.
    return InProcessExecutionAPI(only_version=API_VERSION, serve_while_debugger_paused=True)


_IN_PROCESS_RESPONSE_SINK: ContextVar[deque[BaseModel | None] | None] = ContextVar(
    "in_process_response_sink", default=None
)
"""Where :meth:`InProcessTestSupervisor.send_msg` must deliver the response it is about to send.

Only :meth:`InProcessSupervisorComms.send` sets it, and it gets a fresh sink per call, so a response
can never reach a caller other than the one that is waiting for it. When no sink is set, the request
came over the socket from a child process (read by the thread started in
``_setup_subprocess_socket``) and is answered on the socket instead.

Whether a sink is set depends on the call, not the thread, so the sink must not be replaced with a
thread-identity check: handling a child's ``GetVariable``/``GetConnection`` on the socket thread calls
``mask_secret``, which re-enters :meth:`InProcessSupervisorComms.send` on that same thread. The nested
``MaskSecret`` response lands in the nested sink, which is reset before the outer response is written
to the socket.
"""


@functools.cache
def _has_per_request_server_context() -> bool:
    """
    Whether the installed airflow-core has ``airflow.process_context``.

    An older core decides from the presence of ``task_runner.SUPERVISOR_COMMS`` alone, so the
    attribute has to go while a request is served there.
    """
    return importlib.util.find_spec("airflow.process_context") is not None


@attrs.define(kw_only=True)
class InProcessSupervisorComms:
    """In-process communication handler that returns each response directly to its caller."""

    log: FilteringBoundLogger = attrs.field(repr=False, factory=structlog.get_logger)
    supervisor: InProcessTestSupervisor

    def send(self, msg: BaseModel) -> BaseModel | None:
        """
        Send a request to the supervisor and return its response.

        Safe to call from several threads: each call gets its own response sink, and the comms are
        hidden from the code serving the request only (``task_runner.hide_supervisor_comms``). With an
        airflow-core from before ``airflow.process_context`` they are removed for the whole process
        instead, as before, so there only one thread of a task may make SDK calls at a time.
        """
        from airflow.sdk.execution_time.task_runner import hide_supervisor_comms

        self.log.debug("Sending request", msg=msg)
        hidden_comms = (
            hide_supervisor_comms() if _has_per_request_server_context() else set_supervisor_comms(None)
        )

        responses: deque[BaseModel | None] = deque()
        token = _IN_PROCESS_RESPONSE_SINK.set(responses)
        try:
            with hidden_comms:
                self.supervisor._handle_request(msg, log, 0)  # type: ignore[arg-type]
        finally:
            _IN_PROCESS_RESPONSE_SINK.reset(token)

        return responses.popleft() if responses else None

    async def asend(self, msg: BaseModel):
        """
        Send a request to the supervisor without blocking the event loop.

        ``_handle_request`` is synchronous and in-process (no actual socket I/O), so this simply
        mirrors :meth:`send` under an ``async def`` for callers (e.g. IterableOperator's checkpoint
        reads/writes via the Task State Store) that require an awaitable ``asend``.
        """
        return self.send(msg)


@attrs.define
class TaskRunResult:
    """Result of running a task via ``InProcessTestSupervisor``."""

    ti: RuntimeTI
    state: str
    msg: BaseModel | None
    error: BaseException | None


@attrs.define(kw_only=True)
class InProcessTestSupervisor(ActivitySubprocess):
    """A supervisor that runs tasks in-process for easier testing."""

    comms: InProcessSupervisorComms = attrs.field(init=False)

    stdin: socket = attrs.field(init=False)

    class _Client(Client):
        def request(self, *args, **kwargs):
            # Bypass the tenacity retries!
            kwargs["retry"] = False
            return super().request(*args, **kwargs)

    def _check_subprocess_exit(
        self, raise_on_timeout: bool = False, expect_signal: None | int = None
    ) -> int | None:
        # InProcessSupervisor has no subprocess, so we don't need to poll anything. This is called from
        # _handle_socket_comms, so we need to override it
        return None

    def _handle_socket_comms(self):
        while self._open_sockets:
            self._service_subprocess(1.0)

    @contextlib.contextmanager
    def _setup_subprocess_socket(self):
        thread = threading.Thread(target=self._handle_socket_comms, daemon=True)

        requests, child_sock = socketpair()

        self._open_sockets[requests] = "requests"
        self.stdin = requests

        self.selector.register(
            requests,
            selectors.EVENT_READ,
            length_prefixed_frame_reader(self.handle_requests(log), on_close=self._on_socket_closed),
        )
        os.set_inheritable(child_sock.fileno(), True)
        os.environ["__AIRFLOW_SUPERVISOR_FD"] = str(child_sock.fileno())

        try:
            thread.start()
            yield child_sock
        finally:
            requests.close()
            child_sock.close()
            self._on_socket_closed(requests)
            thread.join(0)
            os.environ.pop("__AIRFLOW_SUPERVISOR_FD", None)

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        what: TaskInstance,
        task,
        logger: FilteringBoundLogger | None = None,
        client: Client | None = None,
        **kwargs,
    ) -> TaskRunResult:
        """
        Run a task in-process without spawning a new child process.

        This bypasses the standard `ActivitySubprocess.start()` behavior, which expects
        to launch a subprocess and communicate via stdin/stdout. Instead, it constructs
        the `RuntimeTaskInstance` directly — useful in contexts like `dag.test()` where the
        Dag is already parsed in memory.

        Supervisor state and communications are simulated in-memory via `InProcessSupervisorComms`.

        :param client: optional Execution-API client to use. Defaults to the DB-backed
            in-process API server; pass an in-memory/dry-run client to run without a metadata DB.
        """
        # Create supervisor instance
        supervisor = cls(
            id=what.id,
            pid=os.getpid(),  # Use current process
            process=psutil.Process(),  # Current process
            process_log=logger or structlog.get_logger(logger_name="task").bind(),
            client=client if client is not None else cls._api_client(task.dag, what.id),
            **kwargs,
        )

        from airflow.sdk.execution_time.task_runner import (
            RuntimeTaskInstance,
            check_xcom_backend_supports_loops,
            finalize,
            run,
        )

        check_xcom_backend_supports_loops(task.dag)
        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)
        with set_supervisor_comms(supervisor.comms):
            supervisor.ti = what  # type: ignore[assignment]

            # We avoid calling `task_runner.startup()` because we are already inside a
            # parsed Dag file (e.g. via dag.test()).
            # In normal execution, `startup()` parses the Dag based on info in a `StartupDetails` message.
            # By directly constructing the `RuntimeTaskInstance`,
            #   we skip re-parsing (`task_runner.parse()`) and avoid needing to set Dag Bundle config
            #   and run the task in-process.
            start_date = datetime.now(tz=UTC)
            ti_context = supervisor.client.task_instances.start(supervisor.id, supervisor.pid, start_date)

            ti = RuntimeTaskInstance.model_construct(
                **what.model_dump(exclude_unset=True),
                task=task,
                _ti_context_from_server=ti_context,
                max_tries=ti_context.max_tries,
                start_date=start_date,
                state=TaskInstanceState.RUNNING,
            )

            # Create a socketpair preemptively, in case the task process runs VirtualEnv operator or run_as_user
            # In-process runs skip task_runner.main() and startup(), which open the Pre Execute group that
            # run() closes and bind these identifiers onto every task log line.
            with (
                supervisor._setup_subprocess_socket(),
                structlog.contextvars.bound_contextvars(
                    ti_id=str(what.id),
                    dag_id=what.dag_id,
                    task_id=what.task_id,
                    run_id=what.run_id,
                    try_number=what.try_number,
                    map_index=what.map_index,
                ),
            ):
                context = ti.get_template_context()
                log = structlog.get_logger(logger_name="task")
                log.info("::group::Pre Execute")

                state, msg, error = run(ti, context, log)
                context["exception"] = error
                try:
                    finalize(ti, state, context, log, error)
                finally:
                    # In the normal subprocess model, the supervisor reports pending outcomes after
                    # the child exits; in-process execution must do this even if finalization raises.
                    supervisor.update_task_state_if_needed()

        return TaskRunResult(ti=ti, state=state, msg=msg, error=error)

    @staticmethod
    def _api_client(dag=None, attempt_id: UUID | None = None):
        api = in_process_api_server()
        from airflow.api_fastapi.common.dagbag import dag_bag_from_app

        if dag is not None:
            from airflow.models.dagbag import DBDagBag

            # This is needed since the Execution API server uses the DBDagBag in its "state".
            # This `app.state.dag_bag` is used to get some Dag properties like `fail_fast`.
            dag_bag = DBDagBag()

            api.app.dependency_overrides[dag_bag_from_app] = lambda: dag_bag
        else:
            api.app.dependency_overrides.pop(dag_bag_from_app, None)

        client = InProcessTestSupervisor._Client(
            base_url=None,
            token="",
            dry_run=True,
            transport=api.transport,
        )
        if attempt_id is not None:
            client.headers["X-Airflow-In-Process-Attempt-Id"] = str(attempt_id)
        # Mypy is wrong -- the setter accepts a string on the property setter! `URLType = URL | str`
        client.base_url = "http://in-process.invalid./"
        return client

    def send_msg(
        self, msg: BaseModel | None, request_id: int, error: ErrorResponse | None = None, **dump_opts
    ):
        """Deliver the response in-process, or over the socket when the request came from there."""
        sink = _IN_PROCESS_RESPONSE_SINK.get()
        if sink is None:
            # A real child process (a virtualenv operator's, say) sent this request over the socket
            # set up by `_setup_subprocess_socket`. It is blocked reading a response frame, so
            # anything queued in-process would never reach it.
            super().send_msg(msg, request_id, error=error, **dump_opts)
            return
        sink.append(msg)

    @classmethod
    def run_trigger_in_process(cls, *, trigger, ti, timeout: float | None = None):
        """
        Run a trigger in-process for testing, similar to how we run tasks.

        This creates a minimal supervisor instance specifically for trigger execution
        and ensures the trigger has access to SUPERVISOR_COMMS for connection access.
        """
        # Create a minimal supervisor instance for trigger execution
        supervisor = cls(
            id=ti.id,
            pid=os.getpid(),  # Use current process
            process=psutil.Process(),  # Current process - note the underscore prefix
            process_log=structlog.get_logger(logger_name="task").bind(),
            client=cls._api_client(),
        )

        supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)

        # Run the trigger with supervisor comms available
        with set_supervisor_comms(supervisor.comms):
            # Run the trigger's async generator and get the first event
            import asyncio

            async def _run_trigger():
                deadline = asyncio.timeout(timeout)
                try:
                    if timeout is not None and timeout <= 0:
                        raise TaskDeferralTimeout("Trigger deadline expired")
                    async with deadline, aclosing(trigger.run()) as events:
                        return await anext(events, None)
                except TimeoutError as error:
                    if deadline.expired():
                        raise TaskDeferralTimeout("Trigger deadline expired") from error
                    raise
                except (KeyboardInterrupt, asyncio.CancelledError):
                    # asyncio.run cancels the pending coroutine when SIGINT interrupts the event loop.
                    with suppress(Exception, asyncio.CancelledError):
                        await asyncio.wait_for(
                            trigger.on_kill(),
                            timeout=conf.getint("triggerer", "on_kill_timeout", fallback=30),
                        )
                    raise
                finally:
                    with suppress(Exception):
                        await trigger.cleanup()

            return asyncio.run(_run_trigger())

    @property
    def final_state(self):
        """Override to use in-process comms."""
        # Since we're running in-process, we don't have a final state until the task has finished.
        # We also don't have a process exit code to determine success/failure.
        return self._terminal_state


@contextmanager
def set_supervisor_comms(temp_comms):
    """
    Temporarily override `SUPERVISOR_COMMS` in the `task_runner` module.

    This is used to simulate task-runner ↔ supervisor communication in-process,
    by injecting a test Comms implementation (e.g. `InProcessSupervisorComms`)
    in place of the real inter-process communication layer.

    Some parts of the code (e.g. models.Variable.get) ask `task_runner.get_supervisor_comms()`, in
    airflow-core through `airflow.process_context.should_use_task_sdk_api_path()`, to determine if the code
    is running in a Task SDK execution context. That reads the comms set here, so this override ensures
    those code paths behave correctly during in-process tests.
    """
    from airflow.sdk.execution_time import task_runner

    sentinel = object()
    old = getattr(task_runner, "SUPERVISOR_COMMS", sentinel)

    if temp_comms is not None:
        task_runner.SUPERVISOR_COMMS = temp_comms
    elif old is not sentinel:
        delattr(task_runner, "SUPERVISOR_COMMS")

    try:
        yield
    finally:
        if old is sentinel:
            if hasattr(task_runner, "SUPERVISOR_COMMS"):
                delattr(task_runner, "SUPERVISOR_COMMS")
        else:
            task_runner.SUPERVISOR_COMMS = old


def run_task_in_process(ti: TaskInstance, task, client: Client | None = None) -> TaskRunResult:
    """
    Run a task in-process for testing.

    :param client: optional Execution-API client (e.g. an in-memory/dry-run client to run
        without a metadata DB). Defaults to the DB-backed in-process API server.
    """
    # Run the task
    return InProcessTestSupervisor.start(what=ti, task=task, client=client)


# Sockets, even the `.makefile()` function don't correctly do line buffering on reading. If a chunk is read
# and it doesn't contain a new line character, `.readline()` will just return the chunk as is.
#
# This returns a callback suitable for attaching to a `selector` that reads in to a buffer, and yields lines
# to a (sync) generator
def make_buffered_socket_reader(
    gen: Generator[None, bytes | bytearray, None],
    *,
    data: bytes = b"",
    on_close: Callable[[socket], None],
    buffer_size: int = 4096,
):
    buffer = bytearray(data)  # This will hold our accumulated binary data
    read_buffer = bytearray(buffer_size)  # Temporary buffer for each read

    # We need to start up the generator to get it to the point it's at waiting on the yield
    next(gen)

    def process(buffer: bytearray) -> bytearray:
        # We could have read multiple lines in one go, yield them all
        while (newline_pos := buffer.find(b"\n")) != -1:
            line = buffer[: newline_pos + 1]
            gen.send(line)
            buffer = buffer[newline_pos + 1 :]  # Update the buffer with remaining data
        return buffer

    # Flush any complete lines that arrived before the selector was running.
    with contextlib.suppress(StopIteration):
        buffer = process(buffer)

    def cb(sock: socket):
        nonlocal buffer, read_buffer
        # Read up to `buffer_size` bytes of data from the socket
        n_received = sock.recv_into(read_buffer)

        if not n_received:
            # If no data is returned, the connection is closed. Return whatever is left in the buffer
            if len(buffer):
                with suppress(StopIteration):
                    gen.send(buffer)
                # EOF can be seen again (e.g. by a select taken before the socket was drained).
                buffer = bytearray()
            return False

        buffer.extend(read_buffer[:n_received])
        try:
            buffer = process(buffer)
        except StopIteration:
            return False

        return True

    return cb, on_close


def length_prefixed_frame_reader(
    gen: Generator[None, _RequestFrame, None], on_close: Callable[[socket], None]
):
    length_needed: int | None = None
    # Accumulates the 4-byte length header across selector callbacks; stream
    # sockets may return fewer than the requested 4 bytes in a single recv.
    header_buffer = bytearray()
    # This will hold our accumulated/partial binary frame if it doesn't come in a single read
    buffer: memoryview | None = None
    # position in the buffer to store next read
    pos = 0
    decoder = msgspec.msgpack.Decoder[_RequestFrame](_RequestFrame)

    # We need to start up the generator to get it to the point it's at waiting on the yield
    next(gen)

    def cb(sock: socket):
        nonlocal buffer, length_needed, pos, header_buffer

        if length_needed is None:
            chunk = sock.recv(4 - len(header_buffer))
            if not chunk:
                return False
            header_buffer.extend(chunk)
            if len(header_buffer) < 4:
                return True

            length_needed = int.from_bytes(header_buffer, byteorder="big")
            buffer = memoryview(bytearray(length_needed))
            header_buffer = bytearray()
        if length_needed and buffer:
            n = sock.recv_into(buffer[pos:])
            if n == 0:
                # EOF
                return False
            pos += n

            if pos >= length_needed:
                request = decoder.decode(buffer)
                buffer = None
                pos = 0
                length_needed = None
                try:
                    gen.send(request)
                except StopIteration:
                    return False
        return True

    return cb, on_close


def process_log_messages_from_subprocess(
    loggers: tuple[FilteringBoundLogger, ...],
) -> Generator[None, bytes | bytearray, None]:
    from structlog.stdlib import NAME_TO_LEVEL

    loggers = tuple(
        reconfigure_logger(
            log,
            structlog.processors.CallsiteParameterAdder,
            # We need these logger to print _everything_ they are given. The subprocess itself does the level
            # filtering.
            level_override=logging.NOTSET,
        )
        for log in loggers
    )

    while True:
        # Generator receive syntax, values are "sent" in  by the `make_buffered_socket_reader` and returned to
        # the yield.
        line = yield

        try:
            event = msgspec.json.decode(line)
        except Exception:
            log.exception("Malformed json log line", line=line)
            continue

        if ts := event.get("timestamp"):
            # We use msgspec to decode the timestamp as it does it orders of magnitude quicker than
            # datetime.strptime cn
            try:
                event["timestamp"] = msgspec.json.decode(f'"{ts}"', type=datetime)
            except msgspec.DecodeError:
                # The subprocess sends the timestamp field, and msgspec cannot always parse its value. For
                # example, user code can call self.log.info("...", timestamp=1697190085).
                # An uncaught DecodeError would stop the task supervisor before it reports the
                # task state, or stop the whole Dag processor during Dag parsing. Moving the value to
                # invalid_timestamp lets MaybeTimeStamper add the time the supervisor received the line.
                event["invalid_timestamp"] = event.pop("timestamp")

        if exc := event.pop("exception", None):
            event["error_detail"] = exc

        if level := NAME_TO_LEVEL.get(event.pop("level")):
            msg = event.pop("event", None) or ""
            for target in loggers:
                _log_to_target(target, level, msg, **event)


def _log_to_target(target: FilteringBoundLogger, level: int, msg: str, **event) -> None:
    try:
        target.log(level, msg, **event)
    except ValueError as e:
        if "closed file" not in str(e):
            raise
        log.debug("Dropped log line for closed logger handle", level=level, logger=event.get("logger"))


def forward_to_log(
    target_loggers: tuple[FilteringBoundLogger, ...], logger: str, level: int, *, stream: TextIO | None = None
) -> Generator[None, bytes | bytearray, None]:
    while True:
        line = yield
        if stream is not None:
            stream.write(line.decode("utf-8", errors="replace"))
            stream.flush()
        # Strip off new line
        line = line.rstrip()
        try:
            msg = line.decode("utf-8", errors="replace")
        except UnicodeDecodeError:
            msg = line.decode("ascii", errors="replace")
        for log in target_loggers:
            _log_to_target(log, level, msg, logger=logger)


def ensure_secrets_backend_loaded() -> list[BaseSecretsBackend]:
    """
    Initialize secrets backend with auto-detected context.

    Detection strategy:
    1. SUPERVISOR_COMMS exists and is set → client chain (ExecutionAPISecretsBackend)
    2. _AIRFLOW_PROCESS_CONTEXT=server env var → server chain (MetastoreBackend)
    3. Neither → fallback chain (only env vars + external backends, no MetastoreBackend)

    Client contexts: task runner in worker (has SUPERVISOR_COMMS), triggerer runner subprocess (set _AIRFLOW_PROCESS_CONTEXT=client)
    Server contexts: API server, scheduler, triggerer supervisor (set _AIRFLOW_PROCESS_CONTEXT=server)
    Fallback contexts: supervisor, unknown contexts (no SUPERVISOR_COMMS, no env var)

    The fallback chain ensures supervisor can use external secrets (AWS Secrets Manager,
    Vault, etc.) while falling back to API client, without trying MetastoreBackend.
    """
    import os

    from airflow.sdk.configuration import ensure_secrets_loaded
    from airflow.sdk.execution_time.secrets import DEFAULT_SECRETS_SEARCH_PATH_WORKERS

    # 1. Check for client context (SUPERVISOR_COMMS)
    if _supervisor_comms() is not None:
        # Client context: task runner with SUPERVISOR_COMMS
        return ensure_secrets_loaded(default_backends=DEFAULT_SECRETS_SEARCH_PATH_WORKERS)

    # 2. Check for explicit server context
    if os.environ.get("_AIRFLOW_PROCESS_CONTEXT") == "server":
        # Server context: API server, scheduler, triggerer
        # uses the default server list
        return ensure_secrets_loaded()

    # 3. Fallback for unknown contexts (supervisor, etc.)
    # Only env vars + external backends from config, no MetastoreBackend, no ExecutionAPISecretsBackend
    fallback_backends = [
        "airflow.secrets.environment_variables.EnvironmentVariablesBackend",
    ]
    return ensure_secrets_loaded(default_backends=fallback_backends)


def _configure_logging(log_path: str, client: Client) -> tuple[FilteringBoundLogger, BinaryIO | TextIO]:
    # If we are told to write logs to a file, redirect the task logger to it. Make sure we append to the
    # file though, otherwise when we resume we would lose the logs from the start->deferral segment if it
    # lands on the same node as before.
    from airflow.sdk.log import init_log_file, logging_processors

    log_file_descriptor: BinaryIO | TextIO | None = None

    log_file = init_log_file(log_path)

    json_logs = True
    if json_logs:
        log_file_descriptor = log_file.open("ab")
        underlying_logger: WrappedLogger = structlog.BytesLogger(cast("BinaryIO", log_file_descriptor))
    else:
        log_file_descriptor = log_file.open("a", buffering=1)
        underlying_logger = structlog.WriteLogger(cast("TextIO", log_file_descriptor))

    with _remote_logging_conn(client):
        processors = logging_processors(json_output=json_logs)
    logger = structlog.wrap_logger(underlying_logger, processors=processors, logger_name="task").bind()

    return logger, log_file_descriptor


def _redact_loop_decision(
    decision: LoopDecisionPayload | None, log: FilteringBoundLogger
) -> LoopDecisionPayload | None:
    """
    Mask a loop gate's reason, then cut it to the byte limit, before it is stored and shown in the UI.

    The supervisor holds every value the task registered with ``MaskSecret``, so it masks the reason
    of a gate written in any language. Masking runs first, so a secret that crosses the limit is masked
    whole and no fragment of it survives the cut.
    """
    if decision is None or decision.reason is None:
        return decision
    reason = str(redact(decision.reason))
    # Imported here: the module loads the authoring classes, which the supervisor otherwise never needs.
    from airflow.sdk.definitions._internal.loop import LOOP_DECISION_REASON_MAX_BYTES

    # A language SDK runtime is not told the limit, and a mask longer than the secret it hides can push
    # a reason past it. Cutting here keeps the API server from rejecting the gate.
    encoded = reason.encode()
    if len(encoded) > LOOP_DECISION_REASON_MAX_BYTES:
        log.warning(
            "Loop decision reason exceeds the byte limit and is cut to it",
            reason_bytes=len(encoded),
            max_reason_bytes=LOOP_DECISION_REASON_MAX_BYTES,
        )
        reason = encoded[:LOOP_DECISION_REASON_MAX_BYTES].decode(errors="ignore")
    if reason == decision.reason:
        return decision
    return decision.model_copy(update={"reason": reason})


def _fail_task_before_runtime(
    *, ti: TaskInstance, client: Client, logger: FilteringBoundLogger, error: TaskLaunchError
) -> int:
    """
    Fail *ti* with *error*'s message, for a task whose runtime could not be launched.

    Starts the task instance, writes the message to the task log and the supervisor log, reports the
    task as up for retry or failed with the message as its reason, and uploads the task log. A
    retryable *error* puts the task up for retry while it has retries left. Returns the process exit
    code, 1.
    """
    from airflow.sdk.log import upload_to_remote

    try:
        ti_context = client.task_instances.start(ti.id, os.getpid(), datetime.now(tz=UTC))
    except Exception as e:
        if _is_start_rejected_as_cleared(e):
            logger.info(_START_REJECTED_AS_CLEARED_MESSAGE)
            return 1
        raise

    reason = str(redact(str(error)))
    log.warning("Cannot launch the task's runtime", ti_id=str(ti.id), reason=reason)
    logger.error(
        "Cannot launch the task's runtime",
        reason=reason,
        exc_info=error if error.__cause__ is not None else None,
    )
    try:
        end_date = datetime.now(tz=UTC)
        try:
            if error.retryable and ti_context.should_retry:
                client.task_instances.retry(
                    ti.id, end_date=end_date, rendered_map_index=None, retry_reason=reason[:500]
                )
            else:
                client.task_instances.finish(
                    id=ti.id,
                    state=TerminalStateNonSuccess.FAILED,
                    when=end_date,
                    rendered_map_index=None,
                    retry_reason=reason[:500],
                )
        except ServerResponseError as e:
            if e.response.status_code != HTTPStatus.CONFLICT:
                raise
            logger.info("Server rejected task outcome with a conflict. Discarding task outcome.")
    finally:
        try:
            with _remote_logging_conn(client):
                upload_to_remote(logger, ti)  # type: ignore[arg-type]
        except Exception:
            logger.exception("Failed to upload remote logs", ti_id=ti.id)
    return 1


def supervise_task(
    *,
    ti: TaskInstance,
    bundle_info: BundleInfo,
    dag_rel_path: str | os.PathLike[str],
    token: str,
    server: str | None = None,
    dry_run: bool = False,
    log_path: str | None = None,
    subprocess_logs_to_stdout: bool = False,
    client: Client | None = None,
    sentry_integration: str = "",
) -> int:
    """
    Run a single task execution to completion.

    :param ti: The task instance to run.
    :param bundle_info: Information of the Dag bundle to use for this task instance.
    :param dag_rel_path: The file path to the Dag.
    :param token: Authentication token for the API client.
    :param server: Base URL of the API server.
    :param dry_run: If True, execute without actual task execution (simulate run).
    :param log_path: Path to write logs, if required.
    :param subprocess_logs_to_stdout: Should task logs also be sent to stdout via the main logger.
    :param client: Optional preconfigured client for communication with the server (Mostly for tests).
    :param sentry_integration: If the executor has a Sentry integration, import
        path to a callable to initialize it (empty means no integration).
    :return: Exit code of the process, or 0 for a task that stopped to wait for input, whose
        process may have been ended in overtime.
    :raises ValueError: If server URL is empty or invalid.
    :raises InvalidCoordinatorError: If the coordinator for the task is not
        configured correctly.
    """
    _make_process_nondumpable()

    from airflow.sdk._shared.secrets_masker import reset_secrets_masker
    from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_QUEUE

    if not client:
        if dry_run and server:
            raise ValueError(f"Can only specify one of {server=} or {dry_run=}")

        if not dry_run:
            if not server:
                raise ValueError(
                    "Invalid execution API server URL. Please ensure that a valid URL is configured."
                )

            try:
                parsed_url = urlparse(server)
            except Exception as e:
                raise ValueError(
                    f"Invalid execution API server URL '{server}': {e}. "
                    "Please ensure that a valid URL is configured."
                ) from e

            if parsed_url.scheme not in ("http", "https"):
                raise ValueError(
                    f"Invalid execution API server URL '{server}': "
                    "URL must use http:// or https:// scheme. "
                    "Please ensure that a valid URL is configured."
                )

            if not parsed_url.netloc:
                raise ValueError(
                    f"Invalid execution API server URL '{server}': "
                    "URL must include a valid host. "
                    "Please ensure that a valid URL is configured."
                )

    if not dag_rel_path:
        raise ValueError("dag_path is required")

    try:
        coordinator = get_coordinator_manager().for_queue(ti.queue or DEFAULT_QUEUE)
    except:
        log.exception(
            "Failed to initialize coordinator for task",
            dag_id=ti.dag_id,
            task_id=ti.task_id,
            queue=ti.queue,
        )
        raise

    with _ensure_client(server, token, client=client, dry_run=dry_run) as client:
        start = time.monotonic()

        # TODO: Use logging providers to handle the chunked upload for us etc.
        logger: FilteringBoundLogger | None = None
        log_file_descriptor: BinaryIO | TextIO | None = None
        if log_path:
            logger, log_file_descriptor = _configure_logging(log_path, client)
            logger = logger.bind(ti_id=str(ti.id))

        backends = ensure_secrets_backend_loaded()
        log.info(
            "Secrets backends loaded for worker",
            count=len(backends),
            backend_classes=[type(b).__name__ for b in backends],
        )

        reset_secrets_masker()

        try:
            result = coordinator.execute_task(
                what=ti,
                dag_rel_path=dag_rel_path,
                bundle_info=bundle_info,
                client=client,
                logger=logger,
                sentry_integration=sentry_integration,
                subprocess_logs_to_stdout=subprocess_logs_to_stdout,
            )
            end = time.monotonic()
            log.info(
                "Workload finished",
                workload_type="ExecuteTask",
                workload_id=str(ti.id),
                exit_code=result.exit_code,
                duration=end - start,
                final_state=result.final_state,
            )
            if result.final_state == TaskInstanceState.AWAITING_INPUT:
                # A parked task did not fail, even when its process was stopped in overtime.
                # Executors that read this exit code must not report the task as failed.
                return 0
            return result.exit_code
        except TaskLaunchError as e:
            return _fail_task_before_runtime(
                ti=ti,
                client=client,
                logger=logger or structlog.get_logger(logger_name="task").bind(),
                error=e,
            )
        except httpx2.RequestError as e:
            if logger is not None:
                logger.info("::endgroup::")
                logger.error(
                    "Could not reach the Execution API server. Verify the `[core] "
                    "execution_api_server_url` (or `[api] base_url`) setting points at a reachable "
                    "Airflow API server.",
                    server=server,
                    error=str(e),
                )
            raise
        finally:
            if log_path and log_file_descriptor:
                log_file_descriptor.close()
            provider = trace.get_tracer_provider()
            if hasattr(provider, "force_flush"):
                provider.force_flush(timeout_millis=5000)  # upper bound, not a fixed wait


def supervise(**kwargs) -> int:
    """
    Call ``supervise_task()`` with a deprecation warning.

    This wrapper exists for backward compatibility with provider packages that may import ``supervise`` directly.

    .. deprecated::
        Use :func:`supervise_task` instead.
    """
    import warnings

    warnings.warn(
        "supervise() is deprecated, use supervise_task() instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return supervise_task(**kwargs)
