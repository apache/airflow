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
"""Supervised execution of callback workloads."""

from __future__ import annotations

import inspect
import os
import signal
import sys
import time
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, BinaryIO, ClassVar, Literal, Protocol, cast
from uuid import UUID

import attrs
import structlog
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from airflow.sdk._shared.module_loading import (
    UNUSUAL_MODULE_PREFIX,
    accepts_context,
    accepts_keyword_args,
    get_unique_dag_module_name,
)
from airflow.sdk._shared.observability.metrics import stats
from airflow.sdk.api.datamodels._generated import (
    BundleInfo,
    CallbackTerminalState,
    DagCallbackContext,
    EmailCallbackContext,
    TaskCallbackContext,
)
from airflow.sdk.bases.notifier import BaseNotifier
from airflow.sdk.execution_time.comms import (
    DagRunResult,
    DeleteVariable,
    GetConnection,
    GetDagRun,
    GetPreviousDagRun,
    GetPreviousTI,
    GetPrevSuccessfulDagRun,
    GetTaskStates,
    GetTICount,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    MaskSecret,
    PrevSuccessfulDagRunResult,
    PutVariable,
    ToSupervisor,
    ToTask,
    _ResponseFrame,
)
from airflow.sdk.execution_time.context import (
    build_deadline_callback_context,
    convert_stored_callback_context,
    render_callback_kwargs,
)
from airflow.sdk.execution_time.supervisor import (
    MIN_HEARTBEAT_INTERVAL,
    SOCKET_CLEANUP_TIMEOUT,
    WatchedSubprocess,
    _ensure_client,
    _import_task_runner_before_fork,
    _make_process_nondumpable,
    _register_request_handler,
    _should_use_exec,
    register_request_method,
)

if TYPE_CHECKING:
    from typing import Self

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.execution_time.supervisor import RequestHandler, RequestResult

    # Core (airflow.executors.workloads.base.BundleInfo) and SDK (airflow.sdk.api.datamodels._generated.BundleInfo)
    # are structurally identical, but MyPy treats them as different types. This Protocol makes MyPy happy.
    class _BundleInfoLike(Protocol):
        name: str
        version: str | None
        version_data: dict[str, Any] | None


__all__ = ["CallbackSubprocess", "supervise_callback"]

log: FilteringBoundLogger = structlog.get_logger(logger_name="callback_supervisor")


# The set of messages that a callback subprocess can send to the supervisor: the requests a Dag
# processor answers for the callbacks it runs, so a Dag or task callback has the same context on a
# worker, the Dag run a deadline callback's context is built from, plus MaskSecret for the secrets masker.
_CALLBACK_REQUEST_TYPES: tuple[type[BaseModel], ...] = (
    DeleteVariable,
    GetConnection,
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
)
CallbackToSupervisor = Annotated[
    DeleteVariable
    | GetConnection
    | GetDagRun
    | GetPrevSuccessfulDagRun
    | GetPreviousDagRun
    | GetPreviousTI
    | GetTICount
    | GetTaskStates
    | GetVariable
    | GetVariableKeys
    | GetXCom
    | GetXComCount
    | GetXComSequenceItem
    | GetXComSequenceSlice
    | MaskSecret
    | PutVariable,
    Field(discriminator="type"),
]


def _add_xcom_pull_to_context(callback_kwargs: dict) -> None:
    """
    Add an ``xcom_pull`` helper bound to the callback's Dag run to its context.

    Callbacks have no task instance, so the helper takes the Dag and run ids from the
    ``dag_run`` in the context and the callback only names the task to pull from.
    """
    context = callback_kwargs.get("context")
    if not isinstance(context, dict):
        return
    dag_run = context.get("dag_run")
    if isinstance(dag_run, dict):
        # Stored with callbacks queued before the upgrade.
        dag_id, run_id = dag_run.get("dag_id"), dag_run.get("dag_run_id")
    else:
        dag_id, run_id = getattr(dag_run, "dag_id", None), getattr(dag_run, "run_id", None)
    if not dag_id or not run_id:
        log.warning("Callback context has no Dag run, so xcom_pull is not available")
        return

    def xcom_pull(
        task_id: str, *, key: str = "return_value", map_index: int | None = None, default: Any = None
    ) -> Any:
        from airflow.sdk.execution_time.xcom import XCom

        value = XCom.get_one(
            key=key,
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
        )
        return default if value is None else value

    context["xcom_pull"] = xcom_pull


class _UnsupportedRequest(BaseModel):
    """
    A request a callback can't make, decoded so it gets an error response.

    The child waits for a response to every request, so one dropped as undecodable would block the
    callback until its timeout.
    """

    model_config = ConfigDict(extra="allow")

    type: str


SERDE_KWARGS_ENCODING = "serde"
DAG_ATTRIBUTE_FETCH_METHOD = "dag_attribute"


class DagCallbackStartupDetails(BaseModel):
    dag_rel_path: Path
    bundle_info: BundleInfo | None = None
    context: Annotated[
        DagCallbackContext | TaskCallbackContext | EmailCallbackContext, Field(discriminator="type")
    ]
    type: Literal["DagCallbackStartupDetails"] = "DagCallbackStartupDetails"


def _run_dag_callback_entrypoint() -> None:
    from airflow.sdk.execution_time import task_runner
    from airflow.sdk.execution_time.comms import CommsDecoder

    _log = structlog.get_logger(logger_name="callback_runner")
    comms = CommsDecoder[DagCallbackStartupDetails, CallbackToSupervisor](
        body_decoder=TypeAdapter(DagCallbackStartupDetails), log=_log
    )
    msg = comms._get_response()
    if not isinstance(msg, DagCallbackStartupDetails):
        raise RuntimeError(
            f"Required first message to be DagCallbackStartupDetails, got {type(msg).__name__}"
        )
    task_runner.SUPERVISOR_COMMS = CommsDecoder[ToTask, ToSupervisor](socket=comms.socket, log=_log)
    _run_dag_callback(msg.context, msg.dag_rel_path, msg.bundle_info, _log)


def _run_dag_callback(
    context: DagCallbackContext | TaskCallbackContext | EmailCallbackContext,
    dag_rel_path: os.PathLike[str],
    bundle_info: _BundleInfoLike | None,
    log: FilteringBoundLogger,
) -> None:
    from airflow.sdk.execution_time.dag_attribute_callbacks import run_dag_attribute_callbacks

    if bundle_info is None:
        log.error("A Dag-attribute callback needs the bundle of its Dag")
        sys.exit(1)
    if errors := run_dag_attribute_callbacks(
        context, dag_rel_path=dag_rel_path, bundle_info=cast("BundleInfo", bundle_info), log=log
    ):
        log.error("Callback failed", errors=errors)
        sys.exit(1)


def decode_callback_kwargs(callback_kwargs: dict[str, Any], encoding: str | None) -> dict[str, Any]:
    """
    Decode the kwargs of a callback, right before the callback is called.

    ``encoding`` is ``None`` for kwargs that are passed as they are (callbacks stored by
    earlier versions), or ``"serde"`` for serde-encoded kwargs. ``context`` is never encoded.
    """
    if encoding is None:
        return callback_kwargs
    if encoding != SERDE_KWARGS_ENCODING:
        raise ValueError(f"Unsupported callback kwargs encoding: {encoding!r}")

    from airflow.sdk.serde import deserialize

    return {key: value if key == "context" else deserialize(value) for key, value in callback_kwargs.items()}


def execute_callback(
    callback_path: str,
    callback_kwargs: dict,
    dag_rel_path: os.PathLike[str],
    bundle_path: os.PathLike[str] | None,
    log,
    callback_kwargs_encoding: str | None = None,
    render_kwargs: bool = False,
) -> tuple[bool, str | None]:
    """
    Execute a callback function by importing and calling it, returning the success state.

    Supports two patterns:
    1. Functions - called directly with kwargs
    2. Classes that return callable instances (like BaseNotifier) - instantiated then called with context

    Example:
        # Function callback
        execute_callback("my_module.alert_func", {"msg": "Alert!", "context": {...}}, log)

        # Notifier callback
        execute_callback("airflow.providers.slack...SlackWebhookNotifier", {"text": "Alert!"}, log)

    :param callback_path: Dot-separated import path to the callback function or class.
    :param callback_kwargs: Keyword arguments to pass to the callback.
    :param dag_rel_path: Relative path to the DAG file.
    :param bundle_path: Path to the bundle file.
    :param log: Logger instance for recording execution.
    :param callback_kwargs_encoding: How ``callback_kwargs`` is encoded, see :func:`decode_callback_kwargs`.
    :param render_kwargs: Render a function callback's kwargs with ``callback_kwargs["context"]``.
    :return: Tuple of (success: bool, error_message: str | None)
    """
    if not callback_path:
        return False, "Callback path not found."

    try:
        # Import the callback callable
        # Expected format: "module.path.to.function_or_class"
        module_path, function_name = callback_path.rsplit(".", 1)
        # If the callback is defined within the Dag module, the module path is modified during DAG serialization.
        # Attempt to import it using the path of the Dag file.
        if module_path.startswith(UNUSUAL_MODULE_PREFIX):
            if not dag_rel_path:
                return False, "Dag relative path not found."
            if not bundle_path:
                return False, "Bundle path not found."
            abs_path = Path(bundle_path) / Path(dag_rel_path)
            # Parsed for the context under this worker's path, which can differ from the Dag processor's.
            module = sys.modules.get(get_unique_dag_module_name(os.fspath(abs_path)))
            if module is None:
                spec = spec_from_file_location(module_path, abs_path)
                if spec is None:
                    return False, f"Could not create module spec for {module_path}"
                if spec.loader is None:
                    return False, f"Module spec has no loader for {module_path}"
                module = module_from_spec(spec)
                spec.loader.exec_module(module)
        else:
            module = import_module(module_path)
        callback_callable = getattr(module, function_name)
        callback_kwargs = decode_callback_kwargs(callback_kwargs, callback_kwargs_encoding)
        rendered = render_kwargs and not inspect.isclass(callback_callable)
        if rendered:
            callback_kwargs = render_callback_kwargs(callback_kwargs, callback_kwargs["context"])

        # The context isn't logged: its var and conn accessors take any attribute as a key, so it can't be.
        kwargs_without_context = {k: v for k, v in callback_kwargs.items() if k != "context"}
        log.debug("Executing callback", callback_path=callback_path, callback_kwargs=kwargs_without_context)

        # Call the callable with all kwargs if it accepts context, otherwise strip context.
        if accepts_context(callback_callable):
            result = callback_callable(**callback_kwargs)
        else:
            result = callback_callable(**kwargs_without_context)

        # If the callback was a class then it is now instantiated and callable, call it.
        # The constructor already received the full kwargs above; the __call__ method
        # typically only needs context (e.g. BaseNotifier.__call__(self, *args)).
        # Some callables (like BaseNotifier.__call__) only accept positional args,
        # so check the signature first rather than catching a broad TypeError.
        if rendered and isinstance(result, BaseNotifier):
            # Its fields came from the rendered kwargs, and rendering them again would run
            # any template held in a value such as the run's conf.
            result.notify(callback_kwargs["context"])
        elif callable(result):
            context = callback_kwargs.get("context", {})
            if accepts_keyword_args(result):
                result = result(context=context) if accepts_context(result) else result()
            else:
                # Positional-only callable (e.g. BaseNotifier.__call__(self, *args))
                result = result(context)

        log.info("Callback executed successfully", callback_path=callback_path)
        return True, None

    except Exception as e:
        error_msg = f"Callback execution failed: {type(e).__name__}: {str(e)}"
        log.exception(
            "Callback execution failed",
            callback_path=callback_path,
            callback_kwargs={k: v for k, v in callback_kwargs.items() if k != "context"},
            error_msg=error_msg,
        )
        return False, error_msg


def _parse_callback_dag(
    dag_id: str,
    dag_rel_path: os.PathLike[str] | None,
    bundle_path: str | None,
    bundle_info: _BundleInfoLike | None,
    log,
) -> DAG | None:
    """Parse the Dag of a callback from its file, the same way as a task's."""
    from airflow.sdk.definitions.dag import DAG as SdkDag
    from airflow.sdk.execution_time.task_runner import parse_bundle_dag_file

    if not bundle_path or not dag_rel_path:
        log.warning("No Dag bundle for the callback, so its context has no Dag", dag_id=dag_id)
        return None
    try:
        bag = parse_bundle_dag_file(
            os.fspath(Path(bundle_path, dag_rel_path)),
            Path(bundle_path),
            bundle_info.name if bundle_info else None,
        )
    except Exception:
        log.warning("Could not parse the Dag file of the callback", dag_id=dag_id, exc_info=True)
        return None
    if not isinstance(dag := bag.dags.get(dag_id), SdkDag):
        log.warning("Dag not found in its file, so the callback context has no Dag", dag_id=dag_id)
        return None
    return dag


def _handle_previous_successful_dag_run_request(
    process: CallbackSubprocess, msg: GetPrevSuccessfulDagRun, log: FilteringBoundLogger, req_id: int
) -> RequestResult:
    # A task asks the task-instance endpoint for the task instance its process id names; a callback's
    # process id names the callback, so it asks the callback endpoint.
    response = process.client.callbacks.get_previous_successful_dagrun(process.id)
    return PrevSuccessfulDagRunResult.from_dagrun_response(response), {"exclude_unset": True}


def _check_callback_start_deadline(deadline: float | None, timeout: float | None) -> None:
    if deadline is not None and time.monotonic() >= deadline:
        stats.incr("callback.timeouts")
        raise TimeoutError(f"Callback timed out after {timeout} seconds during startup")


@attrs.define(kw_only=True)
class CallbackSubprocess(WatchedSubprocess):
    """
    Supervised subprocess for executing callbacks.

    Uses the WatchedSubprocess infrastructure for fork/monitor/signal handling
    while keeping a simple lifecycle: start, run callback, exit.

    Provides the comms channels a Dag processor gives the callbacks it runs (Connections,
    Variables, XComs, and task and Dag run state) so that callback code can access runtime
    services like ``Connection.get()``, ``Variable.get()`` and ``context["xcom_pull"]()`` via
    the supervisor's API client.
    """

    client: Client  # The HTTP client to use for communication with the API server.
    execution_timeout: float | None = None
    """Seconds the callback may run; ``None`` reads ``[callbacks] callback_execution_timeout``."""
    execution_deadline: float | None = None
    """Monotonic deadline shared with routed callback setup, including the token exchange."""
    timed_out: bool = attrs.field(default=False, init=False)

    decoder: ClassVar[TypeAdapter[CallbackToSupervisor | _UnsupportedRequest]] = TypeAdapter(
        Annotated[CallbackToSupervisor | _UnsupportedRequest, Field(union_mode="left_to_right")]
    )

    def _handle_get_dag_run(self, msg: GetDagRun, log: FilteringBoundLogger, req_id: int) -> RequestResult:
        return DagRunResult.from_api_response(self.client.dag_runs.get_detail(msg.dag_id, msg.run_id)), {}

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[Any]]] = dict(
        [
            *WatchedSubprocess._get_shared_request_handlers(*_CALLBACK_REQUEST_TYPES).items(),
            _register_request_handler(GetPrevSuccessfulDagRun, _handle_previous_successful_dag_run_request),
            register_request_method(GetDagRun, _handle_get_dag_run),
        ]
    )

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        id: str,
        callback_path: str,
        callback_kwargs: dict,
        callback_kwargs_encoding: str | None = None,
        dag_rel_path: os.PathLike[str],
        dag_id: str | None = None,
        run_id: str | None = None,
        deadline_id: str | None = None,
        deadline_time: str | None = None,
        multi_team: bool = False,
        bundle_info: _BundleInfoLike | None = None,
        context: DagCallbackContext | TaskCallbackContext | EmailCallbackContext | None = None,
        client: Client,
        logger: FilteringBoundLogger | None = None,
        **kwargs,
    ) -> Self:
        """
        Start a new subprocess to execute the given callback.

        With a ``context``, the callback is a Dag or task attribute: the subprocess parses the Dag
        file at ``bundle_info`` and runs the callbacks the context names instead of ``callback_path``.
        """
        if context is not None and _should_use_exec():
            msg = DagCallbackStartupDetails(
                dag_rel_path=Path(dag_rel_path),
                bundle_info=BundleInfo.model_validate(bundle_info, from_attributes=True)
                if bundle_info
                else None,
                context=context,
            )
            # Serialize before spawning so an invalid payload cannot leave a child waiting for startup.
            startup_frame = _ResponseFrame(id=0, body=msg.model_dump()).as_bytes()
            _check_callback_start_deadline(kwargs.get("execution_deadline"), kwargs.get("execution_timeout"))
            proc = super().start(
                id=UUID(id) if not isinstance(id, UUID) else id,
                client=client,
                target=_run_dag_callback_entrypoint,
                logger=logger,
                use_exec=True,
                **kwargs,
            )
            try:
                proc.stdin.sendall(startup_frame)
            except Exception:
                proc.kill(signal.SIGKILL)
                proc._cleanup_open_sockets()
                proc.selector.close()
                raise
            return proc

        # Use a closure to pass callback data to the child process.  Note that this
        # ONLY works because WatchedSubprocess.start() uses os.fork(), so the child
        # inherits the parent's memory space and the variables are available directly.
        def _target():
            from airflow.sdk.execution_time import task_runner
            from airflow.sdk.execution_time.comms import CommsDecoder, ToTask

            _log = structlog.get_logger(logger_name="callback_runner")
            task_runner.SUPERVISOR_COMMS = CommsDecoder[ToTask, CallbackToSupervisor](log=_log)

            if context is not None:
                _run_dag_callback(context, dag_rel_path, bundle_info, _log)
                return

            bundle_path = None

            # If bundle info is provided, initialize the bundle and ensure its path is importable.
            # This is needed for user-defined callbacks that live inside a DAG bundle rather than
            # in an installed package or the plugins directory.
            if bundle_info and bundle_info.name:
                try:
                    from airflow.dag_processing.bundles.manager import DagBundlesManager  # noqa: SDK002

                    bundle = DagBundlesManager().get_bundle(
                        name=bundle_info.name,
                        version=bundle_info.version,
                        version_data=bundle_info.version_data,
                    )
                    bundle.initialize()
                    if (bundle_path := str(bundle.path)) not in sys.path:
                        sys.path.append(bundle_path)
                        _log.debug(
                            "Added bundle path to sys.path", bundle_name=bundle_info.name, path=bundle_path
                        )
                except Exception:
                    _log.warning(
                        "Failed to initialize DAG bundle for callback",
                        bundle_name=bundle_info.name,
                        exc_info=True,
                    )

            kwargs = callback_kwargs
            if dag_id and run_id:
                try:
                    dag_run = task_runner.SUPERVISOR_COMMS.send(GetDagRun(dag_id=dag_id, run_id=run_id))
                    if not isinstance(dag_run, DagRunResult):
                        raise TypeError(f"Unexpected response type {type(dag_run).__name__}")
                    deadline_context = build_deadline_callback_context(
                        dag_run,
                        _parse_callback_dag(dag_id, dag_rel_path, bundle_path, bundle_info, _log),
                        deadline_id=deadline_id,
                        deadline_time=deadline_time,
                        multi_team=multi_team,
                    )
                except Exception:
                    _log.exception("Could not build the callback context", dag_id=dag_id, run_id=run_id)
                    sys.exit(1)
                kwargs = {**callback_kwargs, "context": deadline_context}
            elif "context" in callback_kwargs:
                # Callbacks queued before the upgrade run with the context stored with them.
                kwargs = {
                    **callback_kwargs,
                    "context": convert_stored_callback_context(callback_kwargs["context"]),
                }

            # Before rendering, so templates can use it too.
            _add_xcom_pull_to_context(kwargs)
            success, error_msg = execute_callback(
                callback_path=callback_path,
                callback_kwargs=kwargs,
                dag_rel_path=dag_rel_path,
                bundle_path=bundle_path,
                log=_log,
                callback_kwargs_encoding=callback_kwargs_encoding,
                render_kwargs=bool(dag_id and run_id),
            )
            if not success:
                _log.error("Callback failed", error=error_msg)
                sys.exit(1)

        _import_task_runner_before_fork()
        _check_callback_start_deadline(kwargs.get("execution_deadline"), kwargs.get("execution_timeout"))
        return super().start(
            id=UUID(id) if not isinstance(id, UUID) else id,
            client=client,
            target=_target,
            logger=logger,
            **kwargs,
        )

    def wait(self) -> int:
        """
        Wait for the callback subprocess to complete.

        Mirrors the structure of ActivitySubprocess.wait() but without heartbeating
        or task API state management.
        """
        if self._exit_code is not None:
            return self._exit_code

        try:
            self._monitor_subprocess()
        finally:
            self.selector.close()

        self._exit_code = self._exit_code if self._exit_code is not None else 1
        return self._exit_code

    def _get_callback_execution_timeout(self) -> float:
        """Return the timeout the scheduler stamped on the callback, or the configured one."""
        if self.execution_timeout is not None:
            return self.execution_timeout

        from airflow.sdk.configuration import conf

        return conf.getint("callbacks", "callback_execution_timeout", fallback=0)

    def _upload_logs(self):
        from airflow.sdk.execution_time.supervisor import _remote_logging_conn
        from airflow.sdk.log import upload_to_remote

        try:
            with _remote_logging_conn(self.client):
                upload_to_remote(self.process_log)
        except Exception:
            log.exception(
                "Failed to upload callback logs to remote storage", callback_id=self.id, pid=self.pid
            )

    def _monitor_subprocess(self):
        """
        Monitor the subprocess until it exits.

        A simplified version of ActivitySubprocess._monitor_subprocess() without heartbeating.

        If ``[callbacks] callback_execution_timeout`` is set to a positive value, the subprocess
        is killed after that many seconds. Routed callbacks retain the deadline from worker setup.
        """
        timeout = self._get_callback_execution_timeout()
        deadline = self.execution_deadline
        if deadline is None and timeout > 0:
            deadline = time.monotonic() + timeout

        while self._exit_code is None or self._open_sockets:
            max_wait_time: float = MIN_HEARTBEAT_INTERVAL
            if deadline is not None and self._exit_code is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if self._check_subprocess_exit() is not None:
                        continue
                    log.warning(
                        "Callback execution timeout exceeded; terminating subprocess",
                        pid=self.pid,
                        timeout_seconds=timeout,
                        elapsed_seconds=timeout - remaining,
                    )
                    self.kill(signal.SIGTERM, escalation_delay=5.0, force=True)
                    self.timed_out = True
                    break
                max_wait_time = min(max_wait_time, remaining)

            self._service_subprocess(max_wait_time=max_wait_time)

            # If the process has exited but sockets remain open, apply a timeout
            # to prevent hanging indefinitely on stuck sockets.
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


def _configure_logging(log_path: str, client: Client) -> tuple[FilteringBoundLogger, BinaryIO]:
    """Configure file-based logging for the callback subprocess."""
    from airflow.sdk.execution_time.supervisor import _remote_logging_conn
    from airflow.sdk.log import init_log_file, logging_processors

    log_file = init_log_file(log_path)
    log_file_descriptor: BinaryIO = log_file.open("ab")
    underlying_logger = structlog.BytesLogger(log_file_descriptor)
    with _remote_logging_conn(client):
        processors = logging_processors(json_output=True)
    logger = structlog.wrap_logger(underlying_logger, processors=processors, logger_name="callback").bind()

    return logger, log_file_descriptor


def _report_callback_state(
    client: Client, callback_id: str, state: CallbackTerminalState, output: str | None = None
) -> None:
    try:
        client.callbacks.finish(UUID(callback_id), state=state, output=output)
    except Exception:
        # The executor's event for the workload still records the outcome.
        log.warning(
            "Failed to report the callback state", callback_id=callback_id, state=state, exc_info=True
        )


def supervise_callback(
    *,
    id: str,
    callback_path: str,
    callback_kwargs: dict,
    dag_rel_path: os.PathLike[str],
    callback_kwargs_encoding: str | None = None,
    dag_id: str | None = None,
    run_id: str | None = None,
    deadline_id: str | None = None,
    deadline_time: str | None = None,
    multi_team: bool = False,
    log_path: str | None = None,
    bundle_info: _BundleInfoLike | None = None,
    token: str = "",
    server: str | None = None,
    client: Client | None = None,
    fetch_method: str | None = None,
    execution_timeout: float | None = None,
) -> int:
    """
    Run a single callback execution to completion in a supervised subprocess.

    :param id: Unique identifier for this callback execution.
    :param callback_path: Dot-separated import path to the callback function or class.
    :param callback_kwargs: Keyword arguments to pass to the callback.
    :param dag_rel_path: Relative path to the DAG file.
    :param callback_kwargs_encoding: How ``callback_kwargs`` is encoded, see :func:`decode_callback_kwargs`.
    :param dag_id: Dag ID of the Dag run the callback context is built from.
    :param run_id: Run ID of the Dag run the callback context is built from.
    :param deadline_id: Deadline ID exposed as ``context["deadline"]["id"]``.
    :param deadline_time: Deadline time exposed as ``context["deadline"]["deadline_time"]``.
    :param multi_team: Whether the deployment runs in multi-team mode, as the scheduler sees it.
    :param log_path: Path to write logs, if required.
    :param bundle_info: When provided, the bundle's path is added to sys.path so callbacks in Dag Bundles are importable.
    :param token: Authentication token for the API client.
    :param server: Base URL of the API server.
    :param client: Optional preconfigured client for communication with the server (mostly for tests).
    :param fetch_method: ``"dag_attribute"`` for a Dag or task callback, or an email, that the scheduler
        routed from the Dag processor: its context is read from the API server and its callbacks from
        the parsed Dag. Otherwise the callback is imported from ``callback_path``.
    :param execution_timeout: Seconds the callback may run, overriding ``[callbacks] callback_execution_timeout``.
    :return: Exit code of the subprocess (0 = success).
    """
    _make_process_nondumpable()

    start = time.monotonic()
    deadline = (
        start + execution_timeout
        if fetch_method == DAG_ATTRIBUTE_FETCH_METHOD
        and execution_timeout is not None
        and execution_timeout > 0
        else None
    )

    logger: FilteringBoundLogger
    log_file_descriptor: BinaryIO | None = None

    with _ensure_client(server, token, client=client) as client:
        # Swap the single-use callback token for an execution token before any other request: the
        # callback token can't read the connection that logging setup reads for remote logging.
        client.callbacks.run(UUID(id))

        terminal_state = CallbackTerminalState.FAILED
        terminal_output: str | None = None
        process = None

        try:
            _check_callback_start_deadline(deadline, execution_timeout)
            if log_path:
                logger, log_file_descriptor = _configure_logging(log_path, client)
            else:
                logger = structlog.get_logger(logger_name="callback").bind()

            _check_callback_start_deadline(deadline, execution_timeout)
            context = None
            if fetch_method == DAG_ATTRIBUTE_FETCH_METHOD:
                context = client.callbacks.get_context(UUID(id)).context
            _check_callback_start_deadline(deadline, execution_timeout)
            process = CallbackSubprocess.start(
                id=id,
                callback_path=callback_path,
                callback_kwargs=callback_kwargs,
                callback_kwargs_encoding=callback_kwargs_encoding,
                dag_rel_path=dag_rel_path,
                dag_id=dag_id,
                run_id=run_id,
                deadline_id=deadline_id,
                deadline_time=deadline_time,
                multi_team=multi_team,
                bundle_info=bundle_info,
                context=context,
                client=client,
                logger=logger,
                subprocess_logs_to_stdout=True,
                execution_timeout=execution_timeout,
                execution_deadline=deadline,
            )

            exit_code = process.wait()
            end = time.monotonic()
            log.info(
                "Workload finished",
                workload_type="ExecutorCallback",
                workload_id=id,
                exit_code=exit_code,
                duration=end - start,
            )
            if process.timed_out:
                stats.incr("callback.timeouts")
                terminal_output = (
                    f"Callback timed out after {process._get_callback_execution_timeout()} seconds"
                )
            elif exit_code != 0:
                terminal_output = f"Callback subprocess exited with code {exit_code}"
            else:
                terminal_state = CallbackTerminalState.SUCCESS
        except Exception as e:
            terminal_output = f"Callback supervisor error: {type(e).__name__}: {e}"
            raise
        finally:
            _report_callback_state(client, id, terminal_state, terminal_output)
            # Report first so a slow log upload cannot use up the scheduler's timeout grace period.
            if process is not None:
                process._upload_logs()

            if log_path and log_file_descriptor:
                log_file_descriptor.close()

    if terminal_state == CallbackTerminalState.FAILED:
        raise RuntimeError(terminal_output)
    return exit_code
