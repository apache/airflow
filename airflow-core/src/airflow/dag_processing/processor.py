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
import functools
import importlib
import logging
import os
import sys
import traceback
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, BinaryIO, ClassVar, Literal, cast
from uuid import UUID

import attrs
import httpx2
from pydantic import BaseModel, Field, TypeAdapter

from airflow._shared.observability.metrics import stats
from airflow.callbacks.callback_requests import (
    CallbackRequest,
    DagCallbackRequest,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import BundleParseContext, BundleVersionLock
from airflow.dag_processing.dagbag import BundleDagBag, DagBag, LangSDKSerializedDAG
from airflow.sdk.exceptions import ParamValidationError, TaskNotFound
from airflow.sdk.execution_time import supervisor, task_runner
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    ConnectionResult,
    DeleteVariable,
    ErrorResponse,
    GetConnection,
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
    OKResponse,
    PreviousDagRunResult,
    PreviousTIResult,
    PrevSuccessfulDagRunResult,
    PutVariable,
    TaskStatesResult,
    VariableKeysResult,
    VariableResult,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.supervisor import ResponseSent, WatchedSubprocess, register_request_method
from airflow.sdk.execution_time.task_runner import (
    RuntimeTaskInstance,
    _send_error_email_notification,
    check_xcom_backend_supports_loops,
)
from airflow.sdk.importers import DagImporterRegistry, DagSourceCode
from airflow.serialization.definitions.notset import NOTSET, ArgNotSet
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.dag_version_inflation_checker import check_dag_file_stability
from airflow.utils.file import iter_airflow_imports
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from socket import socket

    from structlog.typing import FilteringBoundLogger

    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        DagRun as DRDataModel,
        TaskInstance as TIDataModel,
    )
    from airflow.dag_processing.api_client import DagParseContext
    from airflow.sdk.api.client import Client
    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.definitions.mappedoperator import MappedOperator
    from airflow.sdk.execution_time.supervisor import RequestHandler, RequestResult
    from airflow.typing_compat import Self


class DagFileParseRequest(BaseModel):
    """
    Request for DAG File Parsing.

    This is the request that the manager will send to the DAG parser with the dag file and
    any other necessary metadata.
    """

    file: str

    bundle_path: Path
    """Passing bundle path around lets us figure out relative file path."""

    bundle_name: str
    """Bundle name for team-specific executor validation."""

    bundle_config: BundleParseContext | None = None
    """Accepted importer settings and team ownership, when supplied by the processor."""

    callback_requests: list[CallbackRequest] = Field(default_factory=list)
    callbacks_require_ack: bool = False
    team_name: str | None = None
    type: Literal["DagFileParseRequest"] = "DagFileParseRequest"


class DagFileParsingResult(BaseModel):
    """
    Result of DAG File Parsing.

    This is the result of a successful DAG parse, in this class, we gather all serialized DAGs,
    import errors and warnings to send back to the scheduler to store in the DB.
    """

    fileloc: str
    serialized_dags: list[LazyDeserializedDAG]
    warnings: list | None = None
    import_errors: dict[str, str] | None = None
    parsed_definitions: list[str] = Field(default_factory=list)
    """Bundle-relative locations of the Dag definitions imported from ``fileloc``."""
    dag_source_codes: dict[str, DagSourceCode] = Field(default_factory=dict)
    """Source code of the parsed Dags, keyed by dag_id."""
    type: Literal["DagFileParsingResult"] = "DagFileParsingResult"


class DagCallbacksStarted(BaseModel):
    """Ask the manager for permission to start one request's callbacks, awaiting its answer before execution."""

    request_index: int = Field(ge=0)
    """Position of the request in the parse request's ``callback_requests``."""
    type: Literal["DagCallbacksStarted"] = "DagCallbacksStarted"


class DagCallbacksNotFound(BaseModel):
    """The import found nothing to run for one request, and no failed Execution API request could hide it."""

    request_index: int = Field(ge=0)
    """Position of the request in the parse request's ``callback_requests``."""
    type: Literal["DagCallbacksNotFound"] = "DagCallbacksNotFound"


ToManagerMessage = (
    DagFileParsingResult
    | DagCallbacksStarted
    | DagCallbacksNotFound
    | GetConnection
    | GetVariable
    | GetVariableKeys
    | PutVariable
    | GetTaskStates
    | GetTICount
    | DeleteVariable
    | GetPrevSuccessfulDagRun
    | GetPreviousDagRun
    | GetPreviousTI
    | GetXCom
    | GetXComCount
    | GetXComSequenceItem
    | GetXComSequenceSlice
    | MaskSecret
)

ToManager = Annotated[ToManagerMessage, Field(discriminator="type")]

ToDagProcessor = Annotated[
    DagFileParseRequest
    | ConnectionResult
    | VariableResult
    | VariableKeysResult
    | TaskStatesResult
    | PreviousDagRunResult
    | PreviousTIResult
    | PrevSuccessfulDagRunResult
    | ErrorResponse
    | OKResponse
    | XComCountResponse
    | XComResult
    | XComSequenceIndexResult
    | XComSequenceSliceResult,
    Field(discriminator="type"),
]


def _pre_import_airflow_modules(file_path: str, log: FilteringBoundLogger) -> None:
    """
    Pre-import Airflow modules found in the given file.

    This prevents modules from being re-imported in each processing process,
    saving CPU time and memory.
    (The default value of "parsing_pre_import_modules" is set to True)

    :param file_path: Path to the file to scan for imports
    :param log: Logger instance to use for warnings
    """
    if not conf.getboolean("dag_processor", "parsing_pre_import_modules", fallback=True):
        return

    for module in iter_airflow_imports(file_path):
        try:
            importlib.import_module(module)
        except Exception as e:
            log.warning("Error when trying to pre-import module '%s' found in %s: %s", module, file_path, e)


def _parse_file_entrypoint(*, importer_registry: DagImporterRegistry | None = None) -> None:
    # Mark as client-side (runs user DAG code)
    # Prevents inheriting server context from parent DagProcessorManager
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "client"

    import structlog

    # Parse DAG file, send JSON back up!
    comms_decoder = CommsDecoder[ToDagProcessor, ToManager](
        body_decoder=TypeAdapter[ToDagProcessor](ToDagProcessor)
    )

    msg = comms_decoder._get_response()
    if not isinstance(msg, DagFileParseRequest):
        raise RuntimeError(f"Required first message to be a DagFileParseRequest, it was {msg}")

    # Parsing supports a narrower set of SDK messages than task execution.
    task_runner.SUPERVISOR_COMMS = comms_decoder  # type: ignore[assignment]
    log = structlog.get_logger(logger_name="task")

    result = _parse_file(msg, log, importer_registry=importer_registry)

    if result is not None:
        comms_decoder.send(result)


def _parse_file(
    msg: DagFileParseRequest,
    log: FilteringBoundLogger,
    *,
    importer_registry: DagImporterRegistry | None = None,
) -> DagFileParsingResult | None:
    if msg.callback_requests and msg.callbacks_require_ack:
        _parse_claimed_callbacks(msg, log, importer_registry=importer_registry)
        return None

    stability_check_result = check_dag_file_stability(os.fspath(msg.file))

    # Callback runs must not be blocked by the stability check: callbacks for
    # already-scheduled runs still have to execute, and they never produce a
    # parsing result anyway.
    if not msg.callback_requests and (
        stability_check_error_dict := stability_check_result.get_error_format_dict(msg.file, msg.bundle_path)
    ):
        # If Dag stability check level is error, we shouldn't parse the Dags and return the result early
        return DagFileParsingResult(
            fileloc=msg.file,
            serialized_dags=[],
            import_errors=stability_check_error_dict,
        )

    bag = _load_dag_bag(msg, importer_registry=importer_registry)
    if msg.callback_requests:
        _execute_callbacks(bag, msg.callback_requests, log, team_name=msg.team_name)
        return None

    serialized_dags, serialization_import_errors = _serialize_dags(bag, log)
    bag.import_errors.update(serialization_import_errors)
    # Dag warnings reference the dag table, so only Dags that serialized can carry one.
    serialized_dag_ids = {dag.dag_id for dag in serialized_dags}
    result = DagFileParsingResult(
        fileloc=msg.file,
        serialized_dags=serialized_dags,
        import_errors=bag.import_errors,
        warnings=[
            *stability_check_result.get_formatted_warnings(bag.dag_ids),
            *(
                {"dag_id": w.dag_id, "warning_type": w.warning_type, "message": w.message}
                for w in bag.dag_warnings
                if w.dag_id in serialized_dag_ids
            ),
        ],
        parsed_definitions=bag.parsed_definitions,
        dag_source_codes=bag.dag_source_codes,
    )
    return result


def _load_dag_bag(
    msg: DagFileParseRequest, *, importer_registry: DagImporterRegistry | None = None
) -> BundleDagBag:
    team_name: str | None | ArgNotSet = NOTSET
    if msg.bundle_config is not None:
        if importer_registry is None:
            importer_registry = DagImporterRegistry.from_config(
                bundle_name=msg.bundle_name, bundle_importers=msg.bundle_config.importers
            )
        team_name = msg.bundle_config.team_name
    return BundleDagBag(
        dag_folder=msg.file,
        bundle_path=msg.bundle_path,
        bundle_name=msg.bundle_name,
        load_op_links=False,
        importer_registry=importer_registry,
        team_name=team_name,
    )


def _parse_claimed_callbacks(
    msg: DagFileParseRequest,
    log: FilteringBoundLogger,
    *,
    importer_registry: DagImporterRegistry | None = None,
) -> None:
    comms = cast("CommsDecoder[ToDagProcessor, ToManager]", task_runner.SUPERVISOR_COMMS)
    started: set[int] = set()

    def confirm_start(index: int) -> None:
        if comms.has_pending_requests:
            # An interrupted request's unread reply could be mistaken for permission to start.
            sys.exit(os.EX_TEMPFAIL)
        permission = comms.send(DagCallbacksStarted(request_index=index))
        if not isinstance(permission, OKResponse) or not permission.ok:
            sys.exit(os.EX_TEMPFAIL)
        started.add(index)

    # The manager dispatches claimed callbacks by checkout. Cleanup may have evicted it while queued.
    version = msg.callback_requests[0].bundle_version
    lock = BundleVersionLock(bundle_name=msg.bundle_name, bundle_version=version)
    try:
        lock.acquire()
        if version is not None and (
            not msg.bundle_path.is_dir()
            or (lock.lock_file is not None and os.fstat(lock.lock_file.fileno()).st_nlink == 0)
        ):
            # Cleanup can unlink the tracking file while this child waits for its shared lock.
            sys.exit(os.EX_TEMPFAIL)
        bag = _load_dag_bag(msg, importer_registry=importer_registry)
        failed = _execute_callbacks(
            bag, msg.callback_requests, log, team_name=msg.team_name, before_execute=confirm_start
        )
        # A request that neither started nor failed ran nothing. A failed API request can hide its target, so
        # it is retried instead of being reported. A failed import is reported: the file fails the same way
        # until it changes, and retrying would hold the claim and the bundle's callback capacity meanwhile.
        settled = started.copy()
        if not _has_api_request_failed():
            for index in range(len(msg.callback_requests)):
                if index not in started and index not in failed:
                    comms.send(DagCallbacksNotFound(request_index=index))
                    settled.add(index)
        if len(settled) < len(msg.callback_requests) and _has_api_request_failed():
            sys.exit(os.EX_TEMPFAIL)
    finally:
        lock.release()


def _serialize_dags(
    bag: DagBag,
    log: FilteringBoundLogger,
) -> tuple[list[LazyDeserializedDAG], dict[str, str]]:
    serialization_import_errors = {}
    serialized_dags = []
    for dag in bag.dags.values():
        try:
            # Only possible because importing the SDK resolves the XCom backend here; the worker check is the
            # one that must stay, so drop this one rather than keep that import working for its sake.
            check_xcom_backend_supports_loops(dag)
            data = DagSerialization.to_dict(dag)
            serialized_dags.append(LazyDeserializedDAG(data=data, last_loaded=dag.last_loaded))
        except Exception:
            log.exception("Failed to serialize DAG: %s", dag.fileloc)
            dagbag_import_error_traceback_depth = conf.getint(
                "core", "dagbag_import_error_traceback_depth", fallback=None
            )
            # Use relative_fileloc if available, fall back to fileloc
            error_path = dag.relative_fileloc or dag.fileloc
            serialization_import_errors[error_path] = traceback.format_exc(
                limit=-dagbag_import_error_traceback_depth
            )
    return serialized_dags, serialization_import_errors


class _CallbackTargetNotFound(ValueError):
    """The requested Dag or task is absent or cannot run a Python callback."""


def _get_dag_with_task(
    dagbag: DagBag, dag_id: str, task_id: str | None = None
) -> tuple[DAG, BaseOperator | MappedOperator | None]:
    """
    Retrieve a DAG and optionally a task from the DagBag.

    :param dagbag: DagBag to retrieve from
    :param dag_id: DAG ID to retrieve
    :param task_id: Optional task ID to retrieve from the DAG
    :return: tuple of (dag, task) where task is None if not requested
    :raises ValueError: If DAG or task is not found
    """
    if dag_id not in dagbag.dags:
        raise _CallbackTargetNotFound(
            f"DAG '{dag_id}' not found in DagBag. "
            f"This typically indicates a race condition where the DAG was removed or failed to parse."
        )

    dag = dagbag.dags[dag_id]
    if isinstance(dag, LangSDKSerializedDAG):
        raise _CallbackTargetNotFound(
            f"DAG '{dag_id}' is a native Lang-SDK Dag, whose callbacks do not run in Python."
        )

    if task_id is not None:
        try:
            task = dag.get_task(task_id)
            return dag, task
        except TaskNotFound:
            raise _CallbackTargetNotFound(
                f"Task '{task_id}' not found in DAG '{dag_id}'. "
                f"This typically indicates a race condition where the task was removed or the DAG structure changed."
            ) from None

    return dag, None


def _has_api_request_failed() -> bool:
    comms_decoder = getattr(task_runner, "SUPERVISOR_COMMS", None)
    return isinstance(comms_decoder, CommsDecoder) and (
        comms_decoder.has_pending_requests or comms_decoder.has_api_errors
    )


def _execute_callbacks(
    dagbag: DagBag,
    callback_requests: list[CallbackRequest],
    log: FilteringBoundLogger,
    *,
    team_name: str | None = None,
    before_execute: Callable[[int], None] | None = None,
) -> list[int]:
    """
    Run each request's callbacks, calling ``before_execute`` with the request's position before they run.

    With ``before_execute``, the caller holds the bundle version lock.

    :return: Positions of the requests that raised an error other than a missing target.
    """
    failed: list[int] = []
    for index, request in enumerate(callback_requests):
        start_request = None if before_execute is None else functools.partial(before_execute, index)
        if isinstance(request, (TaskCallbackRequest, EmailRequest)):
            log_extra = {
                "dag_id": request.ti.dag_id,
                "run_id": request.ti.run_id,
                "ti_id": str(request.ti.id),
            }
        else:
            log_extra = {"dag_id": request.dag_id, "run_id": request.run_id}
        # context_from_server can carry user-supplied run conf, and the masker cannot
        # redact inside an already-serialized string, so keep it out of log payloads.
        request_json = request.to_json(exclude={"context_from_server"})
        log.debug("Processing Callback Request", request=request_json, **log_extra)
        # A failed request (e.g. the Dag or task was removed since the callback
        # was scheduled) must not abort the remaining requests in this batch --
        # they were already popped from the manager's queue and would be lost.
        try:
            with (
                contextlib.nullcontext()
                if before_execute is not None
                else BundleVersionLock(bundle_name=request.bundle_name, bundle_version=request.bundle_version)
            ):
                if isinstance(request, TaskCallbackRequest):
                    _execute_task_callbacks(dagbag, request, log, before_execute=start_request)
                elif isinstance(request, DagCallbackRequest):
                    _execute_dag_callbacks(
                        dagbag, request, log, team_name=team_name, before_execute=start_request
                    )
                elif isinstance(request, EmailRequest):
                    _execute_email_callbacks(dagbag, request, log, before_execute=start_request)
        except Exception as error:
            log.exception("Failed to execute callback request", request=request_json, **log_extra)
            if not isinstance(error, _CallbackTargetNotFound):
                failed.append(index)
    return failed


def _get_unvalidated_params(
    dag: DAG, task: BaseOperator | MappedOperator, dag_run_conf: dict[str, Any] | None
) -> dict[str, Any]:
    """Merge the Dag's params, the task's params and the run's conf as ``process_params`` does, unvalidated."""
    params: dict[str, Any] = {}
    for source in (dag.params, task.params):
        params.update((key, param.value if param.has_value else None) for key, param in source.items())
    if conf.getboolean("core", "dag_run_conf_overrides_params") and dag_run_conf:
        params.update(dag_run_conf)
    return params


def _build_dag_callback_context(
    *,
    dag: DAG,
    task: BaseOperator | MappedOperator,
    request: DagCallbackRequest,
    last_ti: TIDataModel,
    dag_run: DRDataModel | None,
    log: FilteringBoundLogger,
) -> Context:
    """
    Build a Dag callback's context from the run's last task instance.

    A run's conf that was valid when the run was triggered stops validating when the Dag's
    params change before the run ends. The callback then still runs, with the params
    unvalidated, so a failure alert is not lost to a param schema change.
    """
    from airflow.sdk.api.datamodels._generated import TIRunContext

    def build_template_context(dag_run: DRDataModel | None) -> Context:
        runtime_ti = RuntimeTaskInstance.model_construct(
            **last_ti.model_dump(exclude_unset=True),
            task=task,
            _ti_context_from_server=TIRunContext.model_construct(dag_run=dag_run, max_tries=task.retries),
        )
        return runtime_ti.get_template_context()

    try:
        return build_template_context(dag_run)
    except ParamValidationError as error:
        if TYPE_CHECKING:
            # get_template_context reads the run's conf before it validates params.
            assert dag_run is not None
        log.warning(
            "The run's params do not validate against the Dag's params; running callback with them unvalidated",
            dag_id=request.dag_id,
            run_id=request.run_id,
            error=str(error),
        )
    context: Context
    try:
        # Building the context without the run's conf validates only the Dag's own params.
        context = build_template_context(dag_run.model_copy(update={"conf": None}))
    except ParamValidationError:
        # A Dag without a schedule may declare a required param without a default.
        context = {"dag": dag, "run_id": request.run_id}
    else:
        context["dag_run"] = dag_run  # type: ignore[typeddict-item]
    context["params"] = _get_unvalidated_params(dag, task, dag_run.conf)
    return context


def _execute_dag_callbacks(
    dagbag: DagBag,
    request: DagCallbackRequest,
    log: FilteringBoundLogger,
    *,
    team_name: str | None = None,
    before_execute: Callable[[], None] | None = None,
) -> None:
    from airflow.sdk.definitions.context import CallbackMeta, CallbackSource  # noqa: SDK001

    dag, _ = _get_dag_with_task(dagbag, request.dag_id)
    callbacks = dag.on_failure_callback if request.is_failure_callback else dag.on_success_callback
    if not callbacks:
        log.warning("Callback requested, but dag didn't have any", dag_id=request.dag_id)
        return

    callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
    ctx_from_server = request.context_from_server

    context: Context = {
        "dag": dag,
        "run_id": request.run_id,
        "reason": request.msg,
    }
    if ctx_from_server is not None and ctx_from_server.last_ti is not None:
        try:
            task = dag.get_task(ctx_from_server.last_ti.task_id)
        except TaskNotFound:
            # The task only enriches the callback context; a task removed since the
            # run must not cost the user the callback itself (produce_dag_callback
            # makes the same call for an unrepresentable last_ti).
            log.warning(
                "Task from callback context no longer exists in the Dag; running callback with minimal context",
                dag_id=request.dag_id,
                task_id=ctx_from_server.last_ti.task_id,
            )
        else:
            context = _build_dag_callback_context(
                dag=dag,
                task=task,
                request=request,
                last_ti=ctx_from_server.last_ti,
                dag_run=ctx_from_server.dag_run,
                log=log,
            )
            context["reason"] = request.msg

    context["callback"] = CallbackMeta(source=CallbackSource.DAG)

    if before_execute is not None:
        before_execute()
    for callback in callbacks:
        log.info(
            "Executing on_%s dag callback",
            "failure" if request.is_failure_callback else "success",
            dag_id=request.dag_id,
        )
        try:
            callback(context)
        except Exception:
            log.exception("Callback failed", dag_id=request.dag_id)
            stats.incr(
                "dag.callback_exceptions",
                tags=prune_dict({"dag_id": request.dag_id, "team_name": team_name}),
            )


def _execute_task_callbacks(
    dagbag: DagBag,
    request: TaskCallbackRequest,
    log: FilteringBoundLogger,
    *,
    before_execute: Callable[[], None] | None = None,
) -> None:
    from airflow.sdk.definitions.context import CallbackMeta, CallbackSource  # noqa: SDK001

    if not request.is_failure_callback:
        log.warning(
            "Task callback requested but is not a failure callback",
            dag_id=request.ti.dag_id,
            task_id=request.ti.task_id,
            run_id=request.ti.run_id,
            ti_id=str(request.ti.id),
        )
        return

    dag, task = _get_dag_with_task(dagbag, request.ti.dag_id, request.ti.task_id)

    if TYPE_CHECKING:
        assert task is not None

    if request.task_callback_type is TaskInstanceState.UP_FOR_RETRY:
        callbacks = task.on_retry_callback
    else:
        callbacks = task.on_failure_callback

    if not callbacks:
        log.warning(
            "Callback requested but no callback found",
            dag_id=request.ti.dag_id,
            task_id=request.ti.task_id,
            run_id=request.ti.run_id,
            ti_id=request.ti.id,
        )
        return

    callbacks = callbacks if isinstance(callbacks, Sequence) else [callbacks]
    ctx_from_server = request.context_from_server

    if ctx_from_server is not None:
        runtime_ti = RuntimeTaskInstance.model_construct(
            **request.ti.model_dump(exclude_unset=True),
            task=task,
            _ti_context_from_server=ctx_from_server,
            max_tries=ctx_from_server.max_tries,
        )
    else:
        runtime_ti = RuntimeTaskInstance.model_construct(
            **request.ti.model_dump(exclude_unset=True),
            task=task,
        )
    context = runtime_ti.get_template_context()
    context["callback"] = CallbackMeta(source=CallbackSource.TASK)

    def get_callback_representation(callback):
        with contextlib.suppress(AttributeError):
            return callback.__name__
        with contextlib.suppress(AttributeError):
            return callback.__class__.__name__
        return callback

    if before_execute is not None:
        before_execute()
    for idx, callback in enumerate(callbacks):
        callback_repr = get_callback_representation(callback)
        log.info(
            "Executing Task callback at index %d: %s (ti_id=%s)",
            idx,
            callback_repr,
            request.ti.id,
        )
        try:
            callback(context)
        except Exception:
            log.exception(
                "Error in callback at index %d: %s (ti_id=%s)",
                idx,
                callback_repr,
                request.ti.id,
            )


def _execute_email_callbacks(
    dagbag: DagBag,
    request: EmailRequest,
    log: FilteringBoundLogger,
    *,
    before_execute: Callable[[], None] | None = None,
) -> None:
    """Execute email notification for task failure/retry."""
    dag, task = _get_dag_with_task(dagbag, request.ti.dag_id, request.ti.task_id)

    if TYPE_CHECKING:
        assert task is not None

    if not task.email:
        log.warning(
            "Email callback requested but no email configured",
            dag_id=request.ti.dag_id,
            task_id=request.ti.task_id,
            run_id=request.ti.run_id,
        )
        return

    # Check if email should be sent based on task configuration
    should_send_email = False
    if request.email_type == "failure" and task.email_on_failure:
        should_send_email = True
    elif request.email_type == "retry" and task.email_on_retry:
        should_send_email = True

    if not should_send_email:
        log.info(
            "Email not sent - task configured with email_on_%s=False",
            request.email_type,
            dag_id=request.ti.dag_id,
            task_id=request.ti.task_id,
            run_id=request.ti.run_id,
        )
        return

    ctx_from_server = request.context_from_server

    runtime_ti = RuntimeTaskInstance.model_construct(
        **request.ti.model_dump(exclude_unset=True),
        task=task,
        _ti_context_from_server=ctx_from_server,
        max_tries=ctx_from_server.max_tries,
    )

    log.info(
        "Sending %s email for task %s",
        request.email_type,
        request.ti.task_id,
        dag_id=request.ti.dag_id,
        run_id=request.ti.run_id,
    )

    context = runtime_ti.get_template_context()
    error = Exception(request.msg) if request.msg else None
    if before_execute is not None:
        before_execute()
    try:
        _send_error_email_notification(task, runtime_ti, context, error, log)
    except Exception:
        log.exception(
            "Failed to send %s email",
            request.email_type,
            dag_id=request.ti.dag_id,
            task_id=request.ti.task_id,
            run_id=request.ti.run_id,
        )


@attrs.frozen
class DagParseSource:
    """
    Bundle metadata snapshot shared by parses of the same refreshed source tree.

    ``version_data`` and its nested values must not be mutated after capture.

    :meta private:
    """

    bundle_version: str | None = None
    version_data: Mapping[str, Any] | None = None
    refresh_generation: int = 0
    bundle_revision: UUID | None = None
    inventory_sequence: int = 0

    @classmethod
    def for_callback(cls, bundle_version: str | None) -> Self:
        """Capture a callback's version; ``had_callbacks`` exempts it from generation validation."""
        return cls(bundle_version=bundle_version)


@attrs.define(kw_only=True)
class BaseDagFileProcessorProcess(WatchedSubprocess, LoggingMixin):
    """
    Parse one Dag file in a child process for the Dag processor manager.

    The child's output goes to the file's parse log, and its requests are answered with
    :attr:`client`. The parse is done once the child has exited and all its sockets are closed;
    :attr:`parsing_result` then holds what it sent. Subclasses start the child and send it the
    parse request.
    """

    logger_filehandle: BinaryIO = attrs.field(  # type: ignore[assignment]  # mypy picks the text overload
        factory=functools.partial(open, os.devnull, "wb")
    )
    """The file's parse log, which the process closes. Without one, the output is discarded."""
    parsing_result: DagFileParsingResult | None = None
    parse_source: DagParseSource = attrs.field(factory=DagParseSource)
    dispatch_sequence: int = 0
    had_callbacks: bool = False  # Track if this process was started with callbacks to prevent stale DAG detection false positives
    started_callbacks: set[int] = attrs.field(factory=set)
    """Positions of the callback requests the manager allowed to start."""
    missing_callbacks: set[int] = attrs.field(factory=set)
    """Positions of the callback requests the child confirmed had no callback to run."""
    accept_callback_starts: bool = True

    client: Client | None = None
    """
    The HTTP client that answers the child's requests to the API server.

    Without one, as in a Dag bag, each such request gets an error.
    """

    bundle_name: str
    dag_file_rel_path: str
    _api_parse_context: DagParseContext | None = attrs.field(init=False, default=None)
    api_request_error: str | None = attrs.field(init=False, default=None)
    """The Execution API request that failed while parsing; Dag code may then have used a fallback value."""

    def _get_target_loggers(self) -> tuple[FilteringBoundLogger, ...]:
        base = super()._get_target_loggers()
        if not self.subprocess_logs_to_stdout:
            return base
        return tuple(
            logger.bind(dag_file=self.dag_file_rel_path, bundle_name=self.bundle_name) for logger in base
        )

    def _create_log_forwarder(
        self,
        loggers: tuple[FilteringBoundLogger, ...],
        name: str,
        *,
        data: bytes,
        log_level: int = logging.INFO,
    ) -> Callable[[socket], bool]:
        return super()._create_log_forwarder(
            loggers,
            name.replace("task.", "dag_processor.", 1),
            data=data,
            log_level=log_level,
        )

    def _handle_parsing_result(
        self, msg: DagFileParsingResult, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        self.parsing_result = msg
        return None, {}

    def _handle_callbacks_started(
        self, msg: DagCallbacksStarted, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        if not self.accept_callback_starts:
            return OKResponse(ok=False), {}
        # The child runs the callback only after reading this permission, so one that cannot be sent
        # leaves the callback unstarted and eligible for retry.
        self.send_msg(OKResponse(ok=True), request_id=req_id)
        self.started_callbacks.add(msg.request_index)
        return ResponseSent.ALREADY_SENT

    def _handle_callbacks_not_found(
        self, msg: DagCallbacksNotFound, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self.missing_callbacks.add(msg.request_index)
        return OKResponse(ok=True), {}

    def _handle_previous_successful_dag_run(
        self, msg: GetPrevSuccessfulDagRun, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        # The run is looked up by task instance, and a parse process is not one, so the answer is always empty.
        return PrevSuccessfulDagRunResult(), {"exclude_unset": True}

    _local_request_types: ClassVar[tuple[type[BaseModel], ...]] = (DagCallbacksStarted, DagCallbacksNotFound)
    _client_request_types: ClassVar[tuple[type[BaseModel], ...]] = (
        DeleteVariable,
        GetConnection,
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
        PutVariable,
    )

    # Each subclass builds its own ``_request_handlers``, typed with itself, from these.
    _common_request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[BaseDagFileProcessorProcess]]] = {
        # _handle_request answers the client requests itself when there is no client.
        **cast(
            "dict[type[BaseModel], RequestHandler[BaseDagFileProcessorProcess]]",
            WatchedSubprocess._get_shared_request_handlers(*_client_request_types, MaskSecret),
        ),
        **dict(
            [
                register_request_method(DagFileParsingResult, _handle_parsing_result),
                register_request_method(DagCallbacksStarted, _handle_callbacks_started),
                register_request_method(DagCallbacksNotFound, _handle_callbacks_not_found),
                register_request_method(GetPrevSuccessfulDagRun, _handle_previous_successful_dag_run),
            ]
        ),
    }

    def _handle_request(self, msg, log: FilteringBoundLogger, req_id: int) -> None:
        if isinstance(msg, self._local_request_types):
            super()._handle_request(msg, log, req_id)
            return
        if self.client is None and isinstance(msg, self._client_request_types):
            self.send_msg(
                None,
                request_id=req_id,
                error=ErrorResponse(
                    detail={"message": f"{type(msg).__name__} is answered only in the Dag processor"}
                ),
            )
            return
        # Standalone Dag bags can use this process without loading the Execution API version registry.
        api_client_module = sys.modules.get("airflow.dag_processing.api_client")
        if api_client_module is None or not isinstance(self.client, api_client_module.DagProcessorAPIClient):
            super()._handle_request(msg, log, req_id)
            return
        from airflow.api_fastapi.execution_api.datamodels.job import DagParseTokenBody
        from airflow.dag_processing.api_client import DagParseContext

        if self._api_parse_context is None:
            self._api_parse_context = DagParseContext(
                request=DagParseTokenBody(
                    attempt_id=self.id,
                    bundle_name=self.bundle_name,
                    relative_fileloc=self.dag_file_rel_path,
                )
            )
        with self.client.use_parse(self._api_parse_context):
            try:
                super()._handle_request(msg, log, req_id)
            except Exception as error:
                failure = (
                    f"HTTP {error.response.status_code}"
                    if isinstance(error, httpx2.HTTPStatusError)
                    else type(error).__name__
                )
                self.api_request_error = f"{type(msg).__name__} ({failure})"
                raise

    def _reject_request(self, msg, log: FilteringBoundLogger, req_id: int) -> None:
        log.error("Unhandled request", msg=msg)
        self.send_msg(
            None,
            request_id=req_id,
            error=ErrorResponse(detail={"status_code": 400, "message": "Unhandled request"}),
        )

    @property
    def is_ready(self) -> bool:
        if self._check_subprocess_exit() is None:
            # Process still alive, def can't be finished yet
            return False

        return not self._open_sockets

    @property
    def callback_retry_requested(self) -> bool:
        """
        Whether the process exited with the status that asks for its callbacks to be retried.

        The process uses it when an Execution API request failed or was interrupted and a callback did not
        start. A callback can exit with the same status after its start was granted.
        """
        return self._check_subprocess_exit() == os.EX_TEMPFAIL

    def wait(self) -> int:
        raise NotImplementedError(f"Don't call wait on {type(self).__name__} objects")

    def close(self):
        self.cleanup_sockets_after_kill()
        try:
            self.logger_filehandle.close()
        except OSError:
            self.log.warning(
                "Failed to close log file handle for %s",
                self.dag_file_rel_path,
                exc_info=True,
            )


@attrs.define(kw_only=True)
class DagFileProcessorProcess(BaseDagFileProcessorProcess):
    """
    Parses dags with Task SDK API.

    This class provides a wrapper and management around a subprocess to parse a specific DAG file.

    Since DAGs are written with the Task SDK, we need to parse them in a task SDK process such that
    we can use the Task SDK definitions when serializing. This prevents potential conflicts with classes
    in core Airflow.
    """

    client: Client
    decoder: ClassVar[TypeAdapter[ToManager]] = TypeAdapter[ToManager](ToManager)

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[DagFileProcessorProcess]]] = {
        **BaseDagFileProcessorProcess._common_request_handlers,
    }

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        path: str | os.PathLike[str],
        bundle_path: Path,
        bundle_name: str,
        dag_file_rel_path: str,
        callbacks: list[CallbackRequest],
        callbacks_require_ack: bool = False,
        team_name: str | None = None,
        bundle_config: BundleParseContext | None = None,
        importer_registry: DagImporterRegistry | None = None,
        target: Callable[[], None] = _parse_file_entrypoint,
        client: Client,
        **kwargs,
    ) -> Self:
        logger = kwargs["logger"]

        # Parsing DAG files runs user code that can trigger macOS-unsafe ObjC
        # initialization (secret backends, connection/variable lookups, HTTP
        # clients). Fork+exec a clean interpreter there. Tests override `target`
        # with a stub to exercise the base infrastructure; keep bare fork for those.
        use_exec = target is _parse_file_entrypoint and supervisor._should_use_exec()

        # Pre-importing only helps the bare-fork child (it inherits the imports via
        # copy-on-write). An exec'd child re-imports from scratch, so skip it there
        # to avoid leaking user modules into the long-lived processor manager.
        if not use_exec:
            _pre_import_airflow_modules(os.fspath(path), logger)
            if importer_registry is not None and target is _parse_file_entrypoint:
                target = functools.partial(_parse_file_entrypoint, importer_registry=importer_registry)

        proc: Self = super().start(
            target=target,
            client=client,
            bundle_name=bundle_name,
            dag_file_rel_path=dag_file_rel_path,
            use_exec=use_exec,
            **kwargs,
        )
        proc.had_callbacks = bool(callbacks)  # Track if this process had callbacks
        msg = DagFileParseRequest(
            file=os.fspath(path),
            bundle_path=bundle_path,
            bundle_name=bundle_name,
            bundle_config=bundle_config,
            callback_requests=callbacks,
            callbacks_require_ack=callbacks_require_ack,
            team_name=team_name,
        )
        proc.send_msg(msg, request_id=0)
        return proc
