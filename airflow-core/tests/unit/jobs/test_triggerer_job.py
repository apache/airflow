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
from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import errno
import importlib.util
import itertools
import json
import logging
import os
import random
import selectors
import shutil
import signal
import sys
import threading
import time
import typing
import uuid
from collections.abc import AsyncIterator, Awaitable
from concurrent.futures import Future, wait
from pathlib import Path
from socket import MSG_WAITALL, socket, socketpair
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest import mock
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import greenback
import httpx2
import msgspec
import pendulum
import pytest
import pytest_asyncio
import structlog
from asgiref.sync import async_to_sync, sync_to_async
from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import TypeAdapter
from sqlalchemy import create_engine, delete, event, func, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool
from structlog.typing import FilteringBoundLogger

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun as DRDataModel
from airflow.api_fastapi.execution_api.in_process import TRIGGER_TI_ID_HEADER, _configure_in_process_auth
from airflow.executors import workloads
from airflow.executors.workloads.callback import DEADLINE_CONTEXT_KEY
from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.executors.workloads.trigger import RunTrigger
from airflow.jobs.job import Job
from airflow.jobs.triggerer_job_runner import (
    _CANCEL_REDELIVERY_DELAY,
    _PAUSED_CANCEL_MSG,
    _REASSIGNED_CANCEL_MSG,
    _USER_ACTION_CANCEL_MSG,
    RUNNER_SOCKET_DRAIN_BUDGET_SECONDS,
    TRIGGER_BATCH_BUDGET_SECONDS,
    TRIGGER_BATCH_SIZE,
    TRIGGER_MAINTENANCE_INTERVAL_SECONDS,
    TRIGGER_RECOVERY_UPTIME,
    ToTriggerRunner,
    ToTriggerSupervisor,
    TriggerCommsDecoder,
    TriggererJobRunner,
    TriggerEventEntry,
    TriggerFailureTracker,
    TriggerLoggingFactory,
    TriggerRunner,
    TriggerRunnerSupervisor,
    WatcherLoggingFactory,
    _create_log_upload_executor,
    _handling_trigger_ti_id,
    _make_trigger_span,
    format_trigger_error,
    messages,
)
from airflow.logging.remote import RemoteLogIO
from airflow.models import Connection, DagModel, DagRun, Trigger, Variable
from airflow.models.asset import AssetEvent, AssetModel, AssetWatcherModel
from airflow.models.callback import Callback, TriggererCallback
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import BatchSerializedDagResolver, DBDagBag
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import RecordedFailure
from airflow.models.xcom import XComModel, XComModelV2
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.date_time import DateTimeSensorAsync
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.providers.standard.triggers.temporal import DateTimeTrigger, TimeDeltaTrigger
from airflow.sdk import DAG, Asset, BaseHook, BaseOperator, CallbackMeta, CallbackSource, Param, task_group
from airflow.sdk.api.client import Client, TaskInstanceOperations
from airflow.sdk.api.datamodels._generated import AssetStateStoreResponse
from airflow.sdk.bases.xcom import _current_trigger_ti
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
from airflow.sdk.execution_time import supervisor
from airflow.sdk.execution_time.comms import (
    AssetStateStoreResult,
    ClearAssetStateStoreByName,
    ClearAssetStateStoreByUri,
    DeleteAssetStateStoreByName,
    DeleteAssetStateStoreByUri,
    ErrorResponse,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetXCom,
    MaskSecret,
    OKResponse,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetRenderedFields,
    ToSupervisor,
    ToTask,
    VariableResult,
    XComSequenceSliceResult,
    _new_encoder,
    _RequestFrame,
    _ResponseFrame,
)
from airflow.sdk.execution_time.context import AssetStateStoreAccessors
from airflow.sdk.log import init_log_file as create_log_file
from airflow.sdk.plugins_manager import AirflowPlugin
from airflow.sdk.serde import serialize
from airflow.sdk.types import RuntimeTaskInstanceProtocol
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.triggers.base import (
    AssetTriggerEvent,
    BaseEventTrigger,
    BaseTrigger,
    TaskFailedEvent,
    TaskSkippedEvent,
    TaskSuccessEvent,
    TriggerEvent,
)
from airflow.triggers.callback import CallbackTrigger
from airflow.triggers.shared_stream import SharedStreamProducer
from airflow.triggers.testing import FailureTrigger, SuccessTrigger
from airflow.utils.log.trigger_log import (
    get_callback_log_relative_path,
    get_trigger_log_dir,
    get_trigger_log_held_path,
    get_trigger_log_part_path,
    get_trigger_log_relative_path,
    list_trigger_log_files,
)
from airflow.utils.log.watcher_log import WatcherLogs, upload_watcher_log_file
from airflow.utils.session import create_session
from airflow.utils.state import CallbackState, State, TaskInstanceState
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_callbacks,
    clear_db_connections,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_jobs,
    clear_db_runs,
    clear_db_triggers,
    clear_db_variables,
    clear_db_xcom,
)
from tests_common.test_utils.markers import skip_if_not_installed
from tests_common.test_utils.mock_plugins import mock_plugin_manager
from tests_common.test_utils.taskinstance import create_task_instance
from unit.utils.log.test_watcher_log import WatcherLogFileHelpers

pytestmark = pytest.mark.db_test


class SerializedKwargsTrigger(BaseTrigger):
    constructed: ClassVar[list[SerializedKwargsTrigger]] = []

    def __init__(
        self,
        *,
        apply_function_args: tuple[Any, ...],
        apply_function_kwargs: dict[str, Any],
    ) -> None:
        super().__init__()
        self.apply_function_args = apply_function_args
        self.apply_function_kwargs = apply_function_kwargs
        self.constructed.append(self)

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "tests.unit.jobs.test_triggerer_job.SerializedKwargsTrigger",
            {
                "apply_function_args": self.apply_function_args,
                "apply_function_kwargs": self.apply_function_kwargs,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        yield TriggerEvent(True)


@pytest.fixture(autouse=True)
def _force_bare_fork(monkeypatch):
    """
    Keep the runner child on a bare ``os.fork`` on every platform.

    On macOS the triggerer forks+execs a clean interpreter for fork-safety
    (see ``TriggerRunnerSupervisor.start``).  These tests fork the real runner
    with trigger classes defined in this module, which a fresh exec'd interpreter
    cannot import.  Forcing bare fork makes local macOS runs match Linux/CI.
    """
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: False)


@pytest.fixture(autouse=True)
def clean_database():
    """Fixture that cleans the database before and after every test."""
    clear_db_connections()
    clear_db_runs()
    clear_db_dags()
    clear_db_xcom()
    clear_db_variables()
    clear_db_triggers()
    clear_db_jobs()
    yield  # Test runs here
    clear_db_connections()
    clear_db_runs()
    clear_db_dags()
    clear_db_dag_bundles()
    clear_db_xcom()
    clear_db_variables()
    clear_db_triggers()
    clear_db_jobs()


def create_trigger_in_db(session, trigger, operator=None):
    bundle_name = "testing"

    testing_bundle = DagBundleModel(name=bundle_name)
    session.merge(testing_bundle)
    session.flush()

    date = pendulum.datetime(2023, 1, 1)
    dag_model = DagModel(dag_id="test_dag", bundle_name=bundle_name)
    dag = DAG(dag_id=dag_model.dag_id, schedule="@daily", start_date=date)
    run = DagRun(
        dag_id=dag_model.dag_id,
        run_id="test_run",
        logical_date=date,
        data_interval=(date, date),
        run_after=date,
        run_type=DagRunType.MANUAL,
    )
    trigger_orm = Trigger.from_object(trigger)
    if operator:
        operator.dag = dag
    else:
        operator = BaseOperator(task_id="test_ti", dag=dag)
    session.add(dag_model)

    SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
    session.add(run)
    session.add(trigger_orm)
    session.flush()
    dag_version = DagVersion.get_latest_version(dag.dag_id)
    task_instance = create_task_instance(operator, run_id=run.run_id, dag_version_id=dag_version.id)
    task_instance.trigger_id = trigger_orm.id
    session.add(task_instance)
    session.commit()
    return dag_model, run, trigger_orm, task_instance


def test_is_needed(session):
    """Checks the triggerer-is-needed logic"""
    # No triggers, no need
    triggerer_job = Job(heartrate=10, state=State.RUNNING)
    triggerer_job_runner = TriggererJobRunner(triggerer_job)
    assert triggerer_job_runner.is_needed() is False
    # Add a trigger, it's needed
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    trigger_orm = Trigger.from_object(trigger)
    session.add(trigger_orm)
    session.commit()
    assert triggerer_job_runner.is_needed() is True


def test_build_trigger_workloads_preserves_region_and_projects_public_map_index(
    session, supervisor_builder, dag_maker
):
    @task_group
    def body():
        EmptyOperator(task_id="task")

    with dag_maker(serialized=True):
        loop = create_loop(body, max_iterations=3)
    run = dag_maker.create_dagrun()
    ti = run.task_instances[0]
    trigger = Trigger.from_object(TimeDeltaTrigger(datetime.timedelta(days=7)))
    session.add(trigger)
    session.flush()
    ti.trigger_id = trigger.id
    region = DynamicRegion.get_or_create(
        dag_id=run.dag_id, run_id=run.run_id, node_id=loop.group_id, session=session
    )
    session.add(region)
    session.flush()
    ti.region_id, ti.region_index = region.id, 2
    session.commit()

    (workload,) = supervisor_builder().build_trigger_workloads({trigger.id})

    assert workload.ti.map_index == -1
    assert workload.ti.region_index == 2
    assert workload.ti.region_id == region.id


def test_capacity_decode():
    """
    Tests that TriggererJob correctly sets capacity to a valid value passed in as a CLI arg,
    handles invalid args, or sets it to a default value if no arg is passed.
    """
    # Positive cases
    variants = [
        42,
        None,
    ]
    for input_str in variants:
        job = Job()
        job_runner = TriggererJobRunner(job, capacity=input_str)
        assert job_runner.capacity == input_str or job_runner.capacity == 1000

    # Negative cases
    variants = [
        "NAN",
        0.5,
        -42,
        4 / 2,  # Resolves to a float, in addition to being just plain weird
    ]
    for input_str in variants:
        job = Job()
        with pytest.raises(ValueError, match=r"Capacity number .+ is invalid"):
            TriggererJobRunner(job=job, capacity=input_str)


@conf_vars({("triggerer", "triggerer_health_check_threshold"): "30.5"})
def test_health_check_threshold_accepts_float():
    # The threshold is read when the class body runs, so execute a fresh copy of the module.
    # importlib.reload() would rebind the classes that the rest of this module imported and patches.
    spec = importlib.util.find_spec("airflow.jobs.triggerer_job_runner")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.TriggerRunnerSupervisor.health_check_threshold == 30.5


@pytest.mark.parametrize("team_name", ["team_a", None])
@patch.object(TriggerRunnerSupervisor, "start")
def test_execute_passes_job_team_name_to_supervisor(mock_supervisor_start, team_name):
    mock_supervisor = MagicMock(spec=TriggerRunnerSupervisor)
    mock_supervisor._exit_code = 0
    mock_supervisor_start.return_value = mock_supervisor

    job = Job(team_names=[team_name] if team_name else [])
    job_runner = TriggererJobRunner(job)
    with (
        patch.object(job_runner, "register_signals"),
        patch("airflow.jobs.triggerer_job_runner.stats.initialize"),
    ):
        job_runner._execute()

    mock_supervisor_start.assert_called_once()
    assert mock_supervisor_start.call_args.kwargs["team_name"] == team_name


@pytest.mark.parametrize("platform_uses_exec", [True, False])
def test_start_opts_into_fork_exec(monkeypatch, mocker, platform_uses_exec):
    """start() forks+execs the runner child on fork-unsafe platforms (macOS)."""
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: platform_uses_exec)
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )

    TriggerRunnerSupervisor.start(job=Job(id=999), capacity=10)

    assert base_start.call_args.kwargs["use_exec"] is platform_uses_exec
    assert base_start.call_args.kwargs["target"] == TriggerRunnerSupervisor.run_in_process


@pytest.mark.parametrize("platform_uses_exec", [True, False])
def test_start_freezes_gc_before_bare_fork(monkeypatch, mocker, platform_uses_exec):
    """On bare-fork platforms the runner is forked with the GC frozen and left frozen, so a later
    full GC can't split the COW-shared pages; when the child execs there is no sharing, so skip it."""
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: platform_uses_exec)
    mock_gc = mocker.patch("airflow.jobs.triggerer_job_runner.gc", autospec=True)
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )
    manager = mocker.MagicMock()
    manager.attach_mock(mock_gc.freeze, "freeze")
    manager.attach_mock(base_start, "start")

    TriggerRunnerSupervisor.start(job=Job(id=999), capacity=10)

    mock_gc.unfreeze.assert_not_called()
    if platform_uses_exec:
        mock_gc.freeze.assert_not_called()
        base_start.assert_called_once()
    else:
        # Freeze must happen before the fork (super().start) and never unfreeze.
        assert [c[0] for c in manager.mock_calls] == ["freeze", "start"]


@pytest.mark.parametrize("option_value", ["True", "False"])
def test_start_ignores_execute_tasks_new_python_interpreter(mocker, option_value):
    """
    ``[core] execute_tasks_new_python_interpreter`` is a task-process opt-in and must not reach the
    runner child, which only follows the platform gate (pinned to bare fork by ``_force_bare_fork``).
    """
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )

    with conf_vars({("core", "execute_tasks_new_python_interpreter"): option_value}):
        TriggerRunnerSupervisor.start(job=Job(id=999), capacity=10)

    assert base_start.call_args.kwargs["use_exec"] is False


@pytest.fixture
def supervisor_builder(mocker, session):
    def builder(job=None):
        import psutil

        if not job:
            job = Job()
            session.add(job)
            session.flush()

        process = mocker.Mock(spec=psutil.Process, pid=10 * job.id + 1)
        # Create a mock stdin that has both write and send methods
        mock_stdin = mocker.Mock(spec=socket)
        mock_stdin.write = mocker.Mock()
        mock_stdin.send.side_effect = len

        proc = TriggerRunnerSupervisor(
            process_log=mocker.Mock(spec=FilteringBoundLogger),
            id=job.id,
            job=job,
            pid=process.pid,
            stdin=mock_stdin,
            process=process,
            capacity=10,
        )
        # Mock the selector
        mock_selector = mocker.Mock(spec=selectors.DefaultSelector)
        mock_selector.select.return_value = []

        # Set the selector on the process
        proc.selector = mock_selector
        return proc

    return builder


class InProcessTriggerComms:
    """Runner-side comms that deliver requests straight to a supervisor in the same process.

    Every request goes through the same msgpack framing, ``handle_requests`` decode and
    ``send_msg`` encode as the socket path, but synchronously: no subprocess, no selector and no
    wall-clock waits, so a test can drive both halves of the triggerer deterministically.
    """

    def __init__(self, supervisor: TriggerRunnerSupervisor):
        self._supervisor = supervisor
        # stdin is the Mock(spec=socket) that supervisor_builder installs
        self._stdin = typing.cast("MagicMock", supervisor.stdin)
        self._requests = supervisor.handle_requests(log=MagicMock(spec=FilteringBoundLogger))
        next(self._requests)
        self._ids = itertools.count()
        self._request_decoder = msgspec.msgpack.Decoder(_RequestFrame)
        self._response_decoder = msgspec.msgpack.Decoder(_ResponseFrame)
        self._body_decoder: TypeAdapter[ToTriggerRunner] = TypeAdapter(ToTriggerRunner)
        self._error_decoder: TypeAdapter[ErrorResponse] = TypeAdapter(ErrorResponse)

    async def asend(self, msg: ToTriggerSupervisor) -> ToTriggerRunner | None:
        # Stamped the way TriggerCommsDecoder.asend does it: with no TI in scope the
        # SetRenderedFields handler skips its write and still answers OK, which a test that
        # asserts only on the send cannot see.
        trigger_ti = _current_trigger_ti.get()
        frame = _RequestFrame(
            id=next(self._ids), body=msg.model_dump(), ti_id=trigger_ti.id if trigger_ti else None
        )
        self._stdin.send.reset_mock()
        self._requests.send(self._request_decoder.decode(frame.as_bytes()[4:]))
        (raw,), _ = self._stdin.send.call_args
        response = self._response_decoder.decode(raw[4:])
        assert response.id == frame.id
        if response.error is not None:
            # Raised, not asserted, so a caller meets the exception CommsDecoder._from_frame
            # raises for the same response.
            raise AirflowRuntimeError(error=self._error_decoder.validate_python(response.error))
        return self._body_decoder.validate_python(response.body)


def test_supervisor_stores_team_name(supervisor_builder, mocker, session):
    """TriggerRunnerSupervisor stores team_name field."""
    job = Job()
    session.add(job)
    session.flush()

    import psutil

    process = mocker.Mock(spec=psutil.Process, pid=99)
    mock_stdin = mocker.Mock(spec=socket)

    proc = TriggerRunnerSupervisor(
        process_log=mocker.Mock(spec=FilteringBoundLogger),
        id=job.id,
        job=job,
        pid=process.pid,
        stdin=mock_stdin,
        process=process,
        capacity=10,
        team_name="team_x",
    )
    assert proc.team_name == "team_x"

    proc_global = TriggerRunnerSupervisor(
        process_log=mocker.Mock(spec=FilteringBoundLogger),
        id=job.id,
        job=job,
        pid=process.pid,
        stdin=mock_stdin,
        process=process,
        capacity=10,
        team_name=None,
    )
    assert proc_global.team_name is None


def test_run_invokes_seams_in_order(supervisor_builder, mocker):
    """run() enters run_context, drives run_once while not should_stop, then exits run_context."""
    from contextlib import contextmanager

    supervisor = supervisor_builder()
    events: list[str] = []

    @contextmanager
    def fake_run_context(self):
        events.append("enter")
        try:
            yield
        finally:
            events.append("exit")

    counter = {"n": 0}

    def fake_run_once(self):
        counter["n"] += 1
        events.append(f"tick-{counter['n']}")

    mocker.patch.object(TriggerRunnerSupervisor, "run_context", fake_run_context)
    mocker.patch.object(TriggerRunnerSupervisor, "run_once", fake_run_once)
    mocker.patch.object(TriggerRunnerSupervisor, "should_stop", side_effect=lambda: counter["n"] >= 3)
    mocker.patch.object(TriggerRunnerSupervisor, "is_alive", return_value=True)

    supervisor.run()

    assert events == ["enter", "tick-1", "tick-2", "tick-3", "exit"]


@pytest.mark.parametrize("json_logs", [True, False])
def test_process_log_messages_configures_logging_matching_json_logs(supervisor_builder, mocker, json_logs):
    """_process_log_messages_from_subprocess() must reconfigure logging using the
    configured ``logging.json_logs`` value rather than the default
    ``json_output=False``.
    This generator reconfigures structlog globally when first primed. Failing to
    propagate the configured JSON logging mode can leave the triggerer with an
    inconsistent logging configuration and break subprocess log forwarding.
    """
    supervisor = supervisor_builder()

    configure_logging = mocker.patch("airflow.sdk.log.configure_logging")
    mocker.patch("airflow.sdk.log.logging_processors")

    with conf_vars({("logging", "json_logs"): str(json_logs)}):
        gen = supervisor._process_log_messages_from_subprocess()
        next(gen)  # prime the generator -- this is what calls configure_logging()

    configure_logging.assert_called_once_with(json_output=json_logs)


def test_client_delegates_to_make_client_and_caches_result(supervisor_builder, mocker):
    """``supervisor.client`` delegates to ``make_client`` (the subclass-override hook)
    and caches the result across accesses."""
    supervisor = supervisor_builder()
    make_client = mocker.patch.object(
        TriggerRunnerSupervisor,
        "make_client",
        autospec=True,
        return_value=mocker.sentinel.client,
    )

    first = supervisor.client
    second = supervisor.client

    assert first is second is mocker.sentinel.client  # cached — same object
    make_client.assert_called_once_with(supervisor)


@pytest.mark.parametrize("has_job", [True, False])
def test_handle_requests_sends_the_trigger_ti_id_header_only_for_the_frames_own_requests(
    supervisor_builder, jobless_supervisor, mocker, has_job
):
    ti_id = uuid.uuid4()
    expected = str(ti_id) if has_job else None
    seen: dict[str, str | None] = {}
    supervisor = supervisor_builder() if has_job else jobless_supervisor

    def handler(request: httpx2.Request) -> httpx2.Response:
        key = request.url.path.rsplit("/", 1)[-1]
        seen[key] = request.headers.get(TRIGGER_TI_ID_HEADER)
        if key == "with-trigger":
            other_thread = threading.Thread(
                target=lambda: supervisor.client.xcoms.get("d", "r", "t", "from-thread")
            )
            other_thread.start()
            other_thread.join()
        return httpx2.Response(200, json={"key": key, "value": 1})

    in_process_api = mocker.patch("airflow.jobs.triggerer_job_runner.InProcessExecutionAPI", autospec=True)
    in_process_api.return_value.transport = httpx2.MockTransport(handler)
    requests = supervisor.handle_requests(log=mocker.Mock(spec=FilteringBoundLogger))
    next(requests)

    def get_xcom_body(key: str) -> dict:
        return GetXCom(key=key, dag_id="d", run_id="r", task_id="t").model_dump()

    requests.send(_RequestFrame(id=1, body=get_xcom_body("with-trigger"), ti_id=ti_id))
    requests.send(_RequestFrame(id=2, body=get_xcom_body("without-trigger")))

    assert seen == {"with-trigger": expected, "from-thread": None, "without-trigger": None}


def test_run_context_exits_when_subprocess_dies(supervisor_builder, mocker):
    """Breaking out of the loop on a dead subprocess still unwinds run_context."""
    from contextlib import contextmanager

    supervisor = supervisor_builder()
    events: list[str] = []

    @contextmanager
    def fake_run_context(self):
        events.append("enter")
        try:
            yield
        finally:
            events.append("exit")

    mocker.patch.object(TriggerRunnerSupervisor, "run_context", fake_run_context)
    mocker.patch.object(TriggerRunnerSupervisor, "run_once", side_effect=lambda: events.append("tick"))
    mocker.patch.object(TriggerRunnerSupervisor, "should_stop", return_value=False)
    mocker.patch.object(TriggerRunnerSupervisor, "is_alive", side_effect=[True, False])

    supervisor.run()

    assert events == ["enter", "tick", "exit"]


def _patch_run_once_database_work(mocker):
    for name in (
        "load_triggers",
        "handle_events",
        "handle_recovered_triggers",
        "handle_failed_triggers",
        "clean_unused",
        "heartbeat",
        "emit_metrics",
    ):
        mocker.patch.object(TriggerRunnerSupervisor, name, autospec=True)


@pytest.fixture
def triggerer_clock(mocker):
    return mocker.Mock(spec=time.monotonic, return_value=0.0)


@pytest.fixture
def watcher_clock(mocker):
    mock_time = mocker.patch("airflow.utils.log.watcher_log.time", autospec=True)
    mock_time.time.side_effect = time.time
    mock_time.monotonic.return_value = 0.0
    return mock_time.monotonic


@pytest.mark.parametrize("queue", ["events", "failed_triggers"])
@pytest.mark.parametrize("ready_reads", [0, 3])
def test_run_once_does_not_wait_between_batches(
    jobless_supervisor, mocker, triggerer_clock, queue, ready_reads
):
    jobless_supervisor.clock = triggerer_clock
    _patch_run_once_database_work(mocker)
    if queue == "events":
        jobless_supervisor.events.append(TriggerEventEntry(1, TriggerEvent(True), None))
    else:
        jobless_supervisor.failed_triggers.append((1, None))
    jobless_supervisor.selector.select.side_effect = [[(None, None)]] * ready_reads + [[]]
    service = mocker.patch.object(TriggerRunnerSupervisor, "_service_subprocess", autospec=True)
    check_exit = mocker.patch.object(TriggerRunnerSupervisor, "_check_subprocess_exit", autospec=True)

    jobless_supervisor.run_once()

    assert jobless_supervisor.selector.select.call_args_list == [mock.call(timeout=0)] * (ready_reads + 1)
    assert service.call_args_list == [mock.call(jobless_supervisor, 0)] * ready_reads
    if not ready_reads:
        check_exit.assert_called_once_with(jobless_supervisor)
    TriggerRunnerSupervisor.heartbeat.assert_called_once()


def test_backlog_limits_database_maintenance(jobless_supervisor, mocker, triggerer_clock):
    jobless_supervisor.clock = triggerer_clock
    _patch_run_once_database_work(mocker)
    jobless_supervisor.failed_triggers.append((1, None))
    jobless_supervisor.selector.select.return_value = []
    mocker.patch.object(TriggerRunnerSupervisor, "_check_subprocess_exit", autospec=True)

    for fraction, expected in [(0, 1), (0.5, 1), (1, 2)]:
        triggerer_clock.return_value = fraction * TRIGGER_MAINTENANCE_INTERVAL_SECONDS
        jobless_supervisor.run_once()
        assert TriggerRunnerSupervisor.load_triggers.call_count == expected
        assert TriggerRunnerSupervisor.clean_unused.call_count == expected

    assert TriggerRunnerSupervisor.handle_failed_triggers.call_count == 3
    assert TriggerRunnerSupervisor.heartbeat.call_count == 3


@pytest.mark.parametrize("runner_died", [False, True], ids=["deadline", "runner-exit"])
def test_run_once_stops_draining_busy_sockets(jobless_supervisor, mocker, triggerer_clock, runner_died):
    """Return to queued work even when the runner keeps writing logs."""
    jobless_supervisor.clock = triggerer_clock
    _patch_run_once_database_work(mocker)
    jobless_supervisor.events.append(TriggerEventEntry(1, TriggerEvent(True), None))
    # An extra poll fails the test instead of hanging if the loop loses its bound.
    expected_reads = 1 if runner_died else 2
    jobless_supervisor.selector.select.side_effect = [[(None, None)]] * expected_reads

    def service_log_line(supervisor, timeout):
        assert timeout == 0
        if runner_died:
            supervisor._exit_code = 1
        else:
            triggerer_clock.return_value += RUNNER_SOCKET_DRAIN_BUDGET_SECONDS / 2

    service = mocker.patch.object(
        TriggerRunnerSupervisor, "_service_subprocess", autospec=True, side_effect=service_log_line
    )

    jobless_supervisor.run_once()

    assert service.call_count == expected_reads
    TriggerRunnerSupervisor.handle_events.assert_called_once()
    TriggerRunnerSupervisor.heartbeat.assert_called_once()


def test_run_once_keeps_servicing_runner_activity_for_a_second(jobless_supervisor, mocker, triggerer_clock):
    """Log lines and requests from the runner don't each start another pass of database work."""
    jobless_supervisor.clock = triggerer_clock
    _patch_run_once_database_work(mocker)
    triggerer_clock.return_value = 100.0

    def service_log_line(self, _):
        triggerer_clock.return_value += 0.3

    service = mocker.patch.object(
        TriggerRunnerSupervisor, "_service_subprocess", autospec=True, side_effect=service_log_line
    )

    jobless_supervisor.run_once()

    assert [c.args[1] for c in service.call_args_list] == pytest.approx([1.0, 0.7, 0.4, 0.1])
    TriggerRunnerSupervisor.clean_unused.assert_called_once()


@pytest.mark.parametrize(
    "runner_activity",
    [
        pytest.param(
            lambda self: self.events.append(
                TriggerEventEntry(trigger_id=1, event=TriggerEvent(True), persist_seq=None)
            ),
            id="event",
        ),
        pytest.param(lambda self: self.failed_triggers.append((1, None)), id="failure"),
        pytest.param(lambda self: setattr(self, "_exit_code", 1), id="runner-exit"),
    ],
)
def test_run_once_stops_waiting_when_the_runner_needs_handling(jobless_supervisor, mocker, runner_activity):
    """Events, failures and a runner exit are handled without waiting out the second."""
    _patch_run_once_database_work(mocker)
    service = mocker.patch.object(
        TriggerRunnerSupervisor,
        "_service_subprocess",
        autospec=True,
        side_effect=lambda self, _: runner_activity(self),
    )

    jobless_supervisor.run_once()

    service.assert_called_once()
    TriggerRunnerSupervisor.clean_unused.assert_called_once()


@pytest.fixture
def jobless_supervisor(mocker):
    """Build a TriggerRunnerSupervisor with ``job=None`` for testing the optional-job path."""
    import psutil

    process = mocker.Mock(spec=psutil.Process, pid=42)
    mock_stdin = mocker.Mock(spec=socket)
    mock_stdin.write = mocker.Mock()
    mock_stdin.send.side_effect = len

    supervisor = TriggerRunnerSupervisor(
        process_log=mocker.Mock(spec=FilteringBoundLogger),
        id=uuid.uuid4(),
        job=None,
        pid=process.pid,
        stdin=mock_stdin,
        process=process,
        capacity=10,
    )
    mock_selector = mocker.Mock(spec=selectors.DefaultSelector)
    mock_selector.select.return_value = []
    supervisor.selector = mock_selector
    yield supervisor
    # Drain any log uploads submitted during the test so a failing test cannot
    # leak the pool's threads into the next test.
    supervisor._log_upload_executor.shutdown(wait=True)


@pytest.fixture
def blocked_log_upload_pool(jobless_supervisor):
    """Occupy every log upload worker, with one trigger log upload queued behind them."""
    release_uploads = threading.Event()
    max_workers = jobless_supervisor._log_upload_executor._max_workers
    workers_started = [threading.Event() for _ in range(max_workers)]

    def blocked_upload(started: threading.Event) -> None:
        started.set()
        release_uploads.wait(timeout=10)

    # One worker runs a real pending upload, so a forced kill reports it in flight.
    in_flight_factory = MagicMock(spec=TriggerLoggingFactory)
    in_flight_factory.log_path = "inflight/path.log"
    in_flight_factory.upload_to_remote.side_effect = lambda: blocked_upload(workers_started[0])
    jobless_supervisor.logger_cache[9] = in_flight_factory
    jobless_supervisor.finalize_trigger_log(9)
    workers = [
        jobless_supervisor._log_upload_executor.submit(blocked_upload, started)
        for started in workers_started[1:]
    ]
    for started in workers_started:
        assert started.wait(timeout=10)
    factory = MagicMock(spec=TriggerLoggingFactory)
    factory.log_path = "some/path.log"
    jobless_supervisor.logger_cache[7] = factory
    jobless_supervisor.finalize_trigger_log(7)
    (queued,) = jobless_supervisor._pending_log_uploads[factory.log_path]
    try:
        yield SimpleNamespace(workers=workers, factory=factory, queued=queued)
    finally:
        release_uploads.set()
        for worker in workers:
            worker.result(timeout=10)


def _wait_for_log_uploads(supervisor, timeout: float = 10.0) -> None:
    """Block until every log upload submitted so far has finished.

    Unlike ``shutdown(wait=True)`` this leaves the pool usable, so it is the
    sync point for assertions that need uploads to have completed mid-test;
    the ``jobless_supervisor`` fixture shuts the pool down at teardown.
    """
    deadline = time.monotonic() + timeout
    while True:
        with supervisor._pending_log_uploads_lock:
            futures = [future for pending in supervisor._pending_log_uploads.values() for future in pending]
        if not futures:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError("timed out waiting for pending log uploads to finish")
        wait(futures, timeout=remaining)


def test_start_without_job_generates_uuid_id(mocker):
    """start() called without a Job should generate a UUID for the supervisor id."""
    from airflow.sdk.execution_time.supervisor import WatchedSubprocess

    fake_proc = mocker.Mock()
    captured: dict = {}

    @classmethod
    def fake_super_start(cls, **kwargs):
        captured.update(kwargs)
        return fake_proc

    mocker.patch.object(WatchedSubprocess, "start", fake_super_start)

    TriggerRunnerSupervisor.start(capacity=10)

    assert isinstance(captured["id"], uuid.UUID)
    assert captured["job"] is None
    fake_proc.send_msg.assert_called_once()


@pytest.mark.parametrize("channel", ["logs", "stdout", "stderr"])
def test_send_msg_drains_output_while_runner_is_blocked_writing_it(jobless_supervisor, mocker, channel):
    mocker.patch.object(TriggerRunnerSupervisor, "_check_subprocess_exit", autospec=True, return_value=None)
    mocker.patch("airflow.sdk.log.configure_logging", autospec=True)
    jobless_supervisor.process_log = structlog.get_logger(logger_name="test")
    parents, children = {}, {}
    for name in ("stdout", "stderr", "requests", "logs"):
        parents[name], children[name] = socketpair()
    jobless_supervisor.stdin = parents["requests"]
    selector = selectors.DefaultSelector()
    jobless_supervisor.selector = selector
    jobless_supervisor._register_pipe_readers(
        parents["stdout"], parents["stderr"], parents["requests"], parents["logs"], data={}
    )
    # Both payloads are far larger than any socket buffer, so each side blocks until the other reads.
    output = b'{"level": "debug", "event": "' + b"x" * 1000 + b'"}\n'
    value = "v" * (4 * 1024 * 1024)
    received = bytearray()

    def runner():
        # Like a runner whose event loop is stuck writing output: it reads the response only after
        # that output has been drained.
        children[channel].sendall(output * 4096)
        length = int.from_bytes(children["requests"].recv(4, MSG_WAITALL), byteorder="big")
        while len(received) < length:
            received.extend(children["requests"].recv(65536))

    runner_thread = threading.Thread(target=runner, daemon=True)
    sender_thread = threading.Thread(
        target=jobless_supervisor.send_msg,
        args=(VariableResult(key="k", value=value),),
        kwargs={"request_id": 1},
        daemon=True,
    )
    try:
        runner_thread.start()
        sender_thread.start()
        sender_thread.join(timeout=10)
        runner_thread.join(timeout=10)

        assert not sender_thread.is_alive()
        assert not runner_thread.is_alive()
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(received)
        assert frame.body["value"] == value
        assert parents["requests"].gettimeout() is None

        # A select taken before the send can still list the drained socket as readable.
        drained = parents[channel]
        assert not drained.getblocking()
        with contextlib.suppress(BlockingIOError):
            while drained.recv(65536):
                pass
        stale_events = [(selector.get_key(drained), selectors.EVENT_READ)]
        with mock.patch.object(selector, "select", autospec=True, return_value=stale_events):
            jobless_supervisor._service_subprocess(0)
    finally:
        selector.close()
        for sock in (*parents.values(), *children.values()):
            sock.close()


def test_send_msg_completes_response_when_output_handler_fails(jobless_supervisor, mocker):
    mocker.patch.object(TriggerRunnerSupervisor, "_check_subprocess_exit", autospec=True, return_value=None)
    value = "v" * (4 * 1024 * 1024)
    mocker.patch.object(
        TriggerRunnerSupervisor,
        "_handle_request",
        autospec=True,
        side_effect=lambda self, msg, log, req_id: self.send_msg(
            VariableResult(key="k", value=value), request_id=req_id
        ),
    )
    request_parent, request_child = socketpair()
    log_parent, log_child = socketpair()
    jobless_supervisor.stdin = request_parent
    selector = selectors.DefaultSelector()
    jobless_supervisor.selector = selector
    selector.register(
        request_parent,
        selectors.EVENT_READ,
        supervisor.length_prefixed_frame_reader(
            jobless_supervisor.handle_requests(mocker.Mock(spec=FilteringBoundLogger)),
            on_close=selector.unregister,
        ),
    )
    handler_error = OSError("No space left on device")

    def read_log_lines():
        # Like the real log readers: the error leaves the generator, which cannot read again after it.
        for _ in range(3):
            yield
        raise handler_error

    selector.register(
        log_parent,
        selectors.EVENT_READ,
        supervisor.make_buffered_socket_reader(read_log_lines(), on_close=selector.unregister),
    )
    received = bytearray()
    raised: list[Exception] = []

    def runner():
        request = _RequestFrame(id=1, body=MaskSecret(value="secret").model_dump())
        request_child.sendall(request.as_bytes())
        # Blocks until the supervisor drains it, so the log reader fails while the response is sent.
        # One 4 KiB read holds at most two lines, so the third line is always read during the send.
        log_child.sendall((b"x" * 2047 + b"\n") * 2048)
        length = int.from_bytes(request_child.recv(4, MSG_WAITALL), byteorder="big")
        while len(received) < length:
            received.extend(request_child.recv(65536))

    def service():
        try:
            jobless_supervisor._service_subprocess(5)
        except OSError as e:
            raised.append(e)

    runner_thread = threading.Thread(target=runner, daemon=True)
    service_thread = threading.Thread(target=service, daemon=True)
    try:
        runner_thread.start()
        service_thread.start()
        service_thread.join(timeout=10)
        runner_thread.join(timeout=10)

        assert not service_thread.is_alive()
        assert not runner_thread.is_alive()
        frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(received)
        assert frame.id == 1
        assert frame.body["value"] == value
        # No error frame follows the response; the error stops the supervisor loop instead.
        request_child.setblocking(False)
        with pytest.raises(BlockingIOError):
            request_child.recv(1)
        assert raised == [handler_error]
        # The error is raised once: kill() services the subprocess again while the triggerer stops.
        jobless_supervisor._service_subprocess(0)
    finally:
        selector.close()
        for sock in (request_parent, request_child, log_parent, log_child):
            sock.close()


def test_heartbeat_raises_without_job(jobless_supervisor, mocker):
    """heartbeat() must fail loudly when job is None so missing subclass overrides surface."""
    perform_heartbeat = mocker.patch("airflow.jobs.triggerer_job_runner.perform_heartbeat")

    with pytest.raises(RuntimeError, match="must override this method"):
        jobless_supervisor.heartbeat()

    perform_heartbeat.assert_not_called()


def test_heartbeat_watchdog(supervisor_builder, mocker):
    """heartbeat() fires when the subprocess is active, skips when silent, and only arms the
    silence flag once (so the error is logged once, not on every subsequent call)."""
    supervisor = supervisor_builder()
    perform_heartbeat_mock = mocker.patch("airflow.jobs.triggerer_job_runner.perform_heartbeat")

    # Within threshold — heartbeat fires
    supervisor._last_runner_comms = time.monotonic() - 5.0
    supervisor.heartbeat()
    perform_heartbeat_mock.assert_called_once()

    # Just inside threshold (29.9s < 30s default) — still fires
    supervisor._last_runner_comms = time.monotonic() - 29.9
    supervisor.heartbeat()
    assert perform_heartbeat_mock.call_count == 2

    # Beyond threshold — heartbeat skips and silence flag is set
    supervisor._last_runner_comms = time.monotonic() - 9999.0
    supervisor.heartbeat()
    assert perform_heartbeat_mock.call_count == 2
    assert supervisor._runner_comms_silence_logged is True

    # Subsequent silent heartbeats don't re-arm the flag (error logged only once)
    supervisor.heartbeat()
    supervisor.heartbeat()
    assert perform_heartbeat_mock.call_count == 2
    assert supervisor._runner_comms_silence_logged is True

    # Once the subprocess speaks again the flag resets and heartbeat resumes
    supervisor._last_runner_comms = time.monotonic()
    supervisor.heartbeat()
    assert perform_heartbeat_mock.call_count == 3
    assert supervisor._runner_comms_silence_logged is False


def test_heartbeat_watchdog_disabled_when_threshold_is_zero(supervisor_builder, mocker):
    """Setting runner_health_check_threshold=0 disables the watchdog; heartbeat always fires."""
    supervisor = supervisor_builder()
    mocker.patch.object(type(supervisor), "runner_health_check_threshold", new=0)
    perform_heartbeat_mock = mocker.patch("airflow.jobs.triggerer_job_runner.perform_heartbeat")

    supervisor._last_runner_comms = time.monotonic() - 9999.0

    supervisor.heartbeat()

    perform_heartbeat_mock.assert_called_once()


@pytest.mark.parametrize(
    ("unread_socket", "heartbeat_expected"),
    [
        pytest.param("requests", True, id="unread-request"),
        pytest.param("logs", False, id="unread-logs-only"),
    ],
)
def test_heartbeat_watchdog_counts_unread_runner_request(
    supervisor_builder, mocker, unread_socket, heartbeat_expected
):
    """A request the runner sent while the loop was busy with other work shows that the runner is alive."""
    supervisor = supervisor_builder()
    perform_heartbeat_mock = mocker.patch(
        "airflow.jobs.triggerer_job_runner.perform_heartbeat", autospec=True
    )
    runner_requests, requests = socketpair()
    runner_logs, logs = socketpair()

    with runner_requests, requests, runner_logs, logs, selectors.DefaultSelector() as selector:
        selector.register(requests, selectors.EVENT_READ)
        selector.register(logs, selectors.EVENT_READ)
        supervisor.selector = selector
        supervisor.stdin = requests
        # The work after the last read of the sockets took longer than the threshold.
        supervisor._last_runner_comms = time.monotonic() - 31.0
        {"requests": runner_requests, "logs": runner_logs}[unread_socket].sendall(b"sent in that time")

        supervisor.heartbeat()

    assert perform_heartbeat_mock.called is heartbeat_expected


@pytest.mark.parametrize("request_fails", [False, True], ids=["answered", "failed"])
def test_heartbeat_watchdog_does_not_count_time_spent_on_runner_request(
    supervisor_builder, mocker, request_fails, triggerer_clock
):
    """The runner waits for the reply to its request, so that time says nothing about its event loop."""
    supervisor = supervisor_builder()
    supervisor.clock = triggerer_clock
    over_threshold = supervisor.runner_health_check_threshold + 1
    perform_heartbeat_mock = mocker.patch(
        "airflow.jobs.triggerer_job_runner.perform_heartbeat", autospec=True
    )
    mocker.patch.object(TriggerRunnerSupervisor, "make_client", autospec=True)

    def get_xcom_for_longer_than_threshold(client, msg):
        triggerer_clock.return_value += over_threshold
        if request_fails:
            raise RuntimeError("API server did not answer")
        return OKResponse(ok=True), {}

    mocker.patch(
        "airflow.jobs.triggerer_job_runner.handle_get_xcom",
        autospec=True,
        side_effect=get_xcom_for_longer_than_threshold,
    )
    requests = supervisor.handle_requests(log=mocker.Mock(spec=FilteringBoundLogger))
    next(requests)
    # The runner's previous request was handled just before this one arrived.
    supervisor._last_runner_comms = triggerer_clock.return_value

    requests.send(
        _RequestFrame(id=1, body=GetXCom(key="k", dag_id="d", run_id="r", task_id="t").model_dump())
    )
    supervisor.heartbeat()
    perform_heartbeat_mock.assert_called_once()

    triggerer_clock.return_value += over_threshold
    supervisor.heartbeat()
    perform_heartbeat_mock.assert_called_once()


def _is_trigger_delete(statement: str) -> bool:
    return "delete from trigger" in " ".join(statement.lower().replace('"', "").replace("`", "").split())


def test_clean_unused_retries_failed_batches_in_new_transactions(jobless_supervisor, session):
    session.add(Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}))
    session.commit()

    delete_attempt_count = 0
    begin_count = 0

    def fail_first_two_deletes(connection, cursor, statement, parameters, context, executemany):
        nonlocal delete_attempt_count
        if _is_trigger_delete(statement):
            delete_attempt_count += 1
            if delete_attempt_count <= 2:
                raise OperationalError(statement, parameters, RuntimeError("injected cleanup failure"))

    def count_begin(cleanup_session, transaction, connection):
        nonlocal begin_count
        begin_count += 1

    event.listen(session.bind, "before_cursor_execute", fail_first_two_deletes)
    event.listen(session.__class__, "after_begin", count_begin)
    try:
        jobless_supervisor.clean_unused()
    finally:
        event.remove(session.bind, "before_cursor_execute", fail_first_two_deletes)
        event.remove(session.__class__, "after_begin", count_begin)

    assert (delete_attempt_count, begin_count) == (3, 3)
    session.expire_all()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 0


@pytest.mark.backend("postgres")
def test_clean_unused_recovers_after_the_database_connection_drops(jobless_supervisor, session):
    session.add(Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}))
    session.commit()

    killer_engine = create_engine(session.bind.url, poolclass=NullPool)
    terminated = []

    def terminate_connection_before_delete(connection, cursor, statement, parameters, context, executemany):
        if not terminated and _is_trigger_delete(statement):
            backend_pid = connection.connection.dbapi_connection.info.backend_pid
            with killer_engine.connect() as killer:
                terminated.append(
                    killer.execute(
                        text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": backend_pid}
                    ).scalar()
                )

    event.listen(session.bind, "before_cursor_execute", terminate_connection_before_delete)
    try:
        jobless_supervisor.clean_unused()
    finally:
        event.remove(session.bind, "before_cursor_execute", terminate_connection_before_delete)
        killer_engine.dispose()

    assert terminated == [True]
    session.expire_all()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 0


def test_metric_tags_default_uses_job_hostname(supervisor_builder):
    """metric_tags() defaults to {"hostname": job.hostname} when a job is present."""
    supervisor = supervisor_builder()

    assert supervisor.metric_tags() == {"hostname": supervisor.job.hostname}


def test_metric_tags_raises_without_job(jobless_supervisor):
    """metric_tags() must fail loudly when job is None — empty tags would crash emit_metrics()."""
    with pytest.raises(RuntimeError, match="must override this method"):
        jobless_supervisor.metric_tags()


def test_emit_metrics_uses_metric_tags_override(jobless_supervisor, mocker):
    """Subclasses can supply tags by overriding metric_tags() instead of threading args."""
    gauge = mocker.patch("airflow.jobs.triggerer_job_runner.stats.gauge")
    mocker.patch.object(
        TriggerRunnerSupervisor,
        "metric_tags",
        return_value={"hostname": "astro-host", "deployment": "demo"},
    )

    jobless_supervisor.emit_metrics()

    # Three triggerer gauges, and the failing-triggers gauge once per trigger kind
    assert gauge.call_count == 3 + 3
    for call in gauge.call_args_list:
        tags = {k: v for k, v in call.kwargs["tags"].items() if k != "trigger_kind"}
        assert tags == {"hostname": "astro-host", "deployment": "demo"}


def test_load_triggers_raises_without_job(jobless_supervisor, mocker):
    """load_triggers() must fail loudly when job is None so missing subclass overrides surface."""
    assign_unassigned = mocker.patch("airflow.jobs.triggerer_job_runner.Trigger.assign_unassigned")
    ids_for_triggerer = mocker.patch("airflow.jobs.triggerer_job_runner.Trigger.ids_for_triggerer")
    update_triggers = mocker.patch.object(TriggerRunnerSupervisor, "update_triggers")

    with pytest.raises(RuntimeError, match="must override this method"):
        jobless_supervisor.load_triggers()

    assign_unassigned.assert_not_called()
    ids_for_triggerer.assert_not_called()
    update_triggers.assert_not_called()


def test_load_triggers_passes_team_name(supervisor_builder, mocker):
    """load_triggers passes team_name to assign_unassigned and ids_for_triggerer."""
    proc = supervisor_builder()
    proc.team_name = "team_x"

    assign_unassigned = mocker.patch("airflow.jobs.triggerer_job_runner.Trigger.assign_unassigned")
    ids_for_triggerer = mocker.patch(
        "airflow.jobs.triggerer_job_runner.Trigger.ids_for_triggerer", return_value=[1, 2]
    )
    mocker.patch.object(TriggerRunnerSupervisor, "update_triggers")

    proc.load_triggers()

    assign_unassigned.assert_called_once_with(
        proc.job.id,
        proc.capacity,
        proc.health_check_threshold,
        queues=proc.queues,
        team_name="team_x",
    )
    ids_for_triggerer.assert_called_once_with(proc.job.id, queues=proc.queues, team_name="team_x")


def test_create_workload_uses_supervisor_id_without_job(jobless_supervisor, mocker):
    """_create_workload() should fall back to self.id for the log filename when job is None."""
    trigger = mocker.Mock()
    trigger.id = 7
    trigger.classpath = "some.path.Trigger"
    trigger.encrypted_kwargs = ""
    trigger.consecutive_failures = None  # nothing recorded on the row
    trigger.task_instance.dag_version_id = uuid.uuid4()
    trigger.task_instance.task_id = "t"
    trigger.task_instance.trigger_timeout = None
    trigger.task_instance.region_id = uuid.UUID(int=0)
    trigger.task_instance.region_index = -1

    mocker.patch(
        "airflow.jobs.triggerer_job_runner.task_instance_to_runtime",
        autospec=True,
        return_value=mocker.Mock(spec=TaskInstanceDTO),
    )

    serialized_dag = mocker.Mock(spec=SerializedDAG)
    task = mocker.Mock(start_from_trigger=False)
    serialized_dag.get_task.return_value = task
    serdag_resolver = mocker.Mock(spec=BatchSerializedDagResolver)
    serdag_resolver.resolve.return_value = (mocker.Mock(spec=SerializedDagModel), serialized_dag)

    render_log_fname = mocker.Mock(return_value="/logs/ti")

    jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(spec=DBDagBag),
        serdag_resolver=serdag_resolver,
        render_log_fname=render_log_fname,
        session=mocker.Mock(),
    )

    factory = jobless_supervisor.logger_cache[trigger.id]
    assert factory.log_path == f"/logs/ti.trigger.{jobless_supervisor.id}.log"
    assert jobless_supervisor.trigger_kinds[trigger.id] == "task"


@pytest.mark.parametrize(
    "pinned", [True, False], ids=["pinned-uses-run-created-version", "unpinned-uses-latest-version"]
)
def test_create_workload_resolves_serialized_dag_from_run(jobless_supervisor, mocker, pinned):
    """The trigger should load the run's Dag version: created version if pinned, latest otherwise."""
    run_created_version = uuid.uuid4()
    latest_version = uuid.uuid4()
    bumped_ti_version = uuid.uuid4()

    trigger = mocker.Mock()
    trigger.id = 8
    trigger.classpath = "some.path.Trigger"
    trigger.encrypted_kwargs = ""
    trigger.consecutive_failures = None  # nothing recorded on the row
    trigger.task_instance.dag_version_id = bumped_ti_version
    trigger.task_instance.task_id = "t"
    trigger.task_instance.trigger_timeout = None
    trigger.task_instance.region_id = uuid.UUID(int=0)
    trigger.task_instance.region_index = -1

    dag_run = mocker.Mock(spec=DagRun)
    dag_run.dag_id = "test_dag"
    dag_run.bundle_version = "some-bundle-version" if pinned else None
    dag_run.created_dag_version_id = run_created_version
    dag_run.dag_run_data = mocker.Mock()
    dag_run.dag_run_data.model_dump.return_value = {}
    trigger.task_instance.get_dagrun.return_value = dag_run

    mocker.patch.object(
        DagVersion, "get_latest_version", return_value=mocker.Mock(spec=DagVersion, id=latest_version)
    )
    mocker.patch(
        "airflow.jobs.triggerer_job_runner.task_instance_to_runtime",
        autospec=True,
        return_value=mocker.Mock(spec=TaskInstanceDTO),
    )

    dag_bag = DBDagBag()
    serialized_dag_model = mocker.Mock()
    task = mocker.Mock(start_from_trigger=True)
    serialized_dag_model.dag.get_task.return_value = task
    serialized_dag_model.data = {}
    mocker.patch.object(dag_bag, "get_serialized_dag_model", return_value=serialized_dag_model)

    session = mocker.Mock()
    jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=dag_bag,
        render_log_fname=mocker.Mock(return_value="/logs/ti"),
        session=session,
    )

    expected_version = run_created_version if pinned else latest_version
    dag_bag.get_serialized_dag_model.assert_called_once_with(version_id=expected_version, session=session)


def test_build_trigger_workloads_batches_serdag_resolution(session, supervisor_builder, dag_maker, mocker):
    """Each batch loads the current serialized Dag once for all triggers of the run."""
    with dag_maker(serialized=True):
        for i in range(6):
            EmptyOperator(task_id=f"task_{i}")
    run = dag_maker.create_dagrun()
    assert run.bundle_version is None  # unpinned: every trigger resolves through the latest version

    trigger_ids = []
    for ti in run.task_instances:
        trigger_orm = Trigger.from_object(TimeDeltaTrigger(datetime.timedelta(days=7)))
        session.add(trigger_orm)
        session.flush()
        ti.trigger_id = trigger_orm.id
        trigger_ids.append(trigger_orm.id)
    session.commit()

    get_latest_version = mocker.spy(DagVersion, "get_latest_version")
    get_serialized_dag_model = mocker.spy(DBDagBag, "get_serialized_dag_model")
    supervisor = supervisor_builder()
    first_batch_ids = set(trigger_ids[:3])
    second_batch_ids = set(trigger_ids[3:])

    first_batch = supervisor.build_trigger_workloads(first_batch_ids)

    assert {workload.id for workload in first_batch} == first_batch_ids
    assert all(workload.dag_data is None for workload in first_batch)
    assert get_latest_version.call_count == 1
    assert get_serialized_dag_model.call_count == 1

    for task in dag_maker.dag.tasks:
        task.start_from_trigger = True
    updated_dag = LazyDeserializedDAG.from_dag(dag_maker.dag)
    assert SerializedDagModel.write_dag(updated_dag, bundle_name=dag_maker.bundle_name, session=session)
    session.commit()

    second_batch = supervisor.build_trigger_workloads(second_batch_ids)

    assert {workload.id for workload in second_batch} == second_batch_ids
    assert get_latest_version.call_count == 2
    assert get_serialized_dag_model.call_count == 2
    for workload in second_batch:
        assert workload.dag_data is not None
        task = DagSerialization.from_dict(workload.dag_data).get_task(workload.ti.task_id)
        assert task.start_from_trigger is True


def test_load_triggers_survives_task_missing_from_resolved_dag_version(supervisor_builder, session, caplog):
    """
    A deferred TI's task may be missing from the Dag version an unpinned run resolves to
    (latest), e.g. after the task was renamed. TaskNotFound must not escape workload
    building — it previously killed the whole triggerer, and assign_unassigned re-handing
    the trigger to the restarted triggerer produced a crash loop. Instead the trigger
    gets a plain workload (no dag_data) and a warning is logged.
    """
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    _, run, trigger_orm, _ = create_trigger_in_db(session, trigger)
    assert run.bundle_version is None  # unpinned run resolves to the latest version

    # The Dag is edited: the deferred task is renamed away in the new latest version
    dag_v2 = DAG(dag_id="test_dag", schedule="@daily", start_date=pendulum.datetime(2023, 1, 1))
    BaseOperator(task_id="renamed_ti", dag=dag_v2)
    SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag_v2), bundle_name="testing")
    session.commit()

    job = Job(heartrate=10)
    job.job_type = "TriggererJob"
    job.latest_heartbeat = timezone.utcnow()
    session.add(job)
    session.flush()
    supervisor = supervisor_builder(job=job)
    session.commit()

    supervisor.load_triggers()

    workload = next(w for w in supervisor.creating_triggers if w.id == trigger_orm.id)
    assert workload.dag_data is None
    assert "Task not found in resolved Dag version; building plain workload" in caplog


def test_create_workload_sets_up_logging_for_callback_trigger(jobless_supervisor, mocker):
    """_create_workload() populates logger_cache for callback triggers so their logs are captured."""
    callback_id = uuid.uuid4()
    callback = mocker.Mock()
    callback.id = callback_id
    callback.data = {
        "dag_id": "test_dag",
        "kwargs": {"context": {"dag_run": {"dag_id": "test_dag", "dag_run_id": "manual__2024-01-01"}}},
    }

    trigger = mocker.Mock()
    trigger.id = 8
    trigger.classpath = "airflow.triggers.callback.CallbackTrigger"
    trigger.encrypted_kwargs = ""
    trigger.consecutive_failures = None  # nothing recorded on the row
    trigger.task_instance = None
    trigger.assets = None
    trigger.callback = callback

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(),
        render_log_fname=mocker.Mock(),
        session=mocker.Mock(),
    )

    assert workload is not None
    factory = jobless_supervisor.logger_cache[trigger.id]
    assert factory.log_path == f"triggerer_callbacks/test_dag/manual__2024-01-01/{callback_id}/callback.log"
    assert factory.ti is None
    assert workload.dag_run_data is None
    assert workload.dag_data is None


def test_create_workload_sets_watched_assets_for_asset_only_trigger(jobless_supervisor, mocker):
    """_create_workload() should populate watched_assets when trigger.task_instance is None and assets exist."""
    asset1 = mocker.Mock(spec=Asset)
    asset1.name = "my_asset"
    asset1.uri = "s3://bucket/key"

    asset2 = mocker.Mock(spec=Asset)
    asset2.name = "other_asset"
    asset2.uri = "gs://bucket/path"

    trigger = mocker.Mock(spec=BaseEventTrigger)
    trigger.id = 42
    trigger.classpath = "some.path.Trigger"
    trigger.encrypted_kwargs = "encrypted"
    trigger.task_instance = None  # Not tied to a Task (similar to a BaseEventTrigger)
    trigger.assets = [asset1, asset2]
    trigger.consecutive_failures = None  # nothing recorded on the row

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(),
        render_log_fname=mocker.Mock(),
        session=mocker.Mock(),
    )

    assert workload is not None
    assert workload.watched_assets == {"my_asset": "s3://bucket/key", "other_asset": "gs://bucket/path"}


def test_create_workload_watched_assets_none_when_no_assets(jobless_supervisor, mocker):
    """_create_workload() should set watched_assets=None when trigger.task_instance is None and assets is empty."""
    trigger = mocker.Mock(spec=BaseEventTrigger)
    trigger.id = 43
    trigger.classpath = "some.path.Trigger"
    trigger.encrypted_kwargs = "encrypted"
    trigger.consecutive_failures = None  # nothing recorded on the row
    trigger.task_instance = None
    trigger.assets = []  # No Assets are attached to the trigger

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(),
        render_log_fname=mocker.Mock(),
        session=mocker.Mock(),
    )

    assert workload is not None
    assert workload.watched_assets is None


@pytest.mark.parametrize(
    "expected_watched_assets",
    [{"my_asset": "s3://bucket/key"}, None],
    ids=["watcher-records-assets", "no-assets-clears-entry"],
)
def test_create_workload_sets_watched_assets(jobless_supervisor, mocker, expected_watched_assets):
    """_create_workload() should record a watcher's assets and clear a stale entry when there are none."""
    asset = mocker.Mock(spec=Asset)
    asset.name = "my_asset"
    asset.uri = "s3://bucket/key"

    trigger = mocker.Mock(spec=BaseEventTrigger)
    trigger.id = 42
    trigger.classpath = "some.path.Trigger"
    trigger.encrypted_kwargs = "encrypted"
    trigger.task_instance = None
    trigger.assets = [asset] if expected_watched_assets else []
    trigger.consecutive_failures = None  # nothing recorded on the row

    jobless_supervisor.watched_assets[42] = {"stale": "s3://bucket/stale"}

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(spec=DBDagBag),
        render_log_fname=lambda *, ti: "trigger.log",
        session=mocker.Mock(spec=Session),
    )

    assert workload is not None
    if expected_watched_assets is None:
        assert 42 not in jobless_supervisor.watched_assets
    else:
        assert jobless_supervisor.watched_assets[42] == expected_watched_assets


def test_process_log_messages_adds_trigger_id_and_watched_assets(jobless_supervisor, mocker):
    """The supervisor should re-attach trigger_id and a watcher's assets to lines going to its output."""
    fallback = mocker.Mock(spec=FilteringBoundLogger)
    mocker.patch("airflow.sdk.log.configure_logging", autospec=True)
    mocker.patch("airflow.sdk.log.logging_processors", autospec=True, return_value=[])
    mocker.patch.object(structlog, "get_logger", autospec=True, return_value=fallback)

    jobless_supervisor.watched_assets[42] = {"my_asset": "s3://bucket/key"}

    gen = jobless_supervisor._process_log_messages_from_subprocess()
    next(gen)  # prime the generator
    gen.send(json.dumps({"trigger_id": 42, "level": "info", "event": "watcher poll"}).encode())

    fallback.log.assert_called_once()
    _, kwargs = fallback.log.call_args
    assert kwargs["trigger_id"] == 42
    assert kwargs["watched_assets"] == {"my_asset": "s3://bucket/key"}


def test_process_log_messages_leaves_trigger_id_to_the_trigger_log_factory(jobless_supervisor, mocker):
    """A line with a log file gets its trigger_id from the factory, not passed along twice."""
    fallback = mocker.Mock(spec=FilteringBoundLogger)
    trigger_log = mocker.Mock(spec=TriggerLoggingFactory)
    jobless_supervisor.logger_cache[42] = mocker.Mock(spec=TriggerLoggingFactory, return_value=trigger_log)
    jobless_supervisor.watched_assets[42] = {"my_asset": "s3://bucket/key"}

    mocker.patch("airflow.sdk.log.configure_logging", autospec=True)
    mocker.patch("airflow.sdk.log.logging_processors", autospec=True, return_value=[])
    mocker.patch.object(structlog, "get_logger", autospec=True, return_value=fallback)

    gen = jobless_supervisor._process_log_messages_from_subprocess()
    next(gen)  # prime the generator
    gen.send(json.dumps({"trigger_id": 42, "level": "info", "event": "watcher poll"}).encode())

    fallback.log.assert_not_called()
    trigger_log.log.assert_called_once()
    _, kwargs = trigger_log.log.call_args
    assert "trigger_id" not in kwargs
    assert kwargs["watched_assets"] == {"my_asset": "s3://bucket/key"}


def test_run_trigger_workload_includes_watched_assets_field():
    """RunTrigger workload should accept and store watched_assets."""
    workload = RunTrigger(
        id=1,
        classpath="airflow.triggers.testing.SuccessTrigger",
        encrypted_kwargs="fake",
        watched_assets={"asset_a": "s3://a", "asset_b": "gs://b"},
    )
    assert workload.watched_assets == {"asset_a": "s3://a", "asset_b": "gs://b"}


def test_run_trigger_workload_watched_assets_defaults_to_none():
    """RunTrigger workload watched_assets should default to None."""
    workload = RunTrigger(
        id=1,
        classpath="airflow.triggers.testing.SuccessTrigger",
        encrypted_kwargs="fake",
    )
    assert workload.watched_assets is None


async def _noop_async_callback():
    pass


_received_kwargs: dict[str, Any] = {}


async def _record_kwargs_async_callback(**kwargs):
    _received_kwargs.clear()
    _received_kwargs.update(kwargs)


def _queue_triggerer_callback(session, dag_id, run_id, callback=_noop_async_callback, kwargs=None):
    callback = TriggererCallback(
        AsyncCallback(callback, kwargs=kwargs), dag_id=dag_id, **{DEADLINE_CONTEXT_KEY: {"run_id": run_id}}
    )
    callback.queue(session=session)
    session.add(callback)
    session.flush()
    return callback


CALLBACK_DAG_RUN_DATA: dict[str, Any] = {
    "dag_id": "ctx_dag",
    "run_id": "ctx_run",
    "logical_date": "2024-06-15T12:30:00+00:00",
    "data_interval_start": None,
    "data_interval_end": None,
    "run_after": "2024-06-16T00:00:00+00:00",
    "start_date": None,
    "end_date": None,
    "run_type": "scheduled",
    "state": "running",
    "consumed_asset_events": [],
    "partition_key": None,
}


def _render_task_log_fname(*, ti) -> str:
    raise AssertionError("A callback trigger has no task log")


class TestCreateWorkloadCallbackContext:
    @mock.patch.object(DagRun, "team_name", new=property(lambda self: "team_a"))
    def test_workload_has_the_dag_run_serialized_dag_and_deadline(
        self, jobless_supervisor, session, dag_maker, mocker
    ):
        with dag_maker(dag_id="deadline_dag", session=session):
            EmptyOperator(task_id="empty")
        dr = dag_maker.create_dagrun(run_id="deadline_run", triggering_user_name="alice")
        session.flush()
        trigger = mocker.Mock(spec=Trigger, id=77, classpath="x.Trigger", encrypted_kwargs="e")
        trigger.task_instance = None
        trigger.assets = []
        trigger.callback.data = {
            "dag_id": dr.dag_id,
            DEADLINE_CONTEXT_KEY: {
                "run_id": dr.run_id,
                "deadline_id": "abc-123",
                "deadline_time": "2024-01-01T01:00:00+00:00",
            },
        }

        workload = jobless_supervisor._create_workload(
            trigger=trigger, dag_bag=DBDagBag(), render_log_fname=_render_task_log_fname, session=session
        )

        assert DagSerialization.from_dict(workload.dag_data).dag_id == dr.dag_id
        data = workload.dag_run_data
        assert data.keys() <= DRDataModel.model_fields.keys()
        assert (data["dag_id"], data["run_id"]) == (dr.dag_id, dr.run_id)
        assert (data["team_name"], data["triggering_user_name"]) == ("team_a", "alice")
        assert workload.deadline_data == {"id": "abc-123", "deadline_time": "2024-01-01T01:00:00+00:00"}
        log_path = jobless_supervisor.logger_cache[trigger.id].log_path
        assert log_path == f"triggerer_callbacks/{dr.dag_id}/{dr.run_id}/{trigger.callback.id}/callback.log"

    def test_workload_dag_run_has_the_note(self, jobless_supervisor, session, dag_maker):
        with dag_maker(dag_id="deadline_dag", session=session):
            EmptyOperator(task_id="empty")
        dr = dag_maker.create_dagrun(run_id="deadline_run")
        dr.note = "Check the upstream feed"
        trigger_id = _queue_triggerer_callback(session, dr.dag_id, dr.run_id).trigger.id
        # Nothing loaded on the run yet, as in the triggerer's own session.
        session.expunge_all()

        workload = jobless_supervisor._create_workload(
            trigger=session.get(Trigger, trigger_id),
            dag_bag=DBDagBag(),
            render_log_fname=_render_task_log_fname,
            session=session,
        )
        context = TriggerRunner._build_callback_context(
            workload.dag_run_data, workload.dag_data, workload.deadline_data
        )

        assert context["dag_run"].note == "Check the upstream feed"

    def test_workload_dag_run_has_the_consumed_asset_events(self, jobless_supervisor, session, dag_maker):
        clear_db_assets()
        with dag_maker(dag_id="deadline_dag", session=session):
            EmptyOperator(task_id="empty")
        dr = dag_maker.create_dagrun(run_id="deadline_run")
        asset = AssetModel(name="upstream", uri="s3://bucket/upstream", group="asset", extra={})
        session.add(asset)
        session.flush()
        dr.consumed_asset_events.append(
            AssetEvent(asset_id=asset.id, source_dag_id="src", source_run_id="r1")
        )
        trigger_id = _queue_triggerer_callback(session, dr.dag_id, dr.run_id).trigger.id
        session.expunge_all()

        workload = jobless_supervisor._create_workload(
            trigger=session.get(Trigger, trigger_id),
            dag_bag=DBDagBag(),
            render_log_fname=_render_task_log_fname,
            session=session,
        )
        context = TriggerRunner._build_callback_context(
            workload.dag_run_data, workload.dag_data, workload.deadline_data
        )

        [event] = context["triggering_asset_events"][Asset(name="upstream", uri="s3://bucket/upstream")]
        assert (event.source_dag_id, event.source_run_id) == ("src", "r1")

    def test_callback_failed_when_dagrun_missing(self, jobless_supervisor, session):
        """A retry would not find the Dag run either, so the callback fails."""
        callback = _queue_triggerer_callback(session, "no_such_dag", "no_such_run")

        workload = jobless_supervisor._create_workload(
            trigger=callback.trigger,
            dag_bag=mock.Mock(spec=DBDagBag),
            render_log_fname=_render_task_log_fname,
            session=session,
        )
        session.flush()

        assert workload is None
        assert callback.state == CallbackState.FAILED
        assert callback.output == "Dag run no_such_dag/no_such_run not found"
        assert callback.trigger_id is None

    def test_callback_failed_when_dag_run_does_not_load(self, jobless_supervisor, session, dag_maker):
        """A run row the Dag run model rejects fails its callback instead of stopping the triggerer."""
        with dag_maker(dag_id="deadline_dag", session=session):
            EmptyOperator(task_id="empty")
        dr = dag_maker.create_dagrun(run_id="deadline_run")
        dr.conf = [1, 2, 3]
        callback = _queue_triggerer_callback(session, dr.dag_id, dr.run_id)

        workload = jobless_supervisor._create_workload(
            trigger=callback.trigger,
            dag_bag=DBDagBag(),
            render_log_fname=_render_task_log_fname,
            session=session,
        )
        session.flush()

        assert workload is None
        assert callback.state == CallbackState.FAILED
        assert callback.output.startswith("1 validation error for DagRun\nconf\n")
        assert callback.trigger_id is None


def team_a_macro():
    return "team-a"


class TeamAPlugin(AirflowPlugin):
    name = "team_a_macros"
    team_name = "team-a"
    macros = [team_a_macro]


@pytest.mark.parametrize(("team_name", "reachable"), [("team-a", True), (None, False)])
@conf_vars({("core", "multi_team"): "True"})
def test_callback_context_macros_are_scoped_to_the_runs_team(team_name, reachable):
    with mock_plugin_manager(plugins=[TeamAPlugin]):
        context = TriggerRunner._build_callback_context(
            {**CALLBACK_DAG_RUN_DATA, "team_name": team_name}, None, None
        )

        assert hasattr(context["macros"], "team_a_macros") is reachable


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath", autospec=True)
async def test_create_triggers_sets_callback_context_from_dag_run_data(mock_get_classpath, session):
    injected_instances: list[CallbackTrigger] = []

    class RecordingCallbackTrigger(CallbackTrigger):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            injected_instances.append(self)

        async def run(self):
            yield TriggerEvent("done")

    mock_get_classpath.return_value = RecordingCallbackTrigger
    dag_data = LazyDeserializedDAG.from_dag(DAG("ctx_dag", params={"x": 1, "y": "a"})).data

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=20,
            ti=None,
            classpath="fake.CallbackTrigger",
            encrypted_kwargs=Trigger.encrypt_kwargs({"callback_path": "x.y", "callback_kwargs": {}}),
            dag_run_data={**CALLBACK_DAG_RUN_DATA, "conf": {"x": 2}},
            dag_data=dag_data,
            deadline_data={"id": "abc", "deadline_time": "2024-06-15T13:00:00+00:00"},
        )
    )

    await runner.create_triggers()

    context = injected_instances[0].context_builder()
    assert context["run_id"] == "ctx_run"
    assert context["ds"] == "2024-06-15"
    assert context["deadline"] == {"id": "abc", "deadline_time": timezone.datetime(2024, 6, 15, 13)}
    assert type(context["deadline"]["deadline_time"]) is type(context["logical_date"])
    assert context["callback"] == CallbackMeta(source=CallbackSource.DEADLINE)
    assert isinstance(context["dag"], SerializedDAG)
    assert context["params"] == {"x": 2, "y": "a"}

    runner.triggers[20]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
async def test_callback_failed_when_context_fails_to_build(session):
    """A context that fails to build fails the callback, not the trigger or the runner."""
    callback = _queue_triggerer_callback(session, "ctx_dag", "ctx_run")
    trigger = callback.trigger

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=trigger.id,
            ti=None,
            classpath=trigger.classpath,
            encrypted_kwargs=trigger.encrypted_kwargs,
            dag_run_data={**CALLBACK_DAG_RUN_DATA, "run_type": "not-a-run-type"},
            dag_data=LazyDeserializedDAG.from_dag(DAG("ctx_dag")).data,
            deadline_data={"id": "abc", "deadline_time": "2024-06-15T13:00:00+00:00"},
        )
    )
    await runner.create_triggers()
    await runner.triggers[trigger.id]["task"]
    await runner.cleanup_finished_triggers()

    assert not runner.failed_triggers
    for entry in runner.events:
        Trigger.submit_event(trigger_id=entry.trigger_id, event=entry.event, session=session)
    session.flush()
    session.refresh(callback)

    assert callback.state == CallbackState.FAILED
    assert callback.output.startswith("Failed to build the callback context")
    assert "ValidationError" in callback.output
    assert callback.trigger_id is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("param", "run_conf", "expected_params", "error"),
    [
        pytest.param(
            Param(1, type="integer"), {"x": "a"}, {"x": "a"}, "'a' is not of type 'integer'", id="wrong-type"
        ),
        pytest.param(
            Param(type="integer"),
            {},
            {"x": None},
            "No value passed and Param has no default value",
            id="missing",
        ),
    ],
)
async def test_callback_runs_with_unvalidated_params_when_they_do_not_validate(
    session, cap_structlog, param, run_conf, expected_params, error
):
    callback = _queue_triggerer_callback(
        session, "ctx_dag", "ctx_run", _record_kwargs_async_callback, kwargs={"n": "{{ params.x }}"}
    )
    trigger = callback.trigger

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=trigger.id,
            ti=None,
            classpath=trigger.classpath,
            encrypted_kwargs=trigger.encrypted_kwargs,
            dag_run_data={**CALLBACK_DAG_RUN_DATA, "conf": run_conf},
            dag_data=LazyDeserializedDAG.from_dag(DAG("ctx_dag", params={"x": param})).data,
            deadline_data={"id": "abc", "deadline_time": "2024-06-15T13:00:00+00:00"},
        )
    )
    await runner.create_triggers()
    await runner.triggers[trigger.id]["task"]
    await runner.cleanup_finished_triggers()
    for entry in runner.events:
        Trigger.submit_event(trigger_id=entry.trigger_id, event=entry.event, session=session)
    session.flush()
    session.refresh(callback)

    assert callback.state == CallbackState.SUCCESS
    assert _received_kwargs["n"] == str(expected_params["x"])
    assert _received_kwargs["context"]["params"] == expected_params
    (warning,) = [log for log in cap_structlog if log["event"].startswith("The Dag's params don't validate")]
    assert warning["log_level"] == "warning"
    assert warning["error"].startswith(f"Invalid input for param x: {error}")


@pytest.fixture
def make_watcher_trigger():
    """Factory fixture: call with a list to get a BaseEventTrigger subclass that appends each new instance."""

    def factory(injected_instances):
        class WatcherTrigger(BaseEventTrigger):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                injected_instances.append(self)

            def serialize(self):
                return (f"{type(self).__module__}.{type(self).__qualname__}", {})

            async def run(self):
                yield TriggerEvent("done")

        return WatcherTrigger

    return factory


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath")
async def test_create_triggers_injects_asset_state_store_for_base_event_trigger(
    mock_get_classpath, session, make_watcher_trigger
):
    """asset_state_store is populated on BaseEventTrigger instances when watched_assets is set."""
    injected_instances = []
    mock_get_classpath.return_value = make_watcher_trigger(injected_instances)

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=10,
            ti=None,
            classpath="fake.WatcherTrigger",
            encrypted_kwargs="{}",
            watched_assets={"my_asset": "s3://bucket/key"},
        )
    )

    await runner.create_triggers()

    # This is only testing that an exception was NOT thrown when creating the Trigger
    assert 10 in runner.triggers

    assert len(injected_instances) == 1
    assert injected_instances[0].asset_state_store is not None
    assert isinstance(injected_instances[0].asset_state_store, AssetStateStoreAccessors)

    runner.triggers[10]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath")
async def test_create_triggers_asset_state_store_none_when_no_watched_assets(
    mock_get_classpath, session, make_watcher_trigger
):
    """asset_state_store stays None when watched_assets is not set on the workload."""
    injected_instances = []
    mock_get_classpath.return_value = make_watcher_trigger(injected_instances)

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=11,
            ti=None,
            classpath="fake.WatcherTrigger",
            encrypted_kwargs="{}",
            watched_assets=None,
        )
    )

    await runner.create_triggers()

    assert len(injected_instances) == 1
    assert injected_instances[0].asset_state_store is None

    runner.triggers[11]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath")
async def test_create_triggers_skips_asset_state_store_for_non_event_trigger(mock_get_classpath, session):
    """asset_state_store injection is skipped for plain BaseTrigger (non-BaseEventTrigger) instances."""
    injected_instances: list[BaseTrigger] = []

    class PlainTrigger(BaseTrigger):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            injected_instances.append(self)

        def serialize(self):
            return (f"{type(self).__module__}.{type(self).__qualname__}", {})

        async def run(self):
            yield TriggerEvent("done")

    mock_get_classpath.return_value = PlainTrigger

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=12, ti=None, classpath="fake.PlainTrigger", encrypted_kwargs="{}"
        )
    )

    await runner.create_triggers()

    assert 12 in runner.triggers
    assert len(injected_instances) == 1
    assert not hasattr(injected_instances[0], "asset_state_store")

    runner.triggers[12]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath")
async def test_create_triggers_asset_state_store_contains_correct_assets(
    mock_get_classpath, session, make_watcher_trigger
):
    """AssetStateStoreAccessors built from watched_assets has entries for all provided name/URI pairs."""
    injected_instances = []
    mock_get_classpath.return_value = make_watcher_trigger(injected_instances)

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=13,
            ti=None,
            classpath="fake.WatcherTrigger",
            encrypted_kwargs="{}",
            watched_assets={"asset_a": "s3://bucket/a", "asset_b": "gs://bucket/b"},
        )
    )

    await runner.create_triggers()

    assert len(injected_instances) == 1
    state_store = injected_instances[0].asset_state_store

    assert state_store is not None
    assert isinstance(state_store, AssetStateStoreAccessors)
    assert state_store[Asset(name="asset_a", uri="s3://bucket/a")] is not None
    assert state_store[Asset(name="asset_b", uri="gs://bucket/b")] is not None

    runner.triggers[13]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath")
async def test_create_triggers_asset_state_store_accessor_reads_and_writes(
    mock_get_classpath, session, mock_supervisor_comms, make_watcher_trigger
):
    """asset_state_store accessor sends correct SUPERVISOR_COMMS messages on get() and set()."""
    injected_instances = []
    mock_get_classpath.return_value = make_watcher_trigger(injected_instances)

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=14,
            ti=None,
            classpath="fake.WatcherTrigger",
            encrypted_kwargs="{}",
            watched_assets={"asset_a": "s3://bucket/a"},
        )
    )

    await runner.create_triggers()

    assert len(injected_instances) == 1
    state_store = injected_instances[0].asset_state_store
    accessor = state_store[Asset(name="asset_a", uri="s3://bucket/a")]

    mock_supervisor_comms.send.return_value = AssetStateStoreResult(value="2026-01-01")
    result = accessor.get("watermark")
    assert result == "2026-01-01"

    mock_supervisor_comms.send.assert_called_with(GetAssetStateStoreByName(name="asset_a", key="watermark"))

    accessor.set("watermark", "2026-06-11")
    mock_supervisor_comms.send.assert_called_with(
        SetAssetStateStoreByName(name="asset_a", key="watermark", value="2026-06-11")
    )

    runner.triggers[14]["task"].cancel()
    await runner.cleanup_finished_triggers()


@pytest.mark.asyncio
@patch("airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath", autospec=True)
async def test_create_triggers_asset_state_store_shared_by_several_assets(
    mock_get_classpath, session, mock_supervisor_comms, make_watcher_trigger
):
    injected_instances = []
    mock_get_classpath.return_value = make_watcher_trigger(injected_instances)

    runner = TriggerRunner()
    runner.to_create.append(
        workloads.RunTrigger.model_construct(
            id=15,
            ti=None,
            classpath="fake.WatcherTrigger",
            encrypted_kwargs="{}",
            watched_assets={"asset_b": "s3://bucket/b", "asset_a": "s3://bucket/a"},
        )
    )

    await runner.create_triggers()
    state_store = injected_instances[0].asset_state_store

    stored = {"asset_a": "etag-a", "asset_b": "etag-b"}
    mock_supervisor_comms.send.side_effect = lambda msg: AssetStateStoreResult(value=stored[msg.name])
    assert state_store.get("etag") == "etag-a"

    mock_supervisor_comms.send.reset_mock(side_effect=True)
    state_store.set("etag", "etag-2")
    assert mock_supervisor_comms.send.call_args_list == [
        mock.call(SetAssetStateStoreByName(name="asset_a", key="etag", value="etag-2")),
        mock.call(SetAssetStateStoreByName(name="asset_b", key="etag", value="etag-2")),
    ]

    runner.triggers[15]["task"].cancel()
    await runner.cleanup_finished_triggers()


class TestTriggerSupervisorAssetStateStore:
    """Supervisor side of the asset-state-store round trip.

    The accessor-only test above asserts the messages a watcher trigger emits, but never
    exercises ``TriggerRunnerSupervisor._handle_request``. These drive the supervisor
    directly so a broken (or missing) branch can't pass silently.
    """

    @pytest.fixture
    def supervisor(self, jobless_supervisor, mocker):
        jobless_supervisor.client = mocker.MagicMock(spec=Client)
        mocker.patch.object(TriggerRunnerSupervisor, "send_msg")
        return jobless_supervisor

    @staticmethod
    def _handle(supervisor, msg):
        supervisor._handle_request(msg, log=MagicMock(spec=FilteringBoundLogger), req_id=7)

    def test_get_by_name_wraps_response_and_replies(self, supervisor):
        supervisor.client.asset_state_store.get.return_value = AssetStateStoreResponse(value="2026-01-01")

        self._handle(supervisor, GetAssetStateStoreByName(name="asset_a", key="watermark"))

        supervisor.client.asset_state_store.get.assert_called_once_with(key="watermark", name="asset_a")
        supervisor.send_msg.assert_called_once_with(
            AssetStateStoreResult(value="2026-01-01"), request_id=7, error=None
        )

    def test_get_by_uri_wraps_response_and_replies(self, supervisor):
        supervisor.client.asset_state_store.get.return_value = AssetStateStoreResponse(value="2026-01-01")

        self._handle(supervisor, GetAssetStateStoreByUri(uri="s3://bucket/a", key="watermark"))

        supervisor.client.asset_state_store.get.assert_called_once_with(key="watermark", uri="s3://bucket/a")
        supervisor.send_msg.assert_called_once_with(
            AssetStateStoreResult(value="2026-01-01"), request_id=7, error=None
        )

    def test_get_passes_through_not_found_error(self, supervisor):
        err = ErrorResponse(error=ErrorType.ASSET_STORE_NOT_FOUND, detail={"key": "watermark"})
        supervisor.client.asset_state_store.get.return_value = err

        self._handle(supervisor, GetAssetStateStoreByName(name="asset_a", key="watermark"))

        supervisor.send_msg.assert_called_once_with(err, request_id=7, error=None)

    def test_set_by_name(self, supervisor):
        self._handle(
            supervisor, SetAssetStateStoreByName(name="asset_a", key="watermark", value="2026-01-01")
        )

        supervisor.client.asset_state_store.set.assert_called_once_with(
            key="watermark", value="2026-01-01", name="asset_a"
        )
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)

    def test_set_by_uri(self, supervisor):
        self._handle(
            supervisor, SetAssetStateStoreByUri(uri="s3://bucket/a", key="watermark", value="2026-01-01")
        )

        supervisor.client.asset_state_store.set.assert_called_once_with(
            key="watermark", value="2026-01-01", uri="s3://bucket/a"
        )
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)

    def test_delete_by_name(self, supervisor):
        self._handle(supervisor, DeleteAssetStateStoreByName(name="asset_a", key="watermark"))

        supervisor.client.asset_state_store.delete.assert_called_once_with(key="watermark", name="asset_a")
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)

    def test_delete_by_uri(self, supervisor):
        self._handle(supervisor, DeleteAssetStateStoreByUri(uri="s3://bucket/a", key="watermark"))

        supervisor.client.asset_state_store.delete.assert_called_once_with(
            key="watermark", uri="s3://bucket/a"
        )
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)

    def test_clear_by_name(self, supervisor):
        self._handle(supervisor, ClearAssetStateStoreByName(name="asset_a"))

        supervisor.client.asset_state_store.clear.assert_called_once_with(name="asset_a")
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)

    def test_clear_by_uri(self, supervisor):
        self._handle(supervisor, ClearAssetStateStoreByUri(uri="s3://bucket/a"))

        supervisor.client.asset_state_store.clear.assert_called_once_with(uri="s3://bucket/a")
        supervisor.send_msg.assert_called_once_with(OKResponse(ok=True), request_id=7, error=None)


@pytest.mark.asyncio
@pytest.mark.execution_timeout(20)
@pytest.mark.usefixtures("testing_dag_bundle")
async def test_trigger_lifecycle(session, supervisor_builder):
    """
    Checks that the triggerer will correctly see a new Trigger in the database
    and send it to the trigger runner, and then delete it when it vanishes.

    Supervisor and runner both live in this process, wired by ``InProcessTriggerComms``. The
    runner calls below are the ones ``TriggerRunner.arun`` makes on every loop iteration, driven
    by hand so the whole lifecycle is deterministic.
    """
    # Use a trigger that will not fire for the lifetime of the test
    # (we want to avoid it firing and deleting itself)
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    _, _, trigger_orm, _ = create_trigger_in_db(session, trigger)
    supervisor = supervisor_builder()
    runner = TriggerRunner()
    runner.comms_decoder = InProcessTriggerComms(supervisor)

    try:
        supervisor.load_triggers()
        assert {w.id for w in supervisor.creating_triggers} == {trigger_orm.id}

        # Runner checks in: the supervisor hands over the workload and marks it as running
        await runner.sync_state_to_supervisor(finished_ids=[])
        assert supervisor.running_triggers == {trigger_orm.id}
        assert list(runner.to_create) == [
            workloads.RunTrigger.model_construct(
                id=trigger_orm.id,
                ti=ANY,
                classpath=trigger.serialize()[0],
                encrypted_kwargs=trigger_orm.encrypted_kwargs,
                kind="RunTrigger",
                dag_data=ANY,
                queued_at=ANY,
            )
        ]

        await runner.create_triggers()
        task = runner.triggers[trigger_orm.id]["task"]
        assert not task.done()

        # OK, now remove it from the DB; the supervisor must ask the runner to cancel it
        session.delete(trigger_orm)
        session.commit()
        supervisor.load_triggers()
        assert supervisor.cancelling_triggers == {trigger_orm.id}

        await runner.sync_state_to_supervisor(finished_ids=[])
        await runner.cancel_triggers()
        # Wait for the trigger coroutine itself to unwind, not for the clock
        await asyncio.wait([task])
        finished_ids = await runner.cleanup_finished_triggers()
        assert finished_ids == [trigger_orm.id]
        await runner.sync_state_to_supervisor(finished_ids=finished_ids)

        assert supervisor.running_triggers == set()
        assert supervisor.cancelling_triggers == set()
        assert not supervisor.failed_triggers
        assert runner.triggers == {}
    finally:
        # Never leave a trigger coroutine pending on the test loop
        for details in runner.triggers.values():
            details["task"].cancel()
        await asyncio.gather(*(d["task"] for d in runner.triggers.values()), return_exceptions=True)


@pytest.mark.parametrize(
    ("trigger", "watcher_count", "trigger_count"),
    [
        (TimeDeltaTrigger(datetime.timedelta(days=7)), 0, 1),
        (FileDeleteTrigger("/tmp/foo.txt", poke_interval=1), 1, 0),
    ],
)
def test_trigger_log(triggerer_clock, trigger, watcher_count, trigger_count, session, capsys):
    """
    Checks that the triggerer will log watcher and trigger in separate lines.
    """

    class LogTestSupervisor(TriggerRunnerSupervisor):
        @classmethod
        def run_in_process(cls):
            triggerer_clock.side_effect = itertools.count(start=time.monotonic(), step=60)
            TriggerRunner(clock=triggerer_clock).run()

    create_trigger_in_db(session, trigger)
    trigger_line = f"{trigger_count} triggers currently running"
    watcher_line = f"{watcher_count} watchers currently running"

    trigger_runner_supervisor = LogTestSupervisor.start(job=Job(id=123456), capacity=10)
    try:
        trigger_runner_supervisor.load_triggers()

        stdout = ""
        for _ in range(300):
            trigger_runner_supervisor._service_subprocess(0.1)
            stdout += capsys.readouterr().out
            if trigger_line in stdout and watcher_line in stdout:
                break
    finally:
        trigger_runner_supervisor.kill(force=False)

    assert trigger_line in stdout
    assert watcher_line in stdout


def test_trigger_logger_close():
    logger = TriggerLoggingFactory(log_path="/tmp/test.log", ti=MagicMock())

    mock_fh = MagicMock()
    mock_fh.closed = False

    logger._filehandle = mock_fh

    logger.close()

    mock_fh.close.assert_called_once()


def test_trigger_logger_fd_closed_when_removed(session):
    trigger = TimeDeltaTrigger(datetime.timedelta(seconds=0.5))

    create_trigger_in_db(session, trigger)

    mock_file = MagicMock()
    mock_file.closed = False

    with patch("airflow.sdk.log.init_log_file") as mock_init_log_file:
        mock_init_log_file.return_value.open.return_value = mock_file

        trigger_runner_supervisor = TriggerRunnerSupervisor.start(job=Job(id=123456), capacity=10)
        try:
            trigger_runner_supervisor.load_triggers()

            # The 0.5s trigger must fire and its finished-trigger cleanup must run before the log FD is
            # closed. How many service iterations that takes depends on real wall-clock timing and runner
            # speed (_service_subprocess returns as soon as there is I/O, not after a full 0.1s), so poll
            # until the close happens rather than relying on a fixed iteration count -- a fixed count is
            # flaky on slow/loaded runners where the trigger has not fired yet within the window.
            for _ in range(300):
                trigger_runner_supervisor._service_subprocess(0.1)
                if mock_file.close.called:
                    break
        finally:
            trigger_runner_supervisor.kill(force=False)

    mock_file.close.assert_called_once()


def test_trigger_logger_fd_closed_when_upload_to_remote_raises(jobless_supervisor):
    """If upload_to_remote() raises during finished-trigger cleanup, the FD must still be closed.

    Regression test for the file handle leak referenced in
    https://github.com/apache/airflow/discussions/65985 — without try/finally, a failed
    remote-log upload would skip ``factory.close()`` and leak the underlying BufferedWriter
    for every failed upload.
    """
    factory = MagicMock(spec=TriggerLoggingFactory)
    factory.upload_to_remote.side_effect = RuntimeError("simulated remote-logging failure")

    jobless_supervisor.logger_cache[42] = factory
    jobless_supervisor.running_triggers.add(42)

    msg = messages.TriggerStateChanges(finished=[42])
    jobless_supervisor._handle_request(msg, log=MagicMock(spec=FilteringBoundLogger), req_id=0)
    _wait_for_log_uploads(jobless_supervisor)

    factory.upload_to_remote.assert_called_once()
    factory.close.assert_called_once()
    assert 42 not in jobless_supervisor.logger_cache
    assert 42 not in jobless_supervisor.running_triggers


SHUT_RD_KEEPS_QUEUED_DATA = sys.platform != "darwin"


@pytest.mark.skipif(not SHUT_RD_KEEPS_QUEUED_DATA, reason="the lines written while stopping are lost")
@mock.patch("airflow.sdk.log.load_remote_log_handler", autospec=True)
def test_trigger_log_uploaded_when_triggerer_stops_before_trigger_finishes(
    mock_load_remote_log_handler, session, tmp_path
):
    """The log a still-running trigger wrote before shutdown reaches remote storage."""
    trigger = TimeDeltaTrigger(datetime.timedelta(hours=1))
    _, _, trigger_orm, _ = create_trigger_in_db(session, trigger)
    uploaded: dict[str, bytes] = {}

    def fake_upload(path, ti):
        uploaded[str(path)] = (tmp_path / path).read_bytes()

    remote_handler = MagicMock(spec=RemoteLogIO, processors=())
    remote_handler.upload.side_effect = fake_upload
    mock_load_remote_log_handler.return_value = remote_handler
    with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
        trigger_runner_supervisor = TriggerRunnerSupervisor.start(job=Job(id=123456), capacity=10)
        try:
            trigger_runner_supervisor.load_triggers()
            # Wait until the runner has started the trigger and its first log line has been written.
            for _ in range(300):
                trigger_runner_supervisor._service_subprocess(0.1)
                factory = trigger_runner_supervisor.logger_cache.get(trigger_orm.id)
                if factory is not None and hasattr(factory, "bound_logger"):
                    break
            else:
                pytest.fail("the runner never started the trigger")
        finally:
            trigger_runner_supervisor.kill(force=False)
        trigger_runner_supervisor._shutdown_socket_reads()
        trigger_runner_supervisor.cleanup_sockets_after_kill()
        trigger_runner_supervisor.close_trigger_log_files()

    assert len(uploaded) == 1
    (path, content) = next(iter(uploaded.items()))
    assert path.endswith(".trigger.123456.log")
    assert b"starting" in content
    assert b"trigger completed" in content
    assert trigger_runner_supervisor.logger_cache == {}


def test_drain_after_kill_ends_while_a_trigger_child_keeps_writing(jobless_supervisor):
    """A process that inherited the runner's stdout and keeps writing must not keep the drain going."""
    read_sock, write_sock = socketpair()
    selector = selectors.DefaultSelector()
    jobless_supervisor.selector = selector
    lines: list[bytes] = []

    def collect():
        while True:
            lines.append(bytes((yield)))

    def on_close(sock):
        selector.unregister(sock)
        jobless_supervisor._open_sockets.pop(sock, None)

    read, on_close = supervisor.make_buffered_socket_reader(collect(), on_close=on_close)
    reads = 0

    def read_while_the_child_writes(sock):
        nonlocal reads
        reads += 1
        if reads > 1000:
            pytest.fail("the drain kept reading from a socket that never runs empty")
        with contextlib.suppress(OSError):
            write_sock.send(b"still writing\n")
        return read(sock)

    jobless_supervisor._open_sockets[read_sock] = "stdout"
    selector.register(read_sock, selectors.EVENT_READ, (read_while_the_child_writes, on_close))
    write_sock.sendall(b"written before the kill\n")
    try:
        jobless_supervisor._shutdown_socket_reads()
        jobless_supervisor.cleanup_sockets_after_kill()

        assert not jobless_supervisor._open_sockets
        if SHUT_RD_KEEPS_QUEUED_DATA:
            assert lines == [b"written before the kill\n"]
    finally:
        write_sock.close()
        selector.close()


def _make_sleeping_trigger_workload(trigger_id: int) -> workloads.RunTrigger:
    """Build a workload for a trigger that keeps running for the rest of the test."""
    classpath, kwargs = DateTimeTrigger(pendulum.datetime(2999, 1, 1, tz="UTC")).serialize()
    return workloads.RunTrigger.model_construct(
        id=trigger_id, ti=None, classpath=classpath, encrypted_kwargs=Trigger.encrypt_kwargs(kwargs)
    )


async def _await_counting_yields(awaitable: Awaitable[Any]) -> tuple[Any, int]:
    """Await ``awaitable`` and count how many times it gave the event loop to other tasks."""
    turns = 0

    async def count_turns() -> None:
        nonlocal turns
        while True:
            await asyncio.sleep(0)
            turns += 1

    counter = asyncio.create_task(count_turns())
    # Let the counter reach its first sleep, so only turns taken while ``awaitable`` runs count.
    await asyncio.sleep(0)
    try:
        result = await awaitable
        yields = turns
    finally:
        counter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await counter
    return result, yields


class TestWatcherLogFile(WatcherLogFileHelpers):
    @staticmethod
    def _watcher_trigger(mocker, trigger_id):
        asset = mocker.Mock(uri="s3://bucket/orders")
        asset.name = "orders"
        watcher = mocker.Mock(asset=asset)
        watcher.name = "new_files"
        return mocker.Mock(
            spec=Trigger,
            id=trigger_id,
            classpath="some.path.Trigger",
            encrypted_kwargs="",
            task_instance=None,
            callback=None,
            assets=[asset],
            asset_watchers=[watcher],
        )

    @staticmethod
    def _create(supervisor, trigger, mocker):
        supervisor._create_workload(
            trigger=trigger,
            dag_bag=mocker.Mock(spec=DBDagBag),
            render_log_fname=mocker.Mock(spec=lambda **kwargs: ""),
            session=mocker.Mock(spec=Session),
        )

    @staticmethod
    def _capped(tmp_path):
        return conf_vars(
            {("logging", "base_log_folder"): str(tmp_path), ("triggerer", "watcher_log_max_bytes"): "400"}
        )

    @staticmethod
    def _release(supervisor, trigger_id=42):
        """Release the watcher's file and wait for its upload."""
        supervisor._close_trigger_logger(trigger_id)
        supervisor.watcher_logs._upload_pool.shutdown(wait=True)
        supervisor.watcher_logs._upload_pool = None

    @staticmethod
    def _add_rows(session, *hours_ago, triggers=0):
        """Add triggerer jobs that last heartbeat ``hours_ago`` (0: alive), then ``triggers`` triggers."""
        now = timezone.utcnow()
        rows = [
            Job(job_type="TriggererJob", state="running", latest_heartbeat=now - datetime.timedelta(hours=h))
            for h in hours_ago
        ]
        rows += [
            Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}) for _ in range(triggers)
        ]
        session.add_all(rows)
        session.flush()
        return rows

    @staticmethod
    def _scan(supervisor, tmp_path):
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            supervisor.watcher_logs.handle_orphaned_trigger_logs(supervisor.job.id)

    @conf_vars({("triggerer", "watcher_log_max_bytes"): "1234"})
    def test_one_file_per_assignment_and_triggerer(self, jobless_supervisor, mocker):
        trigger = self._watcher_trigger(mocker, 42)

        self._create(jobless_supervisor, trigger, mocker)
        factory = jobless_supervisor.logger_cache[42]
        # A restarted instance (e.g. an SQS-style watcher after each event) keeps writing the same file.
        self._create(jobless_supervisor, trigger, mocker)

        assert isinstance(factory, WatcherLoggingFactory)
        assert (
            factory.log_path == f"triggers/trigger_id=42/triggerer_job_id={jobless_supervisor.id}/trigger.log"
        )
        assert (factory.trigger_id, factory.max_bytes) == (42, 1234)
        assert jobless_supervisor.logger_cache[42] is factory

    def test_a_callback_trigger_logs_to_the_callback_log_only(self, jobless_supervisor, mocker):
        trigger = self._watcher_trigger(mocker, 42)
        trigger.assets = []
        trigger.callback = mocker.Mock(data={"dag_id": "d"}, id=uuid.uuid4())

        self._create(jobless_supervisor, trigger, mocker)

        factory = jobless_supervisor.logger_cache[42]
        assert not isinstance(factory, WatcherLoggingFactory)
        assert factory.log_path == f"triggerer_callbacks/d/unknown/{trigger.callback.id}/callback.log"

    @pytest.mark.parametrize(
        "changes",
        [
            pytest.param(
                messages.TriggerStateChanges(events=None, finished=[42], running_ids=set()), id="finished"
            ),
            pytest.param(
                messages.TriggerStateChanges(events=None, running_ids=set()), id="lost-by-the-runner"
            ),
        ],
    )
    def test_file_is_kept_across_instance_restarts(self, jobless_supervisor, mocker, changes):
        factory = mocker.MagicMock(spec=WatcherLoggingFactory)
        jobless_supervisor.logger_cache[42] = factory
        jobless_supervisor.running_triggers.add(42)
        mocker.patch.object(TriggerRunnerSupervisor, "build_trigger_workloads", return_value=[])

        jobless_supervisor._handle_request(changes, log=mocker.Mock(spec=FilteringBoundLogger), req_id=0)
        jobless_supervisor.update_triggers({42})

        factory.close.assert_not_called()
        assert jobless_supervisor.logger_cache[42] is factory

    @pytest.mark.parametrize(
        ("assignments", "queue"),
        [
            pytest.param({42: 7}, "releasing_triggers", id="moved"),
            pytest.param({}, "cancelling_triggers", id="gone"),
        ],
    )
    def test_file_is_closed_one_loop_after_the_trigger_left(
        self, jobless_supervisor, mocker, assignments, queue
    ):
        factory = mocker.MagicMock(spec=WatcherLoggingFactory)
        jobless_supervisor.logger_cache[42] = factory
        jobless_supervisor.running_triggers.add(42)
        mocker.patch.object(TriggerRunnerSupervisor, "fetch_trigger_assignments", return_value=assignments)
        log = mocker.Mock(spec=FilteringBoundLogger)

        jobless_supervisor.update_triggers(set())
        assert 42 in getattr(jobless_supervisor, queue)
        # Still open: the instance's last lines (on_kill, cleanup) are still to come on the log socket.
        jobless_supervisor._handle_request(messages.TriggerStateChanges(finished=[42]), log=log, req_id=0)
        factory.close.assert_not_called()

        jobless_supervisor.update_triggers(set())
        jobless_supervisor.watcher_logs._upload_pool.shutdown(wait=True)

        factory.upload_to_remote.assert_called_once()
        factory.close.assert_called()
        assert 42 not in jobless_supervisor.logger_cache

    def test_close_trigger_log_files_uploads_every_trigger_log(self, jobless_supervisor, mocker):
        own_file = mocker.MagicMock(spec=WatcherLoggingFactory)
        task_log = mocker.MagicMock(spec=TriggerLoggingFactory)
        jobless_supervisor.logger_cache.update({2: own_file, 3: task_log})

        jobless_supervisor.close_trigger_log_files()

        for factory in (own_file, task_log):
            factory.upload_to_remote.assert_called_once()
            factory.close.assert_called()
        assert jobless_supervisor.logger_cache == {}

    def test_with_remote_logging_every_rotated_file_is_uploaded(self, jobless_supervisor, mocker, tmp_path):
        # A watcher stays on one triggerer for days: a rotated file replaced before it is uploaded is lost.
        store = self.S3RemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with conf_vars(
            {("logging", "base_log_folder"): str(tmp_path), ("triggerer", "watcher_log_max_bytes"): "200"}
        ):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            factory = jobless_supervisor.logger_cache.pop(42)
            logger = factory(self._processors())
            for n in range(50):
                logger.log(logging.INFO, "line", n=n)
            jobless_supervisor.watcher_logs.upload_and_close(42, factory)

        assert store.lines() == list(range(50))

    def _log(self, supervisor, trigger_id, numbers):
        logger = supervisor.logger_cache[trigger_id](self._processors())
        for n in numbers:
            logger.log(logging.INFO, "line", n=n)
            if (upload := supervisor.watcher_logs._pending_rotated_uploads.get(trigger_id)) is not None:
                upload.result()  # each rotation once the file is full, not held off by the previous upload

    def _log_until_rotated(self, supervisor, uploads, start=0, trigger_id=42):
        """Log until the next rotated file is uploaded (``uploads`` counts the uploads); return the last number."""
        before = uploads()
        for n in itertools.count(start):
            self._log(supervisor, trigger_id, [n])
            if uploads() > before:
                return n

    def _run(self, supervisor, store, mocker, tmp_path, numbers=None, trigger_id=42, release=False):
        """Log ``numbers`` (or until the first rotation) on a new watcher file, then stop, or ``release`` it."""
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(supervisor, self._watcher_trigger(mocker, trigger_id), mocker)
            if numbers is None:
                self._log_until_rotated(supervisor, lambda: store.attempts, trigger_id=trigger_id)
            else:
                self._log(supervisor, trigger_id, numbers)
            if release:
                self._release(supervisor, trigger_id)
            else:
                supervisor.watcher_logs.upload_and_close(trigger_id, supervisor.logger_cache.pop(trigger_id))

    def test_each_rotated_file_is_its_own_remote_object(self, jobless_supervisor, mocker, tmp_path):
        # S3, GCS and WASB append by downloading the object: to one object, each rotation would move all before it.
        store = self._Store(tmp_path)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200))

        job_dir = get_trigger_log_dir(42, jobless_supervisor.id)
        parts = [path for path, _, _ in store.uploads if path != f"{job_dir}/trigger.log"]
        assert len(parts) >= 8
        assert parts == [f"{job_dir}/rotated/trigger.{n:06d}.log" for n in range(1, len(parts) + 1)]
        assert store.lines() == list(range(200))
        assert [downloaded for _, _, downloaded in store.uploads] == [0] * len(store.uploads)
        assert max(size for _, size, _ in store.uploads) < 400 + 100

    def test_a_replacing_store_loses_no_lines(self, jobless_supervisor, mocker, tmp_path):
        # HDFS replaces the object: to one object, each rotation would replace the one before it.
        store = self.HdfsRemoteLogIO(tmp_path)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200))

        assert store.replaced == []
        assert store.lines() == list(range(200))

    @pytest.mark.parametrize(
        ("store_class", "failure"),
        [
            ("S3RemoteLogIO", "quiet_failures"),
            ("OldS3RemoteLogIO", "quiet_failures"),
            ("HdfsRemoteLogIO", "raised_failures"),
            ("OSSRemoteLogIO", "quiet_failures"),
            ("OSSRemoteLogIO", "raised_failures"),
            ("CustomRemoteLogIO", "quiet_failures"),
        ],
    )
    def test_a_rotated_file_whose_upload_failed_is_sent_again_before_it_is_replaced(
        self, jobless_supervisor, mocker, tmp_path, store_class, failure
    ):
        store = getattr(self, store_class)(tmp_path)
        setattr(store, failure, 1)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200))

        parts = [path for path, _, _ in store.uploads if "/rotated/" in path]
        assert store.attempts == len(store.uploads) + 1  # the failed one sent once more, no other
        if store_class != "HdfsRemoteLogIO":  # HDFS keeps its copy: sent again, unchanged
            assert len(parts) == len(set(parts))
        assert store.replaced == []
        assert store.lines() == list(range(200))

    @pytest.mark.parametrize(
        "store_class", ["HdfsRemoteLogIO", "OSSRemoteLogIO", "CustomRemoteLogIO", "OldS3RemoteLogIO"]
    )
    def test_a_store_that_keeps_the_file_gets_each_part_once(
        self, jobless_supervisor, mocker, tmp_path, store_class
    ):
        # These keep a file they stored, and some append, so sending it again could store it twice.
        store = getattr(self, store_class)(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(200))

        parts = [path for path, _, _ in store.uploads]
        assert len(parts) >= 8
        assert len(parts) == len(set(parts))
        assert len(store.lines()) == len(set(store.lines()))

    @pytest.mark.parametrize("store_class", ["HdfsRemoteLogIO", "CustomRemoteLogIO"])
    def test_a_store_that_keeps_the_file_gets_each_released_part_once(
        self, jobless_supervisor, mocker, tmp_path, store_class
    ):
        # Released again and again before the file is full: no rotation comes to remove the parts stored.
        store = getattr(self, store_class)(tmp_path)
        for start in range(0, 15, 3):
            self._run(jobless_supervisor, store, mocker, tmp_path, range(start, start + 3), release=True)

        parts = [path for path, _, _ in store.uploads]
        assert len(parts) == len(set(parts)) == 5
        assert store.lines() == list(range(15))
        rotated = tmp_path / get_trigger_log_dir(42, jobless_supervisor.id) / "rotated"
        assert list(rotated.iterdir()) == []

    def test_a_store_that_stays_down_keeps_one_rotated_file(self, jobless_supervisor, mocker, tmp_path):
        store = self._Store(tmp_path)
        store.down = True
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(200))

        rotated = list((tmp_path / f"{get_trigger_log_dir(42, jobless_supervisor.id)}/rotated").iterdir())
        assert len(rotated) == 1
        assert rotated[0].stat().st_size < 400 + 100

    def test_empty_files_are_not_uploaded_to_a_store(self, jobless_supervisor, mocker, tmp_path):
        # Released right after a rotation: the rotated file was emptied by its upload, the live file is empty.
        store = self._Store(tmp_path)
        self._run(jobless_supervisor, store, mocker, tmp_path)

        assert [(path.rsplit("/", 1)[-1], bool(size)) for path, size, _ in store.uploads] == [
            ("trigger.000001.log", True)
        ]

    def test_a_watcher_back_on_the_same_triggerer_keeps_its_earlier_lines(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # HDFS replaces the object, and with delete_local_logs the watcher's next file here starts empty.
        store = self.HdfsRemoteLogIO(tmp_path, delete_local_copy=True)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(5), release=True)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(5, 10), release=True)

        assert store.replaced == []
        assert store.lines() == list(range(10))

    @pytest.mark.parametrize("released_again", [False, True], ids=["rotates", "released-again"])
    @pytest.mark.parametrize("delete_local_copy", [False, True])
    @pytest.mark.parametrize(
        ("store_class", "failure"),
        [
            ("HdfsRemoteLogIO", "raised_failures"),
            ("S3RemoteLogIO", "quiet_failures"),
            ("OSSRemoteLogIO", "quiet_failures"),
            ("OSSRemoteLogIO", "raised_failures"),
        ],
    )
    def test_a_released_file_whose_upload_failed_is_sent_again_by_a_watcher_back_here(
        self, jobless_supervisor, mocker, tmp_path, store_class, failure, delete_local_copy, released_again
    ):
        # Released while the store fails, then back here: it rotates, or is released again, before its directory
        # is uploaded again. With delete_local_logs, sending it again removes the rotated files' directory.
        store = getattr(self, store_class)(tmp_path, delete_local_copy=delete_local_copy)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(2))
            setattr(store, failure, 1)
            self._release(jobless_supervisor)
        last = 5 if released_again else 30
        self._run(jobless_supervisor, store, mocker, tmp_path, range(2, last), release=released_again)

        assert store.lines() == list(range(last))

    _FAILING_STORES = [
        ("S3RemoteLogIO", "quiet_failures"),
        ("GCSRemoteLogIO", "quiet_failures"),
        ("WasbRemoteLogIO", "quiet_failures"),
        ("HdfsRemoteLogIO", "raised_failures"),
        ("OSSRemoteLogIO", "quiet_failures"),
    ]

    @pytest.mark.parametrize("released_again", [False, True], ids=["stopped", "released-again"])
    @pytest.mark.parametrize(("store_class", "failure"), _FAILING_STORES)
    def test_two_releases_during_a_store_outage_lose_no_lines_with_delete_local_logs(
        self, jobless_supervisor, mocker, tmp_path, store_class, failure, released_again
    ):
        # Each failed release upload leaves its part in the rotated directory: the first upload that goes through
        # removes that directory, with any other part in it.
        store = getattr(self, store_class)(tmp_path, delete_local_copy=True)
        setattr(store, failure, 1000)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(3), release=True)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(3, 6), release=True)
        setattr(store, failure, 0)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(6, 9), release=released_again)

        assert store.lines() == list(range(9))

    @pytest.mark.parametrize(("store_class", "failure"), _FAILING_STORES)
    def test_a_part_left_unsent_at_a_stop_is_not_removed_by_the_live_files_upload(
        self, jobless_supervisor, mocker, tmp_path, store_class, failure
    ):
        # With delete_local_logs, storing the live file removes its directory, and the rotated one in it.
        store = getattr(self, store_class)(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            last = self._log_until_rotated(jobless_supervisor, lambda: store.attempts)
            last = self._log_until_rotated(jobless_supervisor, lambda: store.attempts, last + 1)
            setattr(store, failure, 2)  # part 3, at its rotation and again at the stop
            last = self._log_until_rotated(jobless_supervisor, lambda: store.attempts, last + 1)
            self._log(jobless_supervisor, 42, [last + 1])
            jobless_supervisor.watcher_logs.upload_and_close(42, jobless_supervisor.logger_cache.pop(42))

        job_dir = tmp_path / get_trigger_log_dir(42, jobless_supervisor.id)
        local = [
            json.loads(line)["n"]
            for f in sorted(job_dir.rglob("*.log"))
            for line in f.read_text().splitlines()
        ]
        assert (job_dir / "rotated/trigger.000003.log").exists()
        assert sorted(store.lines() + local) == list(range(last + 2))  # the rest for the next start

    def test_a_held_append_that_runs_out_of_space_is_cut_back(self, jobless_supervisor, mocker, tmp_path):
        # Released again before the held file was taken: the live file keeps every line a cut copy added.
        store = self.S3RemoteLogIO(tmp_path)
        job_dir = get_trigger_log_dir(42, jobless_supervisor.id)
        held = "".join(f'{{"n": {n}}}\n' for n in range(3))
        self._write(tmp_path, f"{job_dir}/trigger.held.log", held)

        def copy_part(source, target, length=0):
            data = source.read()
            target.write(data[: len(data) // 2])
            raise OSError(errno.ENOSPC, "No space left on device")

        copy = mocker.patch.object(shutil, "copyfileobj", autospec=True, side_effect=copy_part)
        store.quiet_failures = 1000
        self._run(jobless_supervisor, store, mocker, tmp_path, range(3, 6), release=True)
        mocker.stop(copy)

        assert copy.call_count == 1
        assert (tmp_path / f"{job_dir}/rotated/trigger.000001.log").read_text() == held
        store.quiet_failures = 0
        self._run(jobless_supervisor, store, mocker, tmp_path, range(6, 8))
        assert store.lines() == list(range(8))

    def test_an_appending_store_that_keeps_the_file_gets_each_line_once(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # OSS appends and keeps the file: a rotated file sent when it rotates is still there at the release.
        store = self.OSSRemoteLogIO(tmp_path)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200), release=True)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200, 300))

        assert store.lines() == list(range(300))

    def test_an_appending_store_gets_a_part_once_when_it_cannot_be_emptied(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # Stored, then emptying it fails: removed instead, as sent again it would be stored twice.
        store = self.OSSRemoteLogIO(tmp_path)
        truncate = os.truncate
        failed = []

        def truncate_part(path, length):
            if Path(path).name == "trigger.000002.log" and not failed:
                failed.append(path)
                raise PermissionError(errno.EACCES, "Permission denied")
            return truncate(path, length)

        mocker.patch.object(os, "truncate", autospec=True, side_effect=truncate_part)
        self._run(jobless_supervisor, store, mocker, tmp_path, range(200))

        assert failed
        assert store.lines() == list(range(200))

    def test_an_appending_store_gets_each_line_once_from_a_watcher_back_after_its_release_upload(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # Without delete_local_logs, OSS keeps the released file: the new file must not start with its lines.
        store = self.OSSRemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        trigger = self._watcher_trigger(mocker, 42)
        factories = []
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            for numbers in (range(5), range(5, 10)):
                self._create(jobless_supervisor, trigger, mocker)
                factories.append(jobless_supervisor.logger_cache[42])
                self._log(jobless_supervisor, 42, numbers)
                self._release(jobless_supervisor)

        assert factories[0] is not factories[1]
        assert store.lines() == list(range(10))

    @pytest.mark.parametrize("failed", [False, True], ids=["stored", "failed-to-write"])
    def test_files_an_appending_store_got_at_a_stop_are_sent_once_by_the_next_start(
        self, supervisor_builder, session, mocker, tmp_path, failed
    ):
        # Stored: not sent again. A failed write keeps the file for the next start.
        (stopped,) = self._add_rows(session, 1)
        store = self.OSSRemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            old = supervisor_builder(job=stopped)
            self._create(old, self._watcher_trigger(mocker, 42), mocker)
            self._log(old, 42, range(101))  # 100 end on a rotation: an empty live file
            store.down = failed
            old.close_trigger_log_files()
            assert bool((tmp_path / get_trigger_log_relative_path(42, stopped.id)).stat().st_size) is failed
            store.down = False
            own = supervisor_builder()
            own.watcher_logs.handle_orphaned_trigger_logs(own.job.id)

        assert store.lines() == list(range(101))

    def test_an_orphan_pickup_does_not_overwrite_earlier_parts(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        (dead_job,) = self._add_rows(session, 1)
        dead = supervisor_builder(job=dead_job)
        store = self.HdfsRemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        with self._capped(tmp_path):
            self._create(dead, self._watcher_trigger(mocker, 42), mocker)
            self._log(dead, 42, range(100))
            store.down = True  # then killed, its last rotated file not uploaded
            last = self._log_until_rotated(dead, lambda: store.attempts, start=100)
            self._log(dead, 42, range(last + 1, last + 4))
            store.down = False
            own = supervisor_builder()
            own.watcher_logs.handle_orphaned_trigger_logs(own.job.id)

        assert store.replaced == []
        assert store.lines() == list(range(last + 4))

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_a_streaming_handler_gets_the_same_uploads_as_before(
        self, jobless_supervisor, mocker, tmp_path, delete_local_copy
    ):
        # CloudWatch and Cloud Logging send each line as it is logged; upload only flushes. Never copied:
        # their handler holds the stream's queue and thread.
        handler = mocker.Mock(
            spec=["processors", "upload", "delete_local_copy"],
            processors=(object(),),
            delete_local_copy=delete_local_copy,
        )
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=handler)
        copies = mocker.spy(copy, "copy")
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log_until_rotated(jobless_supervisor, lambda: handler.upload.call_count)
            jobless_supervisor.watcher_logs.upload_and_close(42, jobless_supervisor.logger_cache.pop(42))

        job_dir = get_trigger_log_dir(42, jobless_supervisor.id)
        assert [c.args[0] for c in handler.upload.call_args_list] == [
            f"{job_dir}/rotated/trigger.log",
            f"{job_dir}/rotated/trigger.log",
            f"{job_dir}/trigger.log",
        ]
        copies.assert_not_called()

    @pytest.mark.parametrize("streaming", [True, False], ids=["streaming", "storing-files"])
    def test_a_rotation_for_a_handler_that_keeps_no_copy_is_marked_next_to_the_live_file(
        self, jobless_supervisor, mocker, tmp_path, streaming
    ):
        # With delete_local_logs, a streaming handler removes the rotated file once uploaded, before the store can
        # have its lines: the mark stays, so a reader knows the live file is not all the watcher logged here.
        if streaming:
            handler = mocker.Mock(
                spec=["processors", "upload", "delete_local_copy"],
                processors=(object(),),
                delete_local_copy=True,
            )
            handler.upload.side_effect = lambda path, ti: shutil.rmtree(tmp_path / Path(path).parent)
            uploads = lambda: handler.upload.call_count
        else:
            store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
            handler, uploads = store, lambda: store.attempts
        mocker.patch("airflow.sdk.log.load_remote_log_handler", autospec=True, return_value=handler)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log_until_rotated(jobless_supervisor, uploads)

        job_dir = tmp_path / get_trigger_log_dir(42, jobless_supervisor.id)
        assert not (job_dir / "rotated").exists()
        assert (job_dir / "trigger.rotated").exists() == streaming
        assert (job_dir / "trigger.log").is_file()

    @staticmethod
    def _keeping_local_files(mocker, tmp_path, processors):
        """A handler whose local files hold lines it sends nowhere, as CloudWatch's with these options."""
        return mocker.Mock(
            spec=["processors", "upload", "base_log_folder", "delete_local_copy", "keeps_local_files"],
            processors=processors,
            base_log_folder=tmp_path,
            delete_local_copy=False,
            keeps_local_files=True,
        )

    @staticmethod
    def _lines_on_disk(producer_dir):
        return [
            json.loads(line)["n"]
            for path in list_trigger_log_files(producer_dir)
            if path.is_file()
            for line in path.read_text().splitlines()
        ]

    @skip_if_not_installed("airflow.providers.amazon")
    def test_a_handler_that_writes_nowhere_keeps_every_rotated_file(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # Something else ships the local files: a rotated file it has not read yet must not be replaced.
        from airflow.providers.amazon.aws.log.cloudwatch_task_handler import CloudWatchRemoteLogIO

        handler = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn="arn:aws:logs:us-east-1:111111111111:log-group:airflow",
            write_to_cloudwatch=False,
        )
        uploads = mocker.spy(CloudWatchRemoteLogIO, "upload")
        mocker.patch("airflow.sdk.log.load_remote_log_handler", autospec=True, return_value=handler)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(200))

        job_dir = get_trigger_log_dir(42, jobless_supervisor.id)
        parts = [c.args[1] for c in uploads.call_args_list]
        assert len(parts) >= 8
        assert parts == [f"{job_dir}/rotated/trigger.{n:06d}.log" for n in range(1, len(parts) + 1)]
        assert self._lines_on_disk(tmp_path / job_dir) == list(range(200))

    @pytest.mark.parametrize("release", [False, True], ids=["rotates", "released"])
    @pytest.mark.parametrize(
        "processors",
        [pytest.param((), id="writes-nowhere"), pytest.param((object(),), id="lines-below-log-level")],
    )
    def test_a_handler_that_keeps_the_local_files_keeps_every_rotated_file(
        self, jobless_supervisor, mocker, tmp_path, processors, release
    ):
        handler = self._keeping_local_files(mocker, tmp_path, processors)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", autospec=True, return_value=handler)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(200))
            if release:
                self._release(jobless_supervisor)

        producer_dir = tmp_path / get_trigger_log_dir(42, jobless_supervisor.id)
        names = sorted(path.name for path in (producer_dir / "rotated").iterdir())
        assert len(names) >= 8
        assert names == [f"trigger.{n:06d}.log" for n in range(1, len(names) + 1)]
        assert self._lines_on_disk(producer_dir) == list(range(200))
        assert not (producer_dir / "trigger.rotated").exists()

    def test_a_rotation_only_queues_its_upload(self, jobless_supervisor, mocker, tmp_path):
        # The line that rotated the file was read from the runner's log socket: nothing more is done there.
        store = self._Store(tmp_path)
        threads = []

        def load_remote_log_handler():
            threads.append(threading.current_thread().name)
            return store

        mocker.patch("airflow.sdk.log.load_remote_log_handler", side_effect=load_remote_log_handler)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, self._watcher_trigger(mocker, 42), mocker)
            self._log(jobless_supervisor, 42, range(100))

        assert len(threads) >= 4
        assert all(name.startswith("trigger-log-rotated") for name in threads)
        job_dir = get_trigger_log_dir(42, jobless_supervisor.id)
        assert [path for path, _, _ in store.uploads] == [
            f"{job_dir}/rotated/trigger.{n:06d}.log" for n in range(1, len(threads) + 1)
        ]

    def test_at_most_max_open_files_stay_open(self, jobless_supervisor, mocker, tmp_path):
        mocker.patch("airflow.sdk.log.configure_logging")
        jobless_supervisor.watcher_logs.watcher_log_max_open_files = 2
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            for trigger_id in (1, 2, 3):
                jobless_supervisor.logger_cache[trigger_id] = WatcherLoggingFactory(
                    log_path=get_trigger_log_relative_path(trigger_id, 5),
                    trigger_id=trigger_id,
                    to_stdout=False,
                    on_write=jobless_supervisor.watcher_logs.note_watcher_log_write,
                )
            gen = jobless_supervisor._process_log_messages_from_subprocess()
            next(gen)
            # 1 is written again before 3 arrives, so 2 is the least recently written.
            for trigger_id in (1, 2, 1, 3):
                gen.send(
                    msgspec.json.encode(
                        {"event": f"from {trigger_id}", "level": "info", "trigger_id": trigger_id}
                    )
                )

            def is_open(trigger_id):
                return not jobless_supervisor.logger_cache[trigger_id].bound_logger._logger._file.closed

            assert [is_open(t) for t in (1, 2, 3)] == [True, False, True]
            assert list(jobless_supervisor.watcher_logs._open_watcher_logs) == [1, 3]
            jobless_supervisor.close_trigger_log_files()

        assert [
            [
                json.loads(line)["event"]
                for line in (tmp_path / get_trigger_log_relative_path(t, 5)).read_text().splitlines()
            ]
            for t in (1, 2, 3)
        ] == [["from 1", "from 1"], ["from 2"], ["from 3"]]
        assert jobless_supervisor.watcher_logs._open_watcher_logs == {}

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    @pytest.mark.parametrize("scan_before_rerun_upload", [False, True])
    def test_callback_rerun_cleans_killed_upload_links(
        self,
        session,
        jobless_supervisor,
        tmp_path,
        mocker,
        request,
        delete_local_copy,
        scan_before_rerun_upload,
    ):
        request.addfinalizer(clear_db_callbacks)
        (alive,) = self._add_rows(session, 0)
        callback = TriggererCallback(AsyncCallback("some.async_cb"))
        callback.queue(session=session)
        callback.trigger.triggerer_id = alive.id
        session.add(callback)
        session.commit()

        rel = get_callback_log_relative_path("d", "r", str(callback.id))
        self._write(tmp_path, rel, "before-kill\n")
        live_file = tmp_path / rel
        stale_dir = live_file.parent / ".upload-killed"
        link = stale_dir / rel
        link.parent.mkdir(parents=True)
        os.link(live_file, link)
        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=delete_local_copy)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            if scan_before_rerun_upload:
                jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)
                assert not stale_dir.exists()
                assert live_file.read_text() == "before-kill\n"
                assert store.uploads == []
            with live_file.open("a") as stream:
                stream.write("rerun\n")
            upload_watcher_log_file(store, rel, live_file)
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)

        assert not stale_dir.exists()
        assert store.objects == {rel: "before-kill\nrerun\n"}
        assert len(store.uploads) == 1
        if delete_local_copy:
            assert not live_file.parent.exists()
        else:
            assert live_file.read_text() == ""

    def test_callback_orphan_scan_preserves_upload_in_progress(
        self,
        session,
        jobless_supervisor,
        tmp_path,
        mocker,
        request,
    ):
        request.addfinalizer(clear_db_callbacks)
        (alive,) = self._add_rows(session, 0)
        rel = get_callback_log_relative_path("d", "r", str(uuid.uuid4()))
        self._write(tmp_path, rel, "callback-line\n")
        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)
        original_upload = store.__class__.upload

        def scan_during_upload(handler, relative_path, ti):
            link = handler.base_log_folder / relative_path
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)
            assert link.read_text() == "callback-line\n"
            assert (tmp_path / rel).read_text() == "callback-line\n"
            return original_upload(handler, relative_path, ti)

        mocker.patch.object(store.__class__, "upload", autospec=True, side_effect=scan_during_upload)
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            upload_watcher_log_file(store, rel, tmp_path / rel)

        assert store.objects == {rel: "callback-line\n"}
        assert not (tmp_path / rel).parent.exists()

    @pytest.mark.parametrize("to_stdout", [True, False])
    def test_watcher_lines_go_to_their_file_and_to_stdout_with_trigger_id(
        self, jobless_supervisor, mocker, tmp_path, cap_structlog, to_stdout
    ):
        mocker.patch("airflow.sdk.log.configure_logging")
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.logger_cache[5] = WatcherLoggingFactory(
                log_path=get_trigger_log_relative_path(5, 1), trigger_id=5, to_stdout=to_stdout
            )
            gen = jobless_supervisor._process_log_messages_from_subprocess()
            next(gen)
            gen.send(msgspec.json.encode({"event": "poll 1", "level": "info", "trigger_id": 5}))
            jobless_supervisor.close_trigger_log_files()

        line = json.loads((tmp_path / get_trigger_log_relative_path(5, 1)).read_text())
        assert (line["event"], line["trigger_id"]) == ("poll 1", 5)
        assert ({"event": "poll 1", "trigger_id": 5} in cap_structlog) is to_stdout

    def test_task_and_callback_trigger_lines_go_to_their_owners_log_only(
        self, jobless_supervisor, mocker, cap_structlog
    ):
        mocker.patch("airflow.sdk.log.configure_logging")
        mocker.patch("airflow.sdk.log.logging_processors")
        task_logger = mocker.Mock(spec=FilteringBoundLogger)
        jobless_supervisor.logger_cache[5] = mocker.MagicMock(
            spec=TriggerLoggingFactory, return_value=task_logger
        )

        gen = jobless_supervisor._process_log_messages_from_subprocess()
        next(gen)
        gen.send(msgspec.json.encode({"event": "sleeping", "level": "info", "trigger_id": 5}))

        task_logger.log.assert_called_once_with(20, "sleeping")
        assert "sleeping" not in [e["event"] for e in cap_structlog]

    def test_execute_closes_trigger_files_after_the_runner_exits(self, mocker, session):
        supervisor = mocker.MagicMock(spec=TriggerRunnerSupervisor, _exit_code=0)
        mocker.patch.object(TriggerRunnerSupervisor, "start", return_value=supervisor)
        mocker.patch("airflow.jobs.triggerer_job_runner.stats.initialize")
        job = Job()
        session.add(job)
        session.flush()
        job_runner = TriggererJobRunner(job)
        mocker.patch.object(job_runner, "register_signals")

        job_runner._execute()

        assert [c[0] for c in supervisor.method_calls if c[0] != "run"] == [
            "kill",
            "_shutdown_socket_reads",
            "cleanup_sockets_after_kill",
            "close_trigger_log_files",
            "drain_log_uploads",
        ]

    def test_orphaned_files_of_triggerers_that_are_not_alive_are_uploaded(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        own = supervisor_builder()
        alive, dead = self._add_rows(session, 0, 1)
        gone = dead.id + 100  # deleted from the job table, e.g. by ``airflow db clean``
        for path in (
            f"{get_trigger_log_dir(1, dead.id)}/rotated/trigger.log",
            get_trigger_log_relative_path(1, dead.id),
            get_trigger_log_relative_path(3, gone),
            get_trigger_log_relative_path(1, alive.id),
            get_trigger_log_relative_path(1, own.job.id),
            get_trigger_log_relative_path(1, uuid.uuid4()),  # a triggerer without a job
        ):
            self._write(tmp_path, path)
        self._write(tmp_path, get_trigger_log_relative_path(2, dead.id), "")  # already uploaded and emptied
        store = self.S3RemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        uploads = [path for path, _, _ in store.uploads]
        assert sorted(uploads) == sorted(
            [
                f"{get_trigger_log_dir(1, dead.id)}/rotated/trigger.log",
                get_trigger_log_relative_path(1, dead.id),
                get_trigger_log_relative_path(3, gone),
            ]
        )
        assert uploads.index(f"{get_trigger_log_dir(1, dead.id)}/rotated/trigger.log") < uploads.index(
            get_trigger_log_relative_path(1, dead.id)
        )

    def test_a_file_a_killed_triggerer_held_is_uploaded_by_the_next_start(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        # Killed after a release held the live file and the watcher came back: with delete_local_logs, the
        # live file's upload removes the directory the held file is in.
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        job_dir, live = get_trigger_log_dir(1, dead.id), get_trigger_log_relative_path(1, dead.id)
        self._write(tmp_path, f"{job_dir}/trigger.held.log", '{"n": 0}\n')
        self._write(tmp_path, live, '{"n": 1}\n')
        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        assert [path for path, _, _ in store.uploads] == [f"{job_dir}/rotated/trigger.held.log", live]
        assert store.lines() == [0, 1]

    @pytest.mark.parametrize(("store_class", "failure"), _FAILING_STORES)
    def test_a_held_file_a_start_failed_to_upload_is_not_removed_by_the_next(
        self, supervisor_builder, session, mocker, tmp_path, store_class, failure
    ):
        # With delete_local_logs, the next start's upload of the part a failed upload left removes its directory.
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        job_dir, live = get_trigger_log_dir(1, dead.id), get_trigger_log_relative_path(1, dead.id)
        self._write(tmp_path, f"{job_dir}/rotated/trigger.000001.log", '{"n": 0}\n')
        self._write(tmp_path, f"{job_dir}/trigger.held.log", '{"n": 1}\n')
        self._write(tmp_path, live, '{"n": 2}\n')
        store = getattr(self, store_class)(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        setattr(store, failure, 1000)
        self._scan(own, tmp_path)
        setattr(store, failure, 0)
        self._scan(own, tmp_path)

        assert store.lines() == [0, 1, 2]

    @pytest.mark.parametrize(("store_class", "failure"), _FAILING_STORES)
    def test_a_part_a_start_failed_to_upload_is_not_removed_by_the_live_files_upload(
        self, supervisor_builder, session, mocker, tmp_path, store_class, failure
    ):
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        job_dir, live = get_trigger_log_dir(1, dead.id), get_trigger_log_relative_path(1, dead.id)
        self._write(tmp_path, f"{job_dir}/rotated/trigger.000003.log", '{"n": 0}\n')
        self._write(tmp_path, live, '{"n": 1}\n')
        store = getattr(self, store_class)(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        setattr(store, failure, 1)
        self._scan(own, tmp_path)
        self._scan(own, tmp_path)

        assert store.lines() == [0, 1]

    @pytest.mark.parametrize("remote", [True, False], ids=["remote", "local"])
    def test_task_logs_of_a_dag_called_triggers_are_not_taken_for_orphans(
        self, supervisor_builder, session, mocker, tmp_path, remote
    ):
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        # Dag "triggers", run "1234", try 2, with log_filename_template
        # "{{ ti.dag_id }}/{{ ti.run_id }}/{{ try_number }}/{{ ti.task_id }}.log".
        task_log = tmp_path / "triggers/1234/2/watch.log"
        orphan = tmp_path / get_trigger_log_relative_path(1, dead.id)
        for path in (task_log, orphan):
            path.parent.mkdir(parents=True)
            path.write_text('{"n": 0}\n')
        store = self.S3RemoteLogIO(tmp_path) if remote else None
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        if store is not None:
            assert [path for path, _, _ in store.uploads] == [orphan.relative_to(tmp_path).as_posix()]
        assert task_log.read_text() == '{"n": 0}\n'
        assert not orphan.parent.exists()

    def test_orphans_are_looked_for_at_start_and_once_more_after_the_health_threshold(
        self, jobless_supervisor, mocker, watcher_clock
    ):
        upload = mocker.patch.object(WatcherLogs, "handle_orphaned_trigger_logs", autospec=True)

        with conf_vars({("triggerer", "triggerer_health_check_threshold"): "30"}):
            for now in (1000.0, 1010.0, 1031.0, 1100.0):
                watcher_clock.return_value = now
                jobless_supervisor.watcher_logs.maybe_handle_orphaned_trigger_logs(None)
                if jobless_supervisor.watcher_logs._orphan_scan_thread is not None:
                    jobless_supervisor.watcher_logs._orphan_scan_thread.join()

        assert upload.call_count == 2

    def test_trigger_logging_factory_appends_when_reopened(self, tmp_path):
        rel = get_callback_log_relative_path("d", "r", str(uuid.uuid4()))
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            processors = [lambda _, __, ed: json.dumps(ed).encode()]
            first = TriggerLoggingFactory(log_path=rel)(processors)
            first.log(logging.INFO, "before-crash")
            first.close()

            second = TriggerLoggingFactory(log_path=rel)(processors)
            second.log(logging.INFO, "after-rerun")
            second.close()

        lines = [json.loads(line)["event"] for line in (tmp_path / rel).read_text().splitlines()]
        assert lines == ["before-crash", "after-rerun"]

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_orphaned_task_trigger_logs_are_uploaded_without_removing_siblings(
        self, session, jobless_supervisor, tmp_path, mocker, delete_local_copy
    ):
        dead, alive, own = self._add_rows(session, 2, 0, 0)
        attempt_dir = Path("dag_id=d/run_id=r/task_id=t")
        dead_std_rel = (attempt_dir / f"attempt=1.log.trigger.{dead.id}.log").as_posix()
        dead_custom_rel = f"custom_dir/t_1.trigger.{dead.id}.log"
        sibling_worker_rel = (attempt_dir / "attempt=1.log").as_posix()
        alive_rel = (attempt_dir / f"attempt=1.log.trigger.{alive.id}.log").as_posix()
        own_rel = (attempt_dir / f"attempt=1.log.trigger.{own.id}.log").as_posix()
        uuid_rel = (attempt_dir / f"attempt=1.log.trigger.{uuid.uuid4()}.log").as_posix()

        for rel, content in (
            (dead_std_rel, "dead-task-line\n"),
            (dead_custom_rel, "dead-custom-line\n"),
            (sibling_worker_rel, "worker-line\n"),
            (alive_rel, "alive-task-line\n"),
            (own_rel, "own-task-line\n"),
            (uuid_rel, "uuid-task-line\n"),
        ):
            self._write(tmp_path, rel, content)

        load_handler = mocker.patch(
            "airflow.sdk.log.load_remote_log_handler", return_value=None, autospec=True
        )
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)
        assert (tmp_path / dead_std_rel).read_text() == "dead-task-line\n"
        assert (tmp_path / sibling_worker_rel).read_text() == "worker-line\n"

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=delete_local_copy)
        load_handler.return_value = store
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)

        assert store.objects == {
            dead_std_rel: "dead-task-line\n",
            dead_custom_rel: "dead-custom-line\n",
        }
        assert len(store.uploads) == 2
        assert (tmp_path / sibling_worker_rel).read_text() == "worker-line\n"
        assert (tmp_path / alive_rel).read_text() == "alive-task-line\n"
        assert (tmp_path / own_rel).read_text() == "own-task-line\n"
        assert (tmp_path / uuid_rel).read_text() == "uuid-task-line\n"
        if delete_local_copy:
            assert not (tmp_path / dead_std_rel).exists()
            assert not (tmp_path / dead_custom_rel).exists()
        else:
            assert (tmp_path / dead_std_rel).read_text() == ""
            assert (tmp_path / dead_custom_rel).read_text() == ""

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_orphaned_callback_trigger_logs_are_uploaded_when_not_active(
        self, session, jobless_supervisor, tmp_path, mocker, request, delete_local_copy
    ):
        request.addfinalizer(clear_db_callbacks)
        dead, alive, own = self._add_rows(session, 2, 0, 0)

        dead_cb = TriggererCallback(AsyncCallback("some.async_cb"))
        dead_cb.queue(session=session)
        dead_cb.trigger.triggerer_id = dead.id

        alive_cb = TriggererCallback(AsyncCallback("some.async_cb"))
        alive_cb.queue(session=session)
        alive_cb.trigger.triggerer_id = alive.id
        session.add_all([dead_cb, alive_cb])
        session.commit()

        in_cache_cb_id = uuid.uuid4()
        no_row_cb_id = uuid.uuid4()

        dead_rel = get_callback_log_relative_path("d", "r_dead", str(dead_cb.id))
        alive_rel = get_callback_log_relative_path("d", "r_alive", str(alive_cb.id))
        cache_rel = get_callback_log_relative_path("d", "r_cache", str(in_cache_cb_id))
        no_row_rel = get_callback_log_relative_path("d", "r_gone", str(no_row_cb_id))

        for rel, content in (
            (dead_rel, "dead-cb\n"),
            (alive_rel, "alive-cb\n"),
            (cache_rel, "cache-cb\n"),
            (no_row_rel, "no-row-cb\n"),
        ):
            self._write(tmp_path, rel, content)

        jobless_supervisor.watcher_logs.logger_cache[999999] = TriggerLoggingFactory(log_path=cache_rel)

        load_handler = mocker.patch(
            "airflow.sdk.log.load_remote_log_handler", return_value=None, autospec=True
        )
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)
        assert (tmp_path / dead_rel).read_text() == "dead-cb\n"

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=delete_local_copy)
        load_handler.return_value = store
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)

        assert store.objects == {
            dead_rel: "dead-cb\n",
            no_row_rel: "no-row-cb\n",
        }
        assert len(store.uploads) == 2
        assert (tmp_path / alive_rel).read_text() == "alive-cb\n"
        assert (tmp_path / cache_rel).read_text() == "cache-cb\n"
        assert not (tmp_path / dead_rel).parent.exists()
        assert not (tmp_path / no_row_rel).parent.exists()

    def test_failed_callback_upload_and_rerun_preserves_lines_in_order(
        self, session, jobless_supervisor, tmp_path, mocker, request
    ):
        request.addfinalizer(clear_db_callbacks)
        (_dead, alive) = self._add_rows(session, 2, 0)
        cb_id = uuid.uuid4()
        rel = get_callback_log_relative_path("d", "r", str(cb_id))
        self._write(tmp_path, rel, "before-kill-1\nbefore-kill-2\n")

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
        store.quiet_failures = 1
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            # First orphan scan claims & stages callback.log atomically, then upload fails quietly.
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)
            assert store.objects == {}
            assert not (tmp_path / rel).exists()
            staged = list((tmp_path / rel).parent.glob(".callback.log.orphaned.*"))
            assert len(staged) == 1
            assert staged[0].read_text() == "before-kill-1\nbefore-kill-2\n"

            # Meanwhile, the callback re-runs on this triggerer and writes a new line, and a concurrent
            # scan (while logger_cache holds it, and an empty file or active file exists) keeps it intact.
            jobless_supervisor.watcher_logs.logger_cache[555] = TriggerLoggingFactory(log_path=rel)
            rerun = TriggerLoggingFactory(log_path=rel)([lambda _, __, ed: json.dumps(ed).encode()])

            # Staged crash lines upload even while logger_cache holds callback.log (now 0 bytes after open).
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)
            assert store.objects == {rel: "before-kill-1\nbefore-kill-2\n"}

            rerun.log(logging.INFO, "rerun-line")
            rerun.close()

            # Once the live callback finishes (no longer in logger_cache), its lines follow in order.
            del jobless_supervisor.watcher_logs.logger_cache[555]
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)

        uploaded_lines = store.objects[rel].splitlines()
        assert uploaded_lines[:2] == ["before-kill-1", "before-kill-2"]
        assert json.loads(uploaded_lines[2])["event"] == "rerun-line"
        assert not (tmp_path / rel).parent.exists()

    def test_staged_callback_chunks_preserve_order_with_equal_mtimes(
        self, session, jobless_supervisor, tmp_path, mocker, request
    ):
        request.addfinalizer(clear_db_callbacks)
        (_dead, alive) = self._add_rows(session, 2, 0)
        cb_id = uuid.uuid4()
        rel = get_callback_log_relative_path("d", "r", str(cb_id))

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)
        mocker.patch(
            "airflow.utils.log.watcher_log.uuid.uuid4",
            side_effect=[uuid.UUID("f" * 32), uuid.UUID("0" * 32)],
            autospec=True,
        )

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            store.quiet_failures = 1
            self._write(tmp_path, rel, "chunk-1\n")
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)

            store.quiet_failures = 1
            self._write(tmp_path, rel, "chunk-2\n")
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)
            assert store.objects == {}

            staged = list((tmp_path / rel).parent.glob(".callback.log.orphaned.*"))
            assert len(staged) == 2
            # Force identical mtimes; without sequence prefixes, "0000..." would sort before "ffff...".
            for path in staged:
                os.utime(path, (1_700_000_000, 1_700_000_000))

            store.quiet_failures = 0
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)

        assert store.objects == {rel: "chunk-1\nchunk-2\n"}

    def test_live_task_trigger_upload_preserves_dead_job_sibling_log(
        self, session, jobless_supervisor, tmp_path, mocker
    ):
        dead, alive = self._add_rows(session, 2, 0)
        attempt_dir = Path("dag_id=d/run_id=r/task_id=t")
        dead_rel = (attempt_dir / f"attempt=1.log.trigger.{dead.id}.log").as_posix()
        live_rel = (attempt_dir / f"attempt=1.log.trigger.{alive.id}.log").as_posix()
        sibling_worker_rel = (attempt_dir / "attempt=1.log").as_posix()
        self._write(tmp_path, dead_rel, "dead-job-line\n")
        self._write(tmp_path, sibling_worker_rel, "worker-line\n")

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=True)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            live_factory = TriggerLoggingFactory(log_path=live_rel)(
                [lambda _, __, ed: json.dumps(ed).encode()]
            )
            live_factory.log(logging.INFO, "live-line")
            live_factory.upload_to_remote()

            # Uploading the live trigger before orphan scan runs must not delete the directory or dead log.
            assert list(store.objects) == [live_rel]
            assert json.loads(store.objects[live_rel])["event"] == "live-line"
            assert not (tmp_path / live_rel).exists()
            assert (tmp_path / dead_rel).read_text() == "dead-job-line\n"
            assert (tmp_path / sibling_worker_rel).read_text() == "worker-line\n"

            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id)

        assert store.objects[dead_rel] == "dead-job-line\n"
        assert not (tmp_path / dead_rel).exists()
        assert (tmp_path / sibling_worker_rel).read_text() == "worker-line\n"

    def test_trigger_logging_factory_passes_ti_to_non_file_storing_handler(self, tmp_path, mocker):
        handler = mocker.Mock(spec=["upload", "processors"], processors=())
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=handler, autospec=True)
        ti = mocker.Mock(spec=RuntimeTaskInstanceProtocol)
        rel = "dag_id=d/run_id=r/task_id=t/attempt=1.log.trigger.5.log"

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            factory = TriggerLoggingFactory(log_path=rel, ti=ti)([lambda _, __, ed: json.dumps(ed).encode()])
            factory.log(logging.INFO, "stream-line")
            factory.upload_to_remote()
            factory.close()

        handler.upload.assert_called_once_with(rel, ti)

    def test_oss_with_delete_local_logs_false_truncates_after_upload_and_avoids_duplicates(
        self, session, jobless_supervisor, tmp_path, mocker, request
    ):
        request.addfinalizer(clear_db_callbacks)
        (_dead, alive) = self._add_rows(session, 2, 0)
        store = self.OSSRemoteLogIO(tmp_path, delete_local_copy=False)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)

        task_rel = f"dag_id=d/run_id=r/task_id=t/attempt=1.log.trigger.{alive.id}.log"
        cb_rel = get_callback_log_relative_path("d", "r", str(uuid.uuid4()))
        processors = [lambda _, __, ed: json.dumps(ed).encode()]

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            first_task = TriggerLoggingFactory(log_path=task_rel)(processors)
            first_task.log(logging.INFO, "defer-1")
            store.quiet_failures = 1
            first_task.upload_to_remote()
            assert task_rel not in store.objects
            assert json.loads((tmp_path / task_rel).read_text().strip())["event"] == "defer-1"

            store.quiet_failures = 0
            first_task.upload_to_remote()
            assert (tmp_path / task_rel).read_text() == ""

            second_task = TriggerLoggingFactory(log_path=task_rel)(processors)
            second_task.log(logging.INFO, "defer-2")
            second_task.upload_to_remote()
            assert (tmp_path / task_rel).read_text() == ""

            cb_factory = TriggerLoggingFactory(log_path=cb_rel)(processors)
            cb_factory.log(logging.INFO, "cb-1")
            cb_factory.upload_to_remote()
            assert (tmp_path / cb_rel).read_text() == ""

            # A subsequent orphan scan sees empty files and must not re-upload already-stored lines.
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)

        task_events = [json.loads(line)["event"] for line in store.objects[task_rel].splitlines()]
        cb_events = [json.loads(line)["event"] for line in store.objects[cb_rel].splitlines()]
        assert task_events == ["defer-1", "defer-2"]
        assert cb_events == ["cb-1"]

    def test_hdfs_with_delete_local_logs_false_keeps_earlier_lines_across_defers_and_restarts(
        self, session, jobless_supervisor, tmp_path, mocker, request
    ):
        request.addfinalizer(clear_db_callbacks)
        (_dead, alive) = self._add_rows(session, 2, 0)
        store = self.HdfsRemoteLogIO(tmp_path, delete_local_copy=False)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)

        task_rel = f"dag_id=d/run_id=r/task_id=t/attempt=1.log.trigger.{alive.id}.log"
        cb_rel = get_callback_log_relative_path("d", "r", str(uuid.uuid4()))
        processors = [lambda _, __, ed: json.dumps(ed).encode()]

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            first_task = TriggerLoggingFactory(log_path=task_rel)(processors)
            first_task.log(logging.INFO, "defer-1")
            first_task.upload_to_remote()

            second_task = TriggerLoggingFactory(log_path=task_rel)(processors)
            second_task.log(logging.INFO, "defer-2")
            second_task.upload_to_remote()

            first_cb = TriggerLoggingFactory(log_path=cb_rel)(processors)
            first_cb.log(logging.INFO, "cb-1")
            first_cb.upload_to_remote()

            # Simulate restart orphan scan before callback re-runs on the same disk.
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(alive.id + 1)

            second_cb = TriggerLoggingFactory(log_path=cb_rel)(processors)
            second_cb.log(logging.INFO, "cb-2")
            second_cb.upload_to_remote()

        task_events = [json.loads(line)["event"] for line in store.objects[task_rel].splitlines()]
        cb_events = [json.loads(line)["event"] for line in store.objects[cb_rel].splitlines()]
        assert task_events == ["defer-1", "defer-2"]
        assert cb_events == ["cb-1", "cb-2"]

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_stale_upload_dirs_from_dead_triggerers_are_removed_while_live_preserved(
        self, session, jobless_supervisor, tmp_path, mocker, request, delete_local_copy
    ):
        request.addfinalizer(clear_db_callbacks)
        dead, alive, own = self._add_rows(session, 2, 0, 0)

        dead_rel = f"dag_id=d/run_id=r/task_id=t1/attempt=1.log.trigger.{dead.id}.log"
        self._write(tmp_path, dead_rel, "dead-mid-upload\n")
        dead_live_path = tmp_path / dead_rel
        dead_upload_dir = tmp_path / "dag_id=d/run_id=r/task_id=t1/.upload-dead"
        dead_link = dead_upload_dir / dead_rel
        dead_link.parent.mkdir(parents=True)
        os.link(dead_live_path, dead_link)

        dead_only_rel = f"dag_id=d/run_id=r/task_id=t2/attempt=1.log.trigger.{dead.id}.log"
        dead_only_upload_dir = tmp_path / "dag_id=d/run_id=r/task_id=t2/.upload-dead-only"
        self._write(dead_only_upload_dir, dead_only_rel, "orphan-link-only\n")

        alive_rel = f"dag_id=d/run_id=r/task_id=t3/attempt=1.log.trigger.{alive.id}.log"
        alive_upload_dir = tmp_path / "dag_id=d/run_id=r/task_id=t3/.upload-alive"
        self._write(alive_upload_dir, alive_rel, "alive-mid-upload\n")

        own_rel = f"dag_id=d/run_id=r/task_id=t4/attempt=1.log.trigger.{own.id}.log"
        own_upload_dir = tmp_path / "dag_id=d/run_id=r/task_id=t4/.upload-own"
        self._write(own_upload_dir, own_rel, "own-mid-upload\n")

        claimed_rel = f"dag_id=d/run_id=r/task_id=t5/attempt=1.log.trigger.{dead.id}.log"
        claimed_upload_dir = tmp_path / "dag_id=d/run_id=r/task_id=t5/.upload-claimed"
        self._write(claimed_upload_dir, claimed_rel, "claimed-mid-upload\n")
        (tmp_path / f"dag_id=d/run_id=r/task_id=t5/.attempt=1.log.trigger.{dead.id}.log.uploading").touch()

        cb_rel = get_callback_log_relative_path("d", "r_cb", str(uuid.uuid4()))
        self._write(tmp_path, cb_rel, "dead-cb-line\n")
        cb_upload_dir = (tmp_path / cb_rel).parent / ".upload-cb"
        self._write(cb_upload_dir, cb_rel, "dead-cb-line\n")

        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=delete_local_copy)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store, autospec=True)

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.watcher_logs.handle_orphaned_trigger_logs(own.id)

        assert store.objects == {
            dead_rel: "dead-mid-upload\n",
            cb_rel: "dead-cb-line\n",
        }
        assert not dead_upload_dir.exists()
        assert not dead_only_upload_dir.exists()
        assert not (tmp_path / cb_rel).parent.exists()
        if delete_local_copy:
            assert not dead_live_path.parent.exists()
            assert not dead_only_upload_dir.parent.exists()
        else:
            assert dead_live_path.read_text() == ""
        assert (alive_upload_dir / alive_rel).exists()
        assert (own_upload_dir / own_rel).exists()
        assert (claimed_upload_dir / claimed_rel).exists()

    @pytest.mark.parametrize("to_stdout", [True, False])
    def test_a_full_disk_does_not_stop_the_triggerer(
        self, jobless_supervisor, mocker, tmp_path, cap_structlog, to_stdout
    ):
        mocker.patch("airflow.sdk.log.configure_logging")
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.logger_cache[5] = WatcherLoggingFactory(
                log_path=get_trigger_log_relative_path(5, 1),
                trigger_id=5,
                to_stdout=to_stdout,
                on_error=jobless_supervisor._warn_trigger_log_error,
            )
            gen = jobless_supervisor._process_log_messages_from_subprocess()
            next(gen)
            gen.send(msgspec.json.encode({"event": "poll 1", "level": "info", "trigger_id": 5}))
            underlying = jobless_supervisor.logger_cache[5].bound_logger._logger
            # The disk fills up: every write fails, also after the file is reopened.
            full = mocker.MagicMock(
                closed=False, **{"write.side_effect": OSError(28, "No space left on device")}
            )
            full.close.side_effect = lambda: setattr(full, "closed", True)
            mocker.patch("pathlib.Path.open", return_value=full)
            underlying._file, underlying._write = full, full.write
            for n in (2, 3):
                gen.send(msgspec.json.encode({"event": f"poll {n}", "level": "info", "trigger_id": 5}))
            jobless_supervisor.close_trigger_log_files()

        events = [e["event"] for e in cap_structlog]
        # Every line still reaches the triggerer's output, once, and the failure is reported once.
        assert [events.count(f"poll {n}") for n in (1, 2, 3)] == [int(to_stdout), 1, 1]
        assert (
            events.count(
                "Could not write a trigger's log file; its lines go to the triggerer's output meanwhile"
            )
            == 1
        )
        assert full.closed

    def test_a_log_folder_that_cannot_be_created_does_not_stop_the_triggerer(
        self, jobless_supervisor, mocker, tmp_path, cap_structlog
    ):
        mocker.patch("airflow.sdk.log.configure_logging")
        (tmp_path / "triggers").write_text("a file where the folder should be")
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.logger_cache[5] = WatcherLoggingFactory(
                log_path=get_trigger_log_relative_path(5, 1), trigger_id=5, to_stdout=False
            )
            gen = jobless_supervisor._process_log_messages_from_subprocess()
            next(gen)
            gen.send(msgspec.json.encode({"event": "poll 1", "level": "info", "trigger_id": 5}))

        assert {"event": "poll 1", "trigger_id": 5} in cap_structlog

    def test_a_failed_flush_on_close_does_not_stop_the_triggerer(
        self, jobless_supervisor, mocker, cap_structlog
    ):
        own_file = mocker.MagicMock(spec=WatcherLoggingFactory)
        own_file.close.side_effect = OSError(28, "No space left on device")
        jobless_supervisor.logger_cache[3] = own_file

        jobless_supervisor.close_trigger_log_files()

        assert {"trigger_id": 3, "error": "[Errno 28] No space left on device"} in cap_structlog
        assert jobless_supervisor.logger_cache == {}

    def test_a_log_file_error_is_reported_at_most_once_a_minute(
        self, triggerer_clock, jobless_supervisor, cap_structlog
    ):
        jobless_supervisor.clock = triggerer_clock
        for now in (100.0, 130.0, 161.0):
            triggerer_clock.return_value = now
            jobless_supervisor._warn_trigger_log_error(5, OSError(28, "No space left on device"))

        assert [e.get("trigger_id") for e in cap_structlog if e.get("error")] == [5, 5]

    def test_a_finished_trigger_forgets_its_last_log_file_error(self, jobless_supervisor, mocker):
        jobless_supervisor.logger_cache[5] = mocker.MagicMock(spec=TriggerLoggingFactory)
        jobless_supervisor._warn_trigger_log_error(5, OSError(28, "No space left on device"))

        jobless_supervisor.finalize_trigger_log(5)

        assert 5 not in jobless_supervisor._trigger_log_errors_at

    @pytest.mark.parametrize(
        "error",
        [OSError(28, "No space left on device"), OSError(24, "Too many open files")],
        ids=["write", "open"],
    )
    def test_a_task_trigger_log_that_cannot_be_written_does_not_stop_the_triggerer(
        self, jobless_supervisor, mocker, tmp_path, cap_structlog, error
    ):
        mocker.patch("airflow.sdk.log.configure_logging")
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            factory = TriggerLoggingFactory(
                log_path="dag_id=d/attempt=1.log.trigger.1.log",
                ti=mocker.Mock(spec=RuntimeTaskInstanceProtocol),
                trigger_id=5,
                on_error=jobless_supervisor._warn_trigger_log_error,
            )
            jobless_supervisor.logger_cache[5] = factory
            gen = jobless_supervisor._process_log_messages_from_subprocess()
            next(gen)
            if error.errno == 24:
                mocker.patch("pathlib.Path.open", side_effect=error)
            else:
                gen.send(msgspec.json.encode({"event": "poll 1", "level": "info", "trigger_id": 5}))
                mocker.patch.object(factory.bound_logger._logger, "_write", side_effect=error)
            gen.send(msgspec.json.encode({"event": "poll 2", "level": "info", "trigger_id": 5}))
            gen.send(msgspec.json.encode({"event": "poll 3", "level": "info", "trigger_id": 5}))

        assert {"event": "poll 2", "trigger_id": 5} in cap_structlog
        assert {"event": "poll 3", "trigger_id": 5} in cap_structlog
        assert {"trigger_id": 5, "error": str(error)} in cap_structlog

    def test_without_remote_logging_only_the_newest_files_of_dead_triggerers_are_kept(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        own = supervisor_builder()
        alive, older, newer, one, two = self._add_rows(session, 0, 2, 1, triggers=2)
        paths = [
            get_trigger_log_relative_path(one.id, older.id),
            f"{get_trigger_log_dir(one.id, older.id)}/rotated/trigger.log",
            get_trigger_log_relative_path(one.id, newer.id),
            get_trigger_log_relative_path(two.id, older.id),
            get_trigger_log_relative_path(one.id, alive.id),
            get_trigger_log_relative_path(one.id, own.job.id),
            get_trigger_log_relative_path(one.id, uuid.uuid4()),
        ]
        for path in paths:
            self._write(tmp_path, path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)

        self._scan(own, tmp_path)

        assert [p for p in paths if (tmp_path / p).exists()] == paths[2:]

    def test_without_remote_logging_the_most_recently_written_files_are_kept(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        # On a log folder the triggerers share, an older triggerer took the watcher over when a newer one
        # died, and wrote its newest lines.
        own = supervisor_builder()
        older, newer, trigger = self._add_rows(session, 2, 1, triggers=1)
        for job, written in ((older, time.time()), (newer, time.time() - 3600)):
            self._write(tmp_path, get_trigger_log_relative_path(trigger.id, job.id), mtime=written)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)

        self._scan(own, tmp_path)

        assert [
            p.relative_to(tmp_path).as_posix() for p in (tmp_path / get_trigger_log_dir(trigger.id)).iterdir()
        ] == [get_trigger_log_dir(trigger.id, older.id)]

    @pytest.mark.parametrize("removed", ["file", "directory"])
    def test_without_remote_logging_files_removed_while_scanned_do_not_end_the_scan(
        self, supervisor_builder, session, mocker, tmp_path, removed
    ):
        # Nothing is claimed without remote logging: a triggerer starting too may remove what this one scans.
        own = supervisor_builder()
        older, newer, trigger = self._add_rows(session, 2, 1, triggers=1)
        paths = [get_trigger_log_relative_path(trigger.id, job.id) for job in (older, newer)]
        for n, path in enumerate(paths):
            self._write(tmp_path, path, mtime=time.time() - 3600 + n)
        removing = tmp_path / paths[0]
        if removed == "file":
            is_file = Path.is_file

            def removed_after_is_file(path):
                found = is_file(path)
                if path == removing:
                    path.unlink()
                return found

            mocker.patch.object(Path, "is_file", autospec=True, side_effect=removed_after_is_file)
        else:
            rglob = Path.rglob

            def removed_while_walked(path, pattern):
                if path == removing.parent:
                    raise FileNotFoundError(errno.ENOENT, "No such file or directory")  # as rglob on 3.11
                yield from rglob(path, pattern)

            mocker.patch.object(Path, "rglob", autospec=True, side_effect=removed_while_walked)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)

        self._scan(own, tmp_path)

        assert [p for p in paths if (tmp_path / p).exists()] == [paths[1]]
        assert not removing.parent.exists()

    def test_without_remote_logging_nothing_is_kept_of_triggers_that_no_longer_exist(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        own = supervisor_builder()
        alive, older, newer = self._add_rows(session, 0, 2, 1)
        # Ids no trigger row has, e.g. of a watcher whose kwargs changed.
        gone, gone_with_live = (max(session.scalars(select(Trigger.id)), default=0) + n for n in (1000, 1001))
        paths = [
            get_trigger_log_relative_path(gone, older.id),
            get_trigger_log_relative_path(gone, newer.id),
            f"{get_trigger_log_dir(gone, newer.id)}/rotated/trigger.log",
            get_trigger_log_relative_path(gone_with_live, newer.id),
            get_trigger_log_relative_path(gone_with_live, alive.id),
        ]
        for path in paths:
            self._write(tmp_path, path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)
        mocker.patch("airflow.utils.log.watcher_log._TRIGGER_ID_QUERY_CHUNK_SIZE", 1)

        self._scan(own, tmp_path)

        # A live triggerer's file is never touched, even for a trigger that is gone.
        assert [p for p in paths if (tmp_path / p).exists()] == [paths[4]]
        assert not (tmp_path / get_trigger_log_dir(gone)).exists()

    @pytest.mark.parametrize(
        "attributes",
        [
            pytest.param({"processors": (), "log_id_template": "{dag_id}"}, id="task-logs-only"),
            pytest.param({"processors": (lambda logger, name, event: event,)}, id="streams-each-line"),
        ],
    )
    def test_files_a_remote_handler_keeps_are_removed_as_without_remote_logging(
        self, supervisor_builder, session, mocker, tmp_path, attributes
    ):
        # A handler that takes only task logs, or has each line already, keeps no copy of a watcher's file.
        own = supervisor_builder()
        older, newer, trigger = self._add_rows(session, 2, 1, triggers=1)
        gone = trigger.id + 1000
        paths = [
            get_trigger_log_relative_path(trigger.id, older.id),
            get_trigger_log_relative_path(trigger.id, newer.id),
            get_trigger_log_relative_path(gone, newer.id),
        ]
        for n, path in enumerate(paths):
            self._write(tmp_path, path, mtime=time.time() - 3600 + n)
        handler = mocker.Mock(
            spec=["upload", "base_log_folder", "delete_local_copy", *attributes],
            base_log_folder=tmp_path,
            delete_local_copy=False,
            **attributes,
        )
        handler.upload.side_effect = lambda path, ti: (tmp_path / path).read_text()
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=handler)

        self._scan(own, tmp_path)

        assert sorted(c.args[0] for c in handler.upload.call_args_list) == sorted(paths)
        assert [p for p in paths if (tmp_path / p).exists()] == [paths[1]]
        assert not list(tmp_path.glob("triggers/*/*/.uploading"))

    @pytest.mark.parametrize(
        "processors",
        [pytest.param((), id="writes-nowhere"), pytest.param((object(),), id="lines-below-log-level")],
    )
    def test_files_a_handler_keeps_locally_are_never_removed(
        self, supervisor_builder, session, mocker, tmp_path, processors
    ):
        # Their lines are nowhere else: files of dead triggerers and of deleted triggers stay as they are.
        own = supervisor_builder()
        older, newer, trigger = self._add_rows(session, 2, 1, triggers=1)
        gone = trigger.id + 1000
        live = [
            get_trigger_log_relative_path(trigger.id, older.id),
            get_trigger_log_relative_path(trigger.id, newer.id),
            get_trigger_log_relative_path(gone, newer.id),
        ]
        paths = [
            *live,
            get_trigger_log_part_path(live[0], 1),
            get_trigger_log_held_path(live[0]),
            get_trigger_log_part_path(live[2], 1),
        ]
        for n, path in enumerate(paths):
            self._write(tmp_path, path, text=f"{n}\n", mtime=time.time() - 3600 + n)
        handler = self._keeping_local_files(mocker, tmp_path, processors)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", autospec=True, return_value=handler)

        self._scan(own, tmp_path)

        assert [(tmp_path / path).read_text() for path in paths] == [f"{n}\n" for n in range(len(paths))]
        handler.upload.assert_not_called()

    def test_files_a_failed_upload_left_are_kept_for_a_later_start(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        # S3, GCS and WASB log a failed upload and leave the file as it was: it is not a handler without a copy.
        own = supervisor_builder()
        older, newer, trigger = self._add_rows(session, 2, 1, triggers=1)
        paths = [get_trigger_log_relative_path(trigger.id, job.id) for job in (older, newer)]
        for n, path in enumerate(paths):
            self._write(tmp_path, path, mtime=time.time() - 3600 + n)
        store = self.S3RemoteLogIO(tmp_path)
        store.quiet_failures = len(paths)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        assert store.attempts == len(paths)
        assert [p for p in paths if (tmp_path / p).exists()] == paths

    @pytest.mark.parametrize(
        "store_class", ["HdfsRemoteLogIO", "OSSRemoteLogIO", "CustomRemoteLogIO", "OldS3RemoteLogIO"]
    )
    def test_files_a_store_keeps_after_uploading_them_are_uploaded_once(
        self, supervisor_builder, session, mocker, tmp_path, store_class
    ):
        # HDFS and OSS keep the file they stored unless delete_local_logs is on, and OSS appends.
        (dead,) = self._add_rows(session, 1)
        paths = [
            f"{get_trigger_log_dir(1, dead.id)}/rotated/trigger.000003.log",
            get_trigger_log_relative_path(1, dead.id),
        ]
        for n, path in enumerate(paths):
            self._write(tmp_path, path, json.dumps({"n": n}) + "\n")
        store = getattr(self, store_class)(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        own = supervisor_builder()

        for _ in range(2):  # a triggerer scans at start and once more
            self._scan(own, tmp_path)

        assert sorted(path for path, _, _ in store.uploads) == sorted(paths)
        assert store.lines() == list(range(len(paths)))
        assert not (tmp_path / get_trigger_log_dir(1)).exists()

    def test_uploaded_files_of_dead_triggerers_leave_no_directories(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        # Without delete_local_logs, S3, GCS and WASB empty the file they uploaded and leave its directory.
        own = supervisor_builder()
        alive, dead = self._add_rows(session, 0, 1)
        for path in (
            f"{get_trigger_log_dir(1, dead.id)}/rotated/trigger.000003.log",
            get_trigger_log_relative_path(1, dead.id),
            get_trigger_log_relative_path(2, dead.id),
            get_trigger_log_relative_path(2, alive.id),
            get_trigger_log_relative_path(3, own.job.id),
        ):
            self._write(tmp_path, path, '{"n": 0}\n')
        self._write(tmp_path, get_trigger_log_relative_path(4, dead.id), "")  # emptied by an earlier start
        store = self._Store(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        assert len(store.lines()) == 3
        assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.glob("triggers/*/*")) == sorted(
            [get_trigger_log_dir(2, alive.id), get_trigger_log_dir(3, own.job.id)]
        )
        assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.glob("triggers/*")) == [
            get_trigger_log_dir(2),
            get_trigger_log_dir(3),
        ]

    def test_files_another_triggerer_is_uploading_are_skipped(
        self, supervisor_builder, session, mocker, tmp_path
    ):
        # Triggerers that start together on a shared log folder see the same dead triggerer's files.
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        for trigger_id in (1, 2, 3):
            self._write(tmp_path, get_trigger_log_relative_path(trigger_id, dead.id))
        # Trigger 2's files are being uploaded by another triggerer; trigger 3's claim was left by one that
        # died while uploading.
        (tmp_path / f"{get_trigger_log_dir(2, dead.id)}/.uploading").touch()
        self._write(tmp_path, f"{get_trigger_log_dir(3, dead.id)}/.uploading", "", mtime=time.time() - 3600)
        store = self.S3RemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)

        self._scan(own, tmp_path)

        assert sorted(path for path, _, _ in store.uploads) == [
            get_trigger_log_relative_path(1, dead.id),
            get_trigger_log_relative_path(3, dead.id),
        ]
        assert [p.relative_to(tmp_path).as_posix() for p in tmp_path.glob("triggers/*/*/.uploading")] == [
            f"{get_trigger_log_dir(2, dead.id)}/.uploading"
        ]

    def test_files_a_stopped_scan_left_claimed_are_uploaded_once_the_claim_is_stale(
        self, supervisor_builder, session, mocker, tmp_path, watcher_clock
    ):
        # Stopped mid-scan, its container restarted at once: both scans of the new triggerer see the claim.
        own = supervisor_builder()
        (dead,) = self._add_rows(session, 1)
        self._write(tmp_path, get_trigger_log_relative_path(1, dead.id), '{"n": 0}\n')
        claim = tmp_path / f"{get_trigger_log_dir(1, dead.id)}/.uploading"
        claim.touch()
        store = self.S3RemoteLogIO(tmp_path)
        mocker.patch("airflow.sdk.log.load_remote_log_handler", autospec=True, return_value=store)
        watcher_logs = own.watcher_logs

        with conf_vars(
            {
                ("logging", "base_log_folder"): str(tmp_path),
                ("triggerer", "triggerer_health_check_threshold"): "30",
            }
        ):
            for now in (1000.0, 1031.0, 1700.0):
                if now == 1700.0:
                    os.utime(claim, (time.time() - 601, time.time() - 601))
                watcher_clock.return_value = now
                watcher_logs.maybe_handle_orphaned_trigger_logs(own.job.id)
                if watcher_logs._orphan_scan_thread is not None:
                    watcher_logs._orphan_scan_thread.join()
                assert store.lines() == ([0] if now == 1700.0 else [])

    def test_orphans_are_uploaded_off_the_main_loop(self, jobless_supervisor, mocker):
        # Thousands of files left by a killed triggerer are thousands of uploads, each a timeout while the
        # store is unreachable: meanwhile the main loop must still heartbeat and handle events.
        ran_in = []
        done = threading.Event()

        def scan(own_job_id):
            ran_in.append(threading.current_thread())
            done.set()

        mocker.patch.object(WatcherLogs, "handle_orphaned_trigger_logs", side_effect=scan)

        jobless_supervisor.watcher_logs.maybe_handle_orphaned_trigger_logs(None)

        assert done.wait(5)
        assert ran_in != [threading.current_thread()]

    def test_released_watchers_files_are_uploaded_off_the_main_loop(self, jobless_supervisor, mocker):
        # A triggerer whose watchers were taken over (after losing the database for a while) releases them
        # all at once.
        release = threading.Event()
        factory = mocker.MagicMock(spec=WatcherLoggingFactory)
        factory.upload_to_remote.side_effect = lambda **_: release.wait(5)
        jobless_supervisor.logger_cache[42] = factory

        jobless_supervisor._close_trigger_logger(42)

        factory.close.assert_not_called()  # still uploading
        release.set()
        jobless_supervisor.watcher_logs._upload_pool.shutdown(wait=True)
        factory.close.assert_called_once()

    def test_a_release_stored_while_the_upload_before_it_is_forgotten_is_kept(
        self, jobless_supervisor, mocker
    ):
        # An upload is forgotten on its own thread, maybe as the main thread stores the next release.
        watcher_logs, main = jobless_supervisor.watcher_logs, threading.current_thread()
        in_forget, stored, popped = threading.Event(), threading.Event(), threading.Event()

        class Releases(dict):
            def get(self, key, default=None):
                found = super().get(key, default)
                if threading.current_thread() is not main:
                    in_forget.set()
                    stored.wait(0.5)  # for the main thread to store the next release meanwhile
                return found

            def __setitem__(self, key, value):
                super().__setitem__(key, value)
                stored.set()

            def pop(self, key, default=None):
                found = super().pop(key, default)
                popped.set()
                return found

        watcher_logs._releases = Releases()
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=None)
        gates = [threading.Event(), threading.Event()]
        uploads = iter(gates)
        mocker.patch.object(
            WatcherLogs, "_upload_released", autospec=True, side_effect=lambda *_: next(uploads).wait(5)
        )
        first, second = (mocker.MagicMock(spec=WatcherLoggingFactory) for _ in range(2))

        watcher_logs.release(42, first)
        stored.clear()
        gates[0].set()
        assert in_forget.wait(5)
        watcher_logs.release(42, second)
        assert popped.wait(5)

        assert watcher_logs._releases[42].factory is second
        gates[1].set()
        watcher_logs._upload_pool.shutdown(wait=True)

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_a_watcher_back_while_a_streaming_handler_flushes_starts_at_once(
        self, jobless_supervisor, mocker, tmp_path, delete_local_copy
    ):
        # CloudWatch has each line already: its upload flushes, then with delete_local_logs removes the
        # directory of the file it sent, the held one's, not the live one's.
        streamed, started, release = [], threading.Event(), threading.Event()

        def stream(logger, method_name, event):
            streamed.append((os.path.relpath(logger._file.name, tmp_path), event["n"]))
            return event

        def upload(path, ti):
            started.set()
            release.wait(5)
            if delete_local_copy:
                shutil.rmtree((tmp_path / path).parent, ignore_errors=True)

        handler = mocker.Mock(spec=["processors", "upload"], processors=(stream,))
        handler.upload.side_effect = upload
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=handler)
        trigger, processors = self._watcher_trigger(mocker, 42), [stream, *self._processors()]
        live = get_trigger_log_relative_path(42, jobless_supervisor.id)
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._create(jobless_supervisor, trigger, mocker)
            for n in range(5):
                jobless_supervisor.logger_cache[42](processors).log(logging.INFO, "line", n=n)
            jobless_supervisor._close_trigger_logger(42)
            assert started.wait(5)

            self._create(jobless_supervisor, trigger, mocker)
            assert 42 in jobless_supervisor.logger_cache
            for n in range(5, 10):
                jobless_supervisor.logger_cache[42](processors).log(logging.INFO, "line", n=n)
            release.set()
            jobless_supervisor.watcher_logs._upload_pool.shutdown(wait=True)
            for n in range(10, 15):
                jobless_supervisor.logger_cache[42](processors).log(logging.INFO, "line", n=n)

        assert streamed == [(live, n) for n in range(15)]
        lines = (tmp_path / live).read_text().splitlines()
        assert [json.loads(line)["n"] for line in lines] == list(range(5, 15))

    def test_a_streaming_handlers_upload_never_removes_a_live_file_being_opened(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # With delete_local_logs, removed between its creation and its opening, its line would only go to the
        # triggerer's output.
        streamed, created, removed = [], threading.Event(), threading.Event()

        def upload(path, ti):
            created.wait(5)
            shutil.rmtree((tmp_path / path).parent, ignore_errors=True)
            removed.set()

        def init_log_file(path):
            new = create_log_file(path)  # the directories and the file
            created.set()
            removed.wait(5)
            return new

        handler = mocker.Mock(
            spec=["processors", "upload"],
            processors=(lambda logger, name, event: streamed.append(event["n"]) or event,),
        )
        handler.upload.side_effect = upload
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=handler)
        trigger, processors = self._watcher_trigger(mocker, 42), [*handler.processors, *self._processors()]
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._create(jobless_supervisor, trigger, mocker)
            jobless_supervisor.logger_cache[42](processors).log(logging.INFO, "line", n=0)
            mocker.patch("airflow.sdk.log.init_log_file", side_effect=init_log_file)
            jobless_supervisor._close_trigger_logger(42)
            self._create(jobless_supervisor, trigger, mocker)
            for n in range(1, 4):
                jobless_supervisor.logger_cache[42](processors).log(logging.INFO, "line", n=n)
            jobless_supervisor.watcher_logs._upload_pool.shutdown(wait=True)

        assert removed.is_set()
        assert streamed == [0, 1, 2, 3]

    @pytest.mark.parametrize("delete_local_copy", [False, True])
    def test_a_watcher_back_while_an_older_rotated_file_uploads_starts_at_once(
        self, jobless_supervisor, mocker, tmp_path, delete_local_copy
    ):
        # The release waits for that upload, minutes with an unreachable store: its file is held meanwhile.
        started, release = threading.Event(), threading.Event()
        store = self.S3RemoteLogIO(tmp_path, delete_local_copy=delete_local_copy)
        store_upload = store.upload

        def slow_upload(path, ti):
            if not started.is_set():
                started.set()
                release.wait(5)
            store_upload(path, ti)

        store.upload = slow_upload
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        trigger, n = self._watcher_trigger(mocker, 42), 0
        with self._capped(tmp_path):
            self._create(jobless_supervisor, trigger, mocker)
            logger = jobless_supervisor.logger_cache[42](self._processors())
            while 42 not in jobless_supervisor.watcher_logs._pending_rotated_uploads:
                logger.log(logging.INFO, "line", n=n)
                n += 1
            assert started.wait(5)
            for n in range(n, n + 3):
                logger.log(logging.INFO, "line", n=n)
            jobless_supervisor._close_trigger_logger(42)

            for _ in range(2):  # released again while the first one waits: one held file, sent once
                self._create(jobless_supervisor, trigger, mocker)
                assert 42 in jobless_supervisor.logger_cache
                logger = jobless_supervisor.logger_cache[42](self._processors())
                for n in range(n + 1, n + 21):
                    logger.log(logging.INFO, "line", n=n)
                jobless_supervisor._close_trigger_logger(42)
            release.set()
            jobless_supervisor.watcher_logs._upload_pool.shutdown(wait=True)

        assert store.lines() == list(range(n + 1))

    def test_a_watcher_back_while_its_file_uploads_starts_at_once_on_a_new_file(
        self, jobless_supervisor, mocker, tmp_path
    ):
        # Minutes per upload with an unreachable store: the released file is moved aside before it is sent.
        started, release = threading.Event(), threading.Event()
        store = self.S3RemoteLogIO(tmp_path)
        store_upload = store.upload

        def slow_upload(path, ti):
            started.set()
            release.wait(5)
            store_upload(path, ti)

        store.upload = slow_upload
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=store)
        trigger = self._watcher_trigger(mocker, 42)
        with self._capped(tmp_path):
            self._create(jobless_supervisor, trigger, mocker)
            self._log(jobless_supervisor, 42, range(5))
            jobless_supervisor._close_trigger_logger(42)
            assert started.wait(5)

            self._create(jobless_supervisor, trigger, mocker)
            assert 42 in jobless_supervisor.logger_cache
            # Past the size cap: it rotates only once the released file is uploaded.
            self._log(jobless_supervisor, 42, range(5, 50))
            release.set()
            jobless_supervisor.watcher_logs.upload_and_close(42, jobless_supervisor.logger_cache.pop(42))

        assert store.lines() == list(range(50))

    @pytest.mark.parametrize("store", [None, "s3", "failed-upload", "keeps-local-files"])
    @pytest.mark.parametrize("moved", [False, True], ids=["gone", "moved-then-gone"])
    def test_files_of_a_watcher_that_left_are_removed_once_its_trigger_no_longer_exists(
        self, supervisor_builder, session, mocker, tmp_path, store, moved
    ):
        # Only a triggerer that starts looks for other files to remove, and never at its own.
        remote = {"s3": self.S3RemoteLogIO, "failed-upload": self.HdfsRemoteLogIO}.get(store)
        if remote is not None:
            remote = remote(tmp_path)
            remote.raised_failures = int(store == "failed-upload")
        elif store == "keeps-local-files":
            remote = self._keeping_local_files(mocker, tmp_path, ())
        mocker.patch("airflow.sdk.log.load_remote_log_handler", return_value=remote)
        supervisor = supervisor_builder()
        trigger = Trigger(classpath="some.path.Trigger", kwargs={})
        trigger.triggerer_id = supervisor.job.id + 1
        session.add(trigger)
        session.commit()
        trigger_dir = tmp_path / get_trigger_log_dir(trigger.id)
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            self._create(supervisor, self._watcher_trigger(mocker, trigger.id), mocker)
            self._log(supervisor, trigger.id, range(3))
            if not moved:
                session.delete(trigger)
                session.commit()
            supervisor.update_triggers(set())
            supervisor.watcher_logs._upload_pool.shutdown(wait=True)
            if moved:
                supervisor.heartbeat_callback()
                assert trigger_dir.exists()
                session.delete(trigger)
                session.commit()
            supervisor.heartbeat_callback()

        assert trigger_dir.exists() is (store in ("failed-upload", "keeps-local-files"))
        if store == "s3":
            assert remote.lines() == list(range(3))
        if store == "keeps-local-files":
            assert self._lines_on_disk(next(trigger_dir.iterdir())) == list(range(3))

    def test_watchers_that_left_are_looked_up_once_a_heartbeat_in_chunks(
        self, supervisor_builder, mocker, tmp_path
    ):
        # Thousands of watchers can have been handed off to other triggerers: not in the query of every loop.
        mocker.patch.object(Trigger, "assign_unassigned")
        mocker.patch.object(TriggerRunnerSupervisor, "update_triggers")
        supervisor = supervisor_builder()
        left = {10**9 + n: get_trigger_log_relative_path(10**9 + n, supervisor.job.id) for n in range(1200)}
        supervisor.watcher_logs._left.update(left)
        bound = []

        def count_bound(conn, cursor, statement, parameters, context, executemany):
            bound.append(len(parameters or ()))

        event.listen(settings.engine, "before_cursor_execute", count_bound)
        try:
            with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
                supervisor.load_triggers()
                in_loop, bound[:] = list(bound), []
                supervisor.heartbeat_callback()
        finally:
            event.remove(settings.engine, "before_cursor_execute", count_bound)

        assert max(in_loop) < 100
        assert sorted(n for n in bound if n >= 100) == [200, 500, 500]
        assert supervisor.watcher_logs._left == {}

    def test_open_files_are_uploaded_side_by_side_at_stop(self, jobless_supervisor, mocker):
        # One after the other, thousands of watchers' files take longer than a container's stop timeout.
        both = threading.Barrier(2, timeout=5)
        factories = {t: mocker.MagicMock(spec=WatcherLoggingFactory) for t in (1, 2)}
        for factory in factories.values():
            factory.upload_to_remote.side_effect = lambda **_: both.wait()
        jobless_supervisor.logger_cache.update(factories)

        jobless_supervisor.close_trigger_log_files()

        assert not both.broken
        for factory in factories.values():
            factory.close.assert_called_once()

    def test_recovery_is_written_to_the_watchers_file(self, jobless_supervisor, tmp_path, cap_structlog):
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            jobless_supervisor.logger_cache[5] = WatcherLoggingFactory(
                log_path=get_trigger_log_relative_path(5, 1), trigger_id=5, to_stdout=True
            )
            jobless_supervisor.trigger_kinds[5] = "asset_watcher"

            jobless_supervisor.failure_tracker.record_failure(5, now=0)
            jobless_supervisor.record_trigger_success(5)
            jobless_supervisor.close_trigger_log_files()

        line = json.loads((tmp_path / get_trigger_log_relative_path(5, 1)).read_text())
        assert {k: line[k] for k in ("event", "trigger_id", "trigger_kind", "after_failures")} == {
            "event": "Trigger recovered",
            "trigger_id": 5,
            "trigger_kind": "asset_watcher",
            "after_failures": 1,
        }
        # Once on stdout, from the triggerer's own logger.
        assert [e["event"] for e in cap_structlog].count("Trigger recovered") == 1


@pytest.mark.execution_timeout(30)
def test_finished_trigger_logs_upload_off_the_main_loop(jobless_supervisor):
    """A batch of finished triggers must not block _handle_request behind slow uploads.

    Every upload blocks on an event that is only set after _handle_request has
    returned, so if the uploads ran inline on the main loop the request could
    never complete; the uploads timing out instead keeps a failure bounded.
    """
    trigger_ids = list(range(40))
    uploaded: list[int] = []
    closed: list[int] = []
    release_uploads = threading.Event()
    workers_busy = threading.Event()
    started = 0
    started_lock = threading.Lock()

    def make_factory(trigger_id: int) -> MagicMock:
        factory = MagicMock(spec=TriggerLoggingFactory)

        def upload() -> None:
            nonlocal started
            with started_lock:
                started += 1
                if started == jobless_supervisor._log_upload_executor._max_workers:
                    workers_busy.set()
            release_uploads.wait(timeout=10)
            uploaded.append(trigger_id)

        factory.upload_to_remote.side_effect = upload
        factory.close.side_effect = lambda: closed.append(trigger_id)
        return factory

    jobless_supervisor.logger_cache.update({tid: make_factory(tid) for tid in trigger_ids})
    jobless_supervisor.running_triggers.update(trigger_ids)

    msg = messages.TriggerStateChanges(finished=trigger_ids)
    jobless_supervisor._handle_request(msg, log=MagicMock(spec=FilteringBoundLogger), req_id=0)

    # _handle_request returned while every pool worker is still blocked in an
    # upload and none has finished: the uploads are running off the main loop.
    assert workers_busy.wait(timeout=5)
    assert not uploaded

    release_uploads.set()
    _wait_for_log_uploads(jobless_supervisor)
    assert sorted(uploaded) == trigger_ids
    assert sorted(closed) == trigger_ids
    assert not jobless_supervisor.logger_cache


def _callback_trigger(mocker, callback_id: uuid.UUID, trigger_id: int):
    """Build a Mock callback trigger whose log path is derived from ``callback_id``."""
    callback = mocker.Mock(spec=Callback)
    callback.id = callback_id
    callback.data = {
        "dag_id": "test_dag",
        "kwargs": {"context": {"dag_run": {"dag_id": "test_dag", "dag_run_id": "manual__2024-01-01"}}},
    }
    trigger = mocker.Mock(spec=Trigger)
    trigger.id = trigger_id
    trigger.classpath = "airflow.triggers.callback.CallbackTrigger"
    trigger.encrypted_kwargs = ""
    trigger.consecutive_failures = None
    trigger.task_instance = None
    trigger.assets = None
    trigger.callback = callback
    return trigger


def test_create_workload_defers_while_previous_log_upload_pending(jobless_supervisor, mocker):
    """A new trigger reusing a log path is deferred until the previous upload of it finishes.

    The new logger truncates the file on open and the remote handler may delete it after
    upload, so neither may race a still-running upload of the same path. The previous
    upload may belong to a different trigger id: a task that resumed and deferred again
    gets a new trigger row but writes to the same log path.
    """
    callback_id = uuid.uuid4()
    log_path = f"triggerer_callbacks/test_dag/manual__2024-01-01/{callback_id}/callback.log"

    factory = MagicMock(spec=TriggerLoggingFactory)
    factory.log_path = log_path
    upload_started = threading.Event()
    release_upload = threading.Event()

    def upload() -> None:
        upload_started.set()
        release_upload.wait(timeout=10)

    factory.upload_to_remote.side_effect = upload
    jobless_supervisor.logger_cache[7] = factory
    jobless_supervisor.finalize_trigger_log(7)
    assert upload_started.wait(timeout=5)

    trigger = _callback_trigger(mocker, callback_id, trigger_id=8)

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(spec=DBDagBag),
        render_log_fname=lambda *, ti: "trigger.log",
        session=mocker.Mock(spec=Session),
    )
    assert workload is None
    assert trigger.id not in jobless_supervisor.logger_cache

    release_upload.set()
    _wait_for_log_uploads(jobless_supervisor)
    assert log_path not in jobless_supervisor._pending_log_uploads
    factory.close.assert_called_once()

    workload = jobless_supervisor._create_workload(
        trigger=trigger,
        dag_bag=mocker.Mock(spec=DBDagBag),
        render_log_fname=lambda *, ti: "trigger.log",
        session=mocker.Mock(spec=Session),
    )
    assert workload is not None
    assert jobless_supervisor.logger_cache[trigger.id].log_path == log_path


@pytest.mark.parametrize("release_first", ["first", "second"])
def test_create_workload_defers_until_all_uploads_of_a_path_finish(jobless_supervisor, mocker, release_first):
    """Creation defers until every pending upload of a log path has finished.

    Two triggers can reuse one log path, so tracking a single future per path
    lost the first upload when a second one was submitted for the same path
    and creation could proceed while it was still running. Both completion
    orders matter: releasing the newer upload first is the case where the
    single-future implementation wrongly stopped deferring.
    """
    callback_id = uuid.uuid4()
    log_path = f"triggerer_callbacks/test_dag/manual__2024-01-01/{callback_id}/callback.log"

    def make_blocked_factory() -> tuple[MagicMock, threading.Event, threading.Event]:
        factory = MagicMock(spec=TriggerLoggingFactory)
        factory.log_path = log_path
        started = threading.Event()
        release = threading.Event()

        def upload() -> None:
            started.set()
            release.wait(timeout=10)

        factory.upload_to_remote.side_effect = upload
        return factory, started, release

    factory_a, started_a, release_a = make_blocked_factory()
    factory_b, started_b, release_b = make_blocked_factory()
    jobless_supervisor.logger_cache[7] = factory_a
    jobless_supervisor.logger_cache[9] = factory_b
    jobless_supervisor.finalize_trigger_log(7)
    jobless_supervisor.finalize_trigger_log(9)
    assert started_a.wait(timeout=5)
    assert started_b.wait(timeout=5)
    assert len(jobless_supervisor._pending_log_uploads[log_path]) == 2

    trigger = _callback_trigger(mocker, callback_id, trigger_id=8)
    create_kwargs = {
        "trigger": trigger,
        "dag_bag": mocker.Mock(spec=DBDagBag),
        "render_log_fname": lambda *, ti: "trigger.log",
        "session": mocker.Mock(spec=Session),
    }
    assert jobless_supervisor._create_workload(**create_kwargs) is None

    if release_first == "first":
        release, released_factory, other_release = release_a, factory_a, release_b
        released_future = jobless_supervisor._pending_log_uploads[log_path][0]
    else:
        release, released_factory, other_release = release_b, factory_b, release_a
        released_future = jobless_supervisor._pending_log_uploads[log_path][1]
    release.set()
    done, _ = wait([released_future], timeout=5)
    assert done, "first upload of the shared path did not finish"
    # The other upload is still running, so creation must still defer, whether
    # or not the finished upload's done callback has removed it yet.
    assert jobless_supervisor._create_workload(**create_kwargs) is None
    released_factory.close.assert_called_once()

    other_release.set()
    _wait_for_log_uploads(jobless_supervisor)
    assert jobless_supervisor._create_workload(**create_kwargs) is not None
    assert jobless_supervisor.logger_cache[trigger.id].log_path == log_path


def test_drain_log_uploads_waits_for_pending_uploads(jobless_supervisor, mocker):
    """drain_log_uploads() waits for pending uploads to finish, then shuts the pool down."""
    # The fixture's mocked child exits immediately once signalled.
    jobless_supervisor._process.wait.return_value = 0
    factory = MagicMock(spec=TriggerLoggingFactory)
    factory.log_path = "some/path.log"
    upload_started = threading.Event()
    release_upload = threading.Event()

    def upload() -> None:
        upload_started.set()
        release_upload.wait(timeout=10)

    factory.upload_to_remote.side_effect = upload
    jobless_supervisor.logger_cache[7] = factory
    jobless_supervisor.finalize_trigger_log(7)
    assert upload_started.wait(timeout=5)

    jobless_supervisor.kill()
    # kill() returned while the upload is still blocked: it did not drain.
    factory.close.assert_not_called()

    drain_thread = threading.Thread(target=jobless_supervisor.drain_log_uploads)
    drain_thread.start()
    drain_thread.join(timeout=2)
    # The drain is still waiting: it cannot return while the upload is blocked.
    assert drain_thread.is_alive()
    release_upload.set()
    drain_thread.join(timeout=10)
    assert not drain_thread.is_alive()

    factory.upload_to_remote.assert_called_once()
    factory.close.assert_called_once()
    with pytest.raises(RuntimeError):
        jobless_supervisor._log_upload_executor.submit(lambda: None)


def test_kill_with_sigkill_drops_queued_log_uploads(jobless_supervisor, blocked_log_upload_pool, mocker):
    """A forced kill drops queued uploads instead of draining the pool."""
    # The fixture's mocked child exits immediately once signalled.
    jobless_supervisor._process.wait.return_value = 0
    mock_log = mocker.patch("airflow.jobs.triggerer_job_runner.log", spec=FilteringBoundLogger)
    shutdown = mocker.patch.object(jobless_supervisor._log_upload_executor, "shutdown", autospec=True)

    jobless_supervisor.kill(signal.SIGKILL)

    # kill() returned while every worker was still blocked: it did not wait for the pool.
    assert not any(worker.done() for worker in blocked_log_upload_pool.workers)
    assert blocked_log_upload_pool.queued.cancelled()
    # shutdown() is never called: its lock is held by a submit() this kill could interrupt.
    shutdown.assert_not_called()
    # The dropped upload is named in a warning: it is the only trace it was never uploaded.
    mock_log.warning.assert_called_once_with(
        "Forced exit dropped queued trigger log uploads; those logs are only on local disk",
        count=1,
        log_paths=["some/path.log"],
        in_flight_uploads=1,
    )
    blocked_log_upload_pool.factory.upload_to_remote.assert_not_called()


@pytest.mark.execution_timeout(30)
def test_kill_with_sigkill_while_main_thread_holds_pending_uploads_lock(
    jobless_supervisor, blocked_log_upload_pool, mocker
):
    """kill(SIGKILL) must not deadlock when it interrupts the lock holder."""
    # The fixture's mocked child exits immediately once signalled.
    jobless_supervisor._process.wait.return_value = 0
    mock_log = mocker.patch("airflow.jobs.triggerer_job_runner.log", spec=FilteringBoundLogger)

    with jobless_supervisor._pending_log_uploads_lock:
        jobless_supervisor.kill(signal.SIGKILL)

    assert blocked_log_upload_pool.queued.cancelled()
    mock_log.warning.assert_called_once_with(
        "Forced exit dropped queued trigger log uploads; those logs are only on local disk",
        count=1,
        log_paths=["some/path.log"],
        in_flight_uploads=1,
    )


def test_kill_with_sigkill_without_queued_uploads_logs_no_drop_warning(jobless_supervisor, mocker):
    """A forced kill that drops nothing must not warn about dropped uploads."""
    # The fixture's mocked child exits immediately once signalled.
    jobless_supervisor._process.wait.return_value = 0
    mock_log = mocker.patch("airflow.jobs.triggerer_job_runner.log", spec=FilteringBoundLogger)

    jobless_supervisor.kill(signal.SIGKILL)

    mock_log.warning.assert_not_called()


def test_log_upload_workers_must_be_at_least_one(monkeypatch):
    """A non-positive log_upload_workers fails with a message naming the option."""
    monkeypatch.setattr("airflow.jobs.triggerer_job_runner._LOG_UPLOAD_MAX_WORKERS", 0)

    with pytest.raises(ValueError, match="log_upload_workers must be at least 1"):
        _create_log_upload_executor()


def test_finished_trigger_message_during_kill_still_uploads(jobless_supervisor, mocker):
    """A finished-trigger message arriving while kill() services the child still uploads.

    The main loop has already exited, so the pool must still be usable until
    kill() returns; draining it any earlier would make finalize_trigger_log
    submit to a shut-down executor and lose the log.
    """
    # The fixture's mocked child exits immediately once signalled.
    jobless_supervisor._process.wait.return_value = 0
    factory = MagicMock(spec=TriggerLoggingFactory)
    factory.log_path = "some/path.log"
    jobless_supervisor.logger_cache[7] = factory

    with jobless_supervisor.run_context():
        pass

    msg = messages.TriggerStateChanges(finished=[7])
    selector = jobless_supervisor.selector

    def select_once(timeout=None):
        selector.select.side_effect = None
        jobless_supervisor._handle_request(msg, log=MagicMock(spec=FilteringBoundLogger), req_id=0)
        return []

    selector.select.side_effect = select_once
    jobless_supervisor.kill()

    _wait_for_log_uploads(jobless_supervisor)
    factory.upload_to_remote.assert_called_once()
    factory.close.assert_called_once()
    jobless_supervisor.drain_log_uploads()
    with pytest.raises(RuntimeError):
        jobless_supervisor._log_upload_executor.submit(lambda: None)


def test_log_upload_done_logs_unexpected_future_exception(jobless_supervisor, mocker):
    """An exception escaping the upload worker must be logged, not swallowed."""
    boom = RuntimeError("boom")
    future: Future[None] = Future()
    future.set_exception(boom)
    jobless_supervisor._pending_log_uploads["some/path.log"] = [future]
    mock_log = mocker.patch("airflow.jobs.triggerer_job_runner.log", spec=FilteringBoundLogger)

    jobless_supervisor._on_log_upload_done("some/path.log", future)

    assert "some/path.log" not in jobless_supervisor._pending_log_uploads
    mock_log.exception.assert_called_once_with(
        "Trigger log upload raised an unexpected exception", log_path="some/path.log", exc_info=boom
    )


class TestTriggerRunner:
    @pytest.mark.asyncio
    @mock.patch("airflow.jobs.triggerer_job_runner.set_current_team_name", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.SUPERVISOR_COMMS", create=True)
    @mock.patch("airflow.jobs.triggerer_job_runner.TriggerCommsDecoder", autospec=True)
    @mock.patch("asyncio.open_connection", autospec=True, return_value=(None, None))
    @mock.patch("airflow.jobs.triggerer_job_runner.socket", autospec=True)
    async def test_init_comms_sets_the_current_team(
        self, _socket, _open_connection, mock_decoder_cls, _supervisor_comms, mock_set_current_team_name
    ) -> None:
        mock_decoder_cls.return_value._from_frame.return_value = messages.StartTriggerer(team_name="team_a")

        await TriggerRunner().init_comms()

        mock_set_current_team_name.assert_called_once_with("team_a")

    def test_blocked_main_thread_warning_threshold_decode(self) -> None:
        with conf_vars({("triggerer", "blocked_main_thread_warning_threshold"): "0.5"}):
            trigger_runner = TriggerRunner()

        assert trigger_runner.blocked_main_thread_warning_threshold == 0.5

    @conf_vars({("triggerer", "shared_stream_ack_timeout"): "60.0"})
    def test_shared_stream_ack_timeout_config_wiring(self) -> None:
        """[triggerer] shared_stream_ack_timeout is wired into SharedStreamManager.ack_timeout."""
        trigger_runner = TriggerRunner()
        assert trigger_runner._shared_streams._ack_timeout == 60.0

    @conf_vars({("triggerer", "shared_stream_cohort_grace_period"): "3.0"})
    def test_shared_stream_cohort_grace_period_config_wiring(self) -> None:
        """[triggerer] shared_stream_cohort_grace_period is wired into SharedStreamManager."""
        trigger_runner = TriggerRunner()
        assert trigger_runner._shared_streams._cohort_grace_period == 3.0

    def test_get_trigger_by_classpath_requires_basetrigger_subclass(self) -> None:
        """
        ``classpath`` comes from the (attacker-influenceable) deferred-task payload, so
        ``get_trigger_by_classpath`` must refuse anything that is not a ``BaseTrigger``
        subclass before it is cached and instantiated -- otherwise an arbitrary importable
        callable (e.g. ``subprocess.check_output``) could be invoked in the triggerer.
        """
        trigger_runner = TriggerRunner()

        # A real BaseTrigger subclass resolves and is cached.
        assert (
            trigger_runner.get_trigger_by_classpath("airflow.triggers.testing.SuccessTrigger")
            is SuccessTrigger
        )

        # An arbitrary importable callable is rejected and never cached.
        with pytest.raises(TypeError, match="does not resolve to a"):
            trigger_runner.get_trigger_by_classpath("subprocess.check_output")
        assert "subprocess.check_output" not in trigger_runner.trigger_cache

    @pytest.fixture
    def watchdog(self, mocker, triggerer_clock):
        with conf_vars({("triggerer", "blocked_main_thread_warning_threshold"): "0.5"}):
            runner = TriggerRunner(clock=triggerer_clock)
        runner.log = AsyncMock(spec=FilteringBoundLogger)

        async def fake_sleep(_):
            runner.stop = True

        mock_asyncio = mocker.patch("airflow.jobs.triggerer_job_runner.asyncio", autospec=True)
        mock_asyncio.sleep.side_effect = fake_sleep
        stats_incr = mocker.patch("airflow.jobs.triggerer_job_runner.stats.incr", autospec=True)
        return runner, stats_incr

    @pytest.mark.asyncio
    async def test_block_watchdog_does_not_log_when_threshold_is_not_exceeded(self, watchdog) -> None:
        trigger_runner, mock_stats_incr = watchdog
        trigger_runner.clock.side_effect = [1.0, 1.4]

        await trigger_runner.block_watchdog()

        assert trigger_runner.clock.call_count == 2
        trigger_runner.log.ainfo.assert_not_called()
        mock_stats_incr.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param("team_a", {"team_name": "team_a"}, id="with_team"),
            pytest.param(None, {}, id="without_team"),
        ],
    )
    async def test_block_watchdog_logs_when_threshold_is_exceeded(
        self, team_name, expected_tags, watchdog
    ) -> None:
        trigger_runner, mock_stats_incr = watchdog
        trigger_runner.team_name = team_name
        trigger_runner.clock.side_effect = [1.0, 1.6]

        await trigger_runner.block_watchdog()

        trigger_runner.log.ainfo.assert_awaited_once()
        log_message, elapsed, threshold = trigger_runner.log.ainfo.await_args.args
        assert "configured warning threshold" in log_message
        assert elapsed == pytest.approx(0.6)
        assert threshold == 0.5
        mock_stats_incr.assert_called_once_with("triggers.blocked_main_thread", tags=expected_tags)

    def test_run_inline_trigger_canceled(self, session) -> None:
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.timeout_after = None
        mock_trigger.run.side_effect = asyncio.CancelledError()
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

    def test_run_inline_trigger_timeout(self, session, cap_structlog) -> None:
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError()
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(
                trigger_runner.run_trigger(
                    1, mock_trigger, timeout_after=timezone.utcnow() - datetime.timedelta(hours=1)
                )
            )
        assert {"event": "Trigger cancelled due to timeout", "log_level": "error"} in cap_structlog

    def test_run_trigger_calls_on_kill_for_user_action(self, session, cap_structlog) -> None:
        """on_kill() is called when CancelledError carries the user-action sentinel."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError(_USER_ACTION_CANCEL_MSG)
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1
        mock_trigger.on_kill = AsyncMock()

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.on_kill.assert_awaited_once()
        assert {
            "event": "Trigger cancelled by user action, invoking on_kill",
            "log_level": "info",
            "name": "mock_name",
        } in cap_structlog

    def test_run_trigger_skips_on_kill_without_user_action_message(self, session) -> None:
        """on_kill() is not called when CancelledError has no user-action sentinel (shutdown/EOF)."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError()
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1
        mock_trigger.on_kill = AsyncMock()

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.on_kill.assert_not_called()

    def test_run_trigger_skips_on_kill_when_trigger_reassigned(self, session, cap_structlog) -> None:
        """on_kill() is not called when the trigger was handed to another triggerer."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError(_REASSIGNED_CANCEL_MSG)
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1
        mock_trigger.on_kill = AsyncMock()

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.on_kill.assert_not_called()
        assert {
            "event": "Trigger reassigned to another triggerer, dropping it without on_kill",
            "log_level": "info",
            "name": "mock_name",
        } in cap_structlog

    def test_run_trigger_skips_on_kill_and_runs_cleanup_when_trigger_paused(
        self, session, cap_structlog
    ) -> None:
        """A paused trigger releases local resources through cleanup() without cancelling external work."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError(_PAUSED_CANCEL_MSG)
        mock_trigger.task_instance = MagicMock(spec=TaskInstance)
        mock_trigger.task_instance.map_index = -1

        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.on_kill.assert_not_called()
        mock_trigger.cleanup.assert_awaited_once()
        assert {
            "event": "Trigger paused or unassigned, dropping it without on_kill",
            "log_level": "info",
            "name": "mock_name",
        } in cap_structlog

    @pytest.mark.asyncio
    async def test_cancel_triggers_uses_distinct_messages_for_user_action_and_reassignment(self) -> None:
        trigger_runner = TriggerRunner()
        user_task = MagicMock(spec=asyncio.Task)
        reassigned_task = MagicMock(spec=asyncio.Task)
        paused_task = MagicMock(spec=asyncio.Task)
        trigger_runner.triggers = {
            1: {"task": user_task, "is_watcher": False, "name": "user", "events": 0},
            2: {"task": reassigned_task, "is_watcher": False, "name": "moved", "events": 0},
            3: {"task": paused_task, "is_watcher": False, "name": "paused", "events": 0},
        }
        trigger_runner.to_cancel.append(1)
        trigger_runner.to_release.append(2)
        trigger_runner.to_pause.append(3)
        # An id the runner no longer knows about is ignored on all queues.
        trigger_runner.to_cancel.append(4)
        trigger_runner.to_release.append(5)
        trigger_runner.to_pause.append(6)

        await trigger_runner.cancel_triggers()

        user_task.cancel.assert_called_once_with(_USER_ACTION_CANCEL_MSG)
        reassigned_task.cancel.assert_called_once_with(_REASSIGNED_CANCEL_MSG)
        paused_task.cancel.assert_called_once_with(_PAUSED_CANCEL_MSG)
        assert not trigger_runner.to_cancel
        assert not trigger_runner.to_release
        assert not trigger_runner.to_pause

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("queue_name", "cancel_msg"),
        [("to_cancel", _USER_ACTION_CANCEL_MSG), ("to_release", _REASSIGNED_CANCEL_MSG)],
    )
    async def test_cancel_triggers_repeats_cancellation_only_after_grace(
        self, triggerer_clock, queue_name, cancel_msg
    ) -> None:
        """A repeat cancel/release is delivered only once _CANCEL_REDELIVERY_DELAY has passed."""
        trigger_runner = TriggerRunner(clock=triggerer_clock)
        task = MagicMock(spec=asyncio.Task)
        trigger_runner.triggers = {1: {"task": task, "is_watcher": False, "name": "t", "events": 0}}
        queue = getattr(trigger_runner, queue_name)

        for now in (100.0, 101.0, 100.0 + _CANCEL_REDELIVERY_DELAY - 0.5):
            triggerer_clock.return_value = now
            queue.append(1)
            await trigger_runner.cancel_triggers()
        task.cancel.assert_called_once_with(cancel_msg)

        triggerer_clock.return_value = 100.0 + _CANCEL_REDELIVERY_DELAY
        queue.append(1)
        await trigger_runner.cancel_triggers()
        assert task.cancel.call_args_list == [mock.call(cancel_msg), mock.call(cancel_msg)]

    @pytest.mark.asyncio
    async def test_cancel_triggers_retries_cancel_of_not_yet_created_trigger(self) -> None:
        """A cancel arriving before the trigger task exists does not count as delivered: the
        supervisor's next re-send cancels the trigger once it is running, and only that one."""
        trigger_runner = TriggerRunner()
        trigger_runner.to_cancel.append(1)
        await trigger_runner.cancel_triggers()

        task = MagicMock(spec=asyncio.Task)
        trigger_runner.triggers = {1: {"task": task, "is_watcher": False, "name": "t", "events": 0}}
        for _ in range(2):
            trigger_runner.to_cancel.append(1)
            await trigger_runner.cancel_triggers()

        task.cancel.assert_called_once_with(_USER_ACTION_CANCEL_MSG)

    @pytest.mark.asyncio
    async def test_cleanup_finished_triggers_forgets_delivered_cancel(self) -> None:
        """A trigger reusing a finished trigger's id is cancelled on its first sync."""
        trigger_runner = TriggerRunner()
        done_task = MagicMock(spec=asyncio.Task)
        done_task.done.return_value = True
        done_task.result.side_effect = asyncio.CancelledError()
        trigger_runner.triggers = {1: {"task": done_task, "is_watcher": False, "name": "t", "events": 0}}
        for _ in range(2):
            trigger_runner.to_cancel.append(1)
            await trigger_runner.cancel_triggers()
        done_task.cancel.assert_called_once_with(_USER_ACTION_CANCEL_MSG)

        # Queued by the task's done callback in create_triggers(), which a mock task never runs.
        trigger_runner._finished_trigger_ids.append(1)
        assert await trigger_runner.cleanup_finished_triggers() == [1]

        new_task = MagicMock(spec=asyncio.Task)
        trigger_runner.triggers = {1: {"task": new_task, "is_watcher": False, "name": "t2", "events": 0}}
        trigger_runner.to_cancel.append(1)
        await trigger_runner.cancel_triggers()

        new_task.cancel.assert_called_once_with(_USER_ACTION_CANCEL_MSG)

    @pytest.mark.asyncio
    @pytest.mark.execution_timeout(15)
    async def test_repeated_cancel_syncs_do_not_abort_on_kill(self) -> None:
        """A cancel re-sent while on_kill() runs does not cut on_kill() short."""
        run_started = asyncio.Event()
        on_kill_started = asyncio.Event()
        release_on_kill = asyncio.Event()
        on_kill_completed = asyncio.Event()

        class _SlowCleanupTrigger(BaseTrigger):
            def serialize(self):
                return (f"{type(self).__module__}.{type(self).__qualname__}", {})

            async def run(self):
                run_started.set()
                await asyncio.sleep(3600)
                yield TriggerEvent(True)  # pragma: no cover

            async def on_kill(self):
                on_kill_started.set()
                await release_on_kill.wait()
                on_kill_completed.set()

        trigger_runner = TriggerRunner()
        task = asyncio.create_task(trigger_runner.run_trigger(1, _SlowCleanupTrigger()))
        task.add_done_callback(lambda _: trigger_runner._finished_trigger_ids.append(1))
        trigger_runner.triggers = {1: {"task": task, "is_watcher": False, "name": "slow", "events": 0}}
        await asyncio.wait_for(run_started.wait(), timeout=5)

        trigger_runner.to_cancel.append(1)
        await trigger_runner.cancel_triggers()
        await asyncio.wait_for(on_kill_started.wait(), timeout=5)

        trigger_runner.to_cancel.append(1)
        await trigger_runner.cancel_triggers()
        release_on_kill.set()

        await asyncio.wait([task], timeout=10)
        assert task.done()
        assert on_kill_completed.is_set()
        assert await trigger_runner.cleanup_finished_triggers() == [1]

    @pytest.mark.asyncio
    async def test_sync_state_to_supervisor_queues_released_triggers(self) -> None:
        trigger_runner = TriggerRunner()
        trigger_runner.comms_decoder = AsyncMock(spec=TriggerCommsDecoder)
        trigger_runner.comms_decoder.asend.return_value = messages.TriggerStateSync(
            to_create=[], to_cancel={1}, to_release={2}, to_pause={3}
        )

        await trigger_runner.sync_state_to_supervisor([])

        assert list(trigger_runner.to_cancel) == [1]
        assert list(trigger_runner.to_release) == [2]
        assert list(trigger_runner.to_pause) == [3]

    @pytest.mark.asyncio
    async def test_sync_state_to_supervisor_passes_discarded_events_to_shared_streams(self) -> None:
        trigger_runner = TriggerRunner()
        trigger_runner.comms_decoder = AsyncMock(spec=TriggerCommsDecoder)
        trigger_runner.comms_decoder.asend.return_value = messages.TriggerStateSync(
            to_create=[], to_cancel=set(), events_discarded=[4, 8]
        )

        with mock.patch.object(trigger_runner._shared_streams, "mark_discarded", autospec=True) as mark:
            await trigger_runner.sync_state_to_supervisor([])

        mark.assert_called_once_with([4, 8])

    def test_run_trigger_on_kill_exception_does_not_swallow_cancelled_error(
        self, session, cap_structlog, mocker
    ) -> None:
        """CancelledError propagates even if on_kill() raises."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError(_USER_ACTION_CANCEL_MSG)
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1
        mock_trigger.on_kill = AsyncMock(side_effect=RuntimeError("external API down"))
        mock_trigger.cleanup = AsyncMock()

        spy_awarning = mocker.spy(trigger_runner.log, "awarning")
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.on_kill.assert_awaited_once()
        mock_trigger.cleanup.assert_awaited_once()
        assert {
            "event": "on_kill() raised an exception",
            "log_level": "warning",
            "name": "mock_name",
        } in cap_structlog
        spy_awarning.assert_called_once()
        assert spy_awarning.call_args.args == ("on_kill() raised an exception",)
        assert spy_awarning.call_args.kwargs["name"] == "mock_name"
        assert isinstance(spy_awarning.call_args.kwargs["exc_info"], RuntimeError)
        assert str(spy_awarning.call_args.kwargs["exc_info"]) == "external API down"

    def test_run_trigger_cleanup_exception_logged_and_not_reraised(
        self, session, cap_structlog, mocker
    ) -> None:
        """cleanup() exceptions are logged as a warning with traceback and not re-raised."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError()
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1
        mock_trigger.cleanup = AsyncMock(side_effect=RuntimeError("cleanup boom"))

        spy_awarning = mocker.spy(trigger_runner.log, "awarning")
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.cleanup.assert_awaited_once()
        assert {
            "event": "cleanup() raised an exception",
            "log_level": "warning",
            "name": "mock_name",
        } in cap_structlog
        spy_awarning.assert_called_once()
        assert spy_awarning.call_args.args == ("cleanup() raised an exception",)
        assert spy_awarning.call_args.kwargs["name"] == "mock_name"
        assert isinstance(spy_awarning.call_args.kwargs["exc_info"], RuntimeError)
        assert str(spy_awarning.call_args.kwargs["exc_info"]) == "cleanup boom"

    def test_run_trigger_routes_shared_stream_trigger_through_manager(self, session) -> None:
        """A BaseEventTrigger that opts into a shared stream consumes filter_shared_stream()."""
        from airflow.triggers.base import BaseEventTrigger, TriggerEvent

        class _SharedTrigger(BaseEventTrigger):
            def __init__(self, queue_url: str, region: str | None = None):
                super().__init__()
                self.queue_url = queue_url
                self.region = region

            def serialize(self):
                return (
                    f"{type(self).__module__}.{type(self).__qualname__}",
                    {"queue_url": self.queue_url, "region": self.region},
                )

            def shared_stream_key(self):
                return ("queue", self.queue_url)

            @classmethod
            async def open_shared_stream(cls, kwargs):
                yield {"region": "us"}
                yield {"region": "eu"}
                # Stay alive so the manager can tear us down on unsubscribe.
                await asyncio.Event().wait()

            async def filter_shared_stream(self, shared_stream):
                async for raw in shared_stream:
                    if self.region is None or raw["region"] == self.region:
                        yield TriggerEvent(raw)

            async def run(self):  # pragma: no cover - replaced by filter_shared_stream
                yield TriggerEvent({})

        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": True, "name": "us", "events": 0}
        }
        trigger = _SharedTrigger(queue_url="https://q", region="us")
        trigger.task_instance = MagicMock()
        trigger.task_instance.map_index = -1

        async def _drive():
            run_task = asyncio.create_task(trigger_runner.run_trigger(1, trigger))
            # Wait until the "us" event has been pushed onto the outbound queue,
            # then cancel the trigger so the test can exit deterministically.
            for _ in range(100):
                await asyncio.sleep(0.01)
                if trigger_runner.events:
                    break
            run_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await run_task

        asyncio.run(_drive())

        events = list(trigger_runner.events)
        assert len(events) == 1
        trigger_id, event, _seq = events[0]
        assert trigger_id == 1
        assert event.payload == {"region": "us"}
        # Group is torn down on unsubscribe.
        assert trigger_runner._shared_streams._groups == {}

    @pytest.mark.parametrize("partition_key", [None, "2026-10-16"])
    @pytest.mark.parametrize("commit_fails", [False, True])
    def test_shared_stream_ack_mode_integration(
        self, session, request, jobless_supervisor, partition_key: str | None, commit_fails: bool
    ) -> None:
        """Broker advancement requires successful commit of the event's native partition key."""
        trigger_model = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        session.add(trigger_model)
        session.flush()
        asset = AssetModel("shared-stream-event")
        asset.add_trigger(trigger_model, "shared-stream-watcher")
        session.add(asset)
        session.commit()
        trigger_id, asset_id = trigger_model.id, asset.id
        request.addfinalizer(clear_db_assets)

        advanced: list[str] = []
        advance_called = asyncio.Event()
        event_queued = asyncio.Event()

        class _AckSharedProducer(SharedStreamProducer):
            async def open_stream(self):
                yield {"region": "us"}, "receipt-handle-1"
                # Stay alive so the manager can tear us down on unsubscribe.
                await asyncio.Event().wait()

            async def advance(self, batch):
                advanced.extend(item.broker_payload for item in batch)
                advance_called.set()

        class _AckSharedTrigger(BaseEventTrigger):
            def __init__(self, queue_url: str, region: str | None = None):
                super().__init__()
                self.queue_url = queue_url
                self.region = region

            def serialize(self):
                return (
                    f"{type(self).__module__}.{type(self).__qualname__}",
                    {"queue_url": self.queue_url, "region": self.region},
                )

            def shared_stream_key(self):
                return ("ack-queue", self.queue_url)

            @classmethod
            def create_shared_stream_producer(cls, kwargs):
                return _AckSharedProducer()

            async def filter_shared_stream(self, shared_stream):
                async for raw in shared_stream:
                    if self.region is None or raw["region"] == self.region:
                        if partition_key is None:
                            yield TriggerEvent(raw)
                        else:
                            yield AssetTriggerEvent(raw, partition_key=partition_key)
                        event_queued.set()

            async def run(self):  # pragma: no cover - replaced by filter_shared_stream
                yield TriggerEvent({})

        async def _drive():
            trigger_runner = TriggerRunner()
            trigger_runner.triggers = {
                trigger_id: {
                    "task": MagicMock(spec=asyncio.Task),
                    "is_watcher": True,
                    "name": "us",
                    "events": 0,
                }
            }
            trigger = _AckSharedTrigger(queue_url="https://ack-q", region="us")
            trigger.task_instance = MagicMock()
            trigger.task_instance.map_index = -1

            async def exchange(msg: messages.TriggerStateChanges) -> messages.TriggerStateSync:
                wire = _new_encoder().encode(msg.model_dump())
                decoded = TypeAdapter(ToTriggerSupervisor).validate_python(msgspec.msgpack.decode(wire))
                with mock.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True) as send_msg:
                    jobless_supervisor._handle_request(decoded, log=jobless_supervisor.process_log, req_id=0)
                response = send_msg.call_args.args[1]
                wire = _new_encoder().encode(response.model_dump())
                decoded_response = TypeAdapter(ToTriggerRunner).validate_python(msgspec.msgpack.decode(wire))
                assert isinstance(decoded_response, messages.TriggerStateSync)
                return decoded_response

            run_task = asyncio.create_task(trigger_runner.run_trigger(trigger_id, trigger))
            try:
                await asyncio.wait_for(event_queued.wait(), timeout=2.0)
                assert trigger_runner.events[0].persist_seq is not None
                with mock.patch.object(trigger_runner, "asend", autospec=True, side_effect=exchange):
                    await trigger_runner.sync_state_to_supervisor(finished_ids=[])
                    assert advanced == []
                    if commit_fails:
                        with mock.patch(
                            "sqlalchemy.orm.Session.commit",
                            autospec=True,
                            side_effect=RuntimeError("commit failed"),
                        ):
                            with pytest.raises(RuntimeError, match="commit failed"):
                                jobless_supervisor.handle_events()
                    else:
                        jobless_supervisor.handle_events()

                    asset_event = session.scalar(select(AssetEvent).where(AssetEvent.asset_id == asset_id))
                    if commit_fails:
                        assert asset_event is None
                        assert list(jobless_supervisor.persisted_event_seqs) == []
                    else:
                        assert asset_event is not None
                        assert asset_event.partition_key == partition_key
                        assert asset_event.extra == {"from_trigger": True, "payload": {"region": "us"}}

                    assert advanced == []
                    await trigger_runner.sync_state_to_supervisor(finished_ids=[])
                    if commit_fails:
                        assert advanced == []
                        assert not advance_called.is_set()
                    else:
                        await asyncio.wait_for(advance_called.wait(), timeout=2.0)
            finally:
                run_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await run_task

            assert trigger_runner._shared_streams._groups == {}

        asyncio.run(_drive())
        assert advanced == ([] if commit_fails else ["receipt-handle-1"])

    def test_run_trigger_on_kill_timeout_does_not_block_cleanup(self, session) -> None:
        """A hanging on_kill() is interrupted after the timeout and cleanup still runs."""
        trigger_runner = TriggerRunner()
        trigger_runner.triggers = {
            1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "mock_name", "events": 0}
        }
        mock_trigger = MagicMock(spec=BaseTrigger)
        mock_trigger.run.side_effect = asyncio.CancelledError(_USER_ACTION_CANCEL_MSG)
        mock_trigger.task_instance = MagicMock()
        mock_trigger.task_instance.map_index = -1

        async def hanging_on_kill():
            await asyncio.sleep(9999)

        mock_trigger.on_kill = hanging_on_kill
        mock_trigger.cleanup = AsyncMock()

        with patch("airflow.jobs.triggerer_job_runner._ON_CANCEL_TIMEOUT", 0.01):
            with pytest.raises(asyncio.CancelledError):
                asyncio.run(trigger_runner.run_trigger(1, mock_trigger))

        mock_trigger.cleanup.assert_awaited_once()

    @patch("airflow.jobs.triggerer_job_runner.Trigger._decrypt_kwargs")
    @patch(
        "airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath",
        return_value=DateTimeTrigger,
    )
    @pytest.mark.asyncio
    async def test_update_trigger_with_triggerer_argument_change(
        self, mock_get_trigger_by_classpath, mock_decrypt_kwargs, session, cap_structlog
    ) -> None:
        trigger_runner = TriggerRunner()

        def fn(moment): ...

        mock_decrypt_kwargs.return_value = {"moment": ..., "not_exists_arg": ...}
        mock_get_trigger_by_classpath.return_value = fn

        trigger_runner.to_create.append(
            workloads.RunTrigger.model_construct(id=1, classpath="abc", encrypted_kwargs="fake"),
        )
        await trigger_runner.create_triggers()

        assert "Trigger failed" in cap_structlog.text
        err = cap_structlog[0]["error"]
        assert isinstance(err, TypeError)
        assert "got an unexpected keyword argument 'not_exists_arg'" in str(err)

    @pytest.mark.parametrize(
        "decode_error",
        [
            pytest.param(KeyError("__var"), id="key_error"),
            pytest.param(ImportError("not in allowed_deserialization_classes"), id="import_error"),
        ],
    )
    @patch("airflow.jobs.triggerer_job_runner.Trigger._decrypt_kwargs", autospec=True)
    @patch(
        "airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath",
        return_value=DateTimeTrigger,
    )
    @pytest.mark.asyncio
    async def test_create_triggers_fails_only_trigger_with_undecodable_kwargs(
        self, mock_get_trigger_by_classpath, mock_decrypt_kwargs, decode_error, cap_structlog
    ) -> None:
        moment = timezone.utcnow() + datetime.timedelta(hours=1)

        def decrypt(encrypted_kwargs):
            if encrypted_kwargs == "bad":
                raise decode_error
            return {"moment": moment}

        mock_decrypt_kwargs.side_effect = decrypt

        trigger_runner = TriggerRunner()
        trigger_runner.to_create.extend(
            [
                workloads.RunTrigger.model_construct(id=1, classpath="abc", encrypted_kwargs="bad"),
                workloads.RunTrigger.model_construct(id=2, classpath="abc", encrypted_kwargs="good"),
            ]
        )
        await trigger_runner.create_triggers()

        assert list(trigger_runner.failed_triggers) == [(1, decode_error)]
        assert list(trigger_runner.triggers) == [2]
        assert {"event": "Trigger failed to inflate", "trigger_id": 1, "error": decode_error} in cap_structlog

        trigger_runner.triggers[2]["task"].cancel()
        await trigger_runner.cleanup_finished_triggers()

    @pytest.mark.asyncio
    @patch("airflow.sdk.execution_time.task_runner.SUPERVISOR_COMMS", create=True)
    async def test_invalid_trigger(self, supervisor_builder):
        """Test the behaviour when we try to run an invalid Trigger"""
        workload = workloads.RunTrigger.model_construct(
            id=1, ti=None, classpath="fake.classpath", encrypted_kwargs={}
        )
        trigger_runner = TriggerRunner()
        trigger_runner.comms_decoder = AsyncMock(spec=TriggerCommsDecoder)
        trigger_runner.comms_decoder.asend.return_value = messages.TriggerStateSync(
            to_create=[], to_cancel=set()
        )

        trigger_runner.to_create.append(workload)

        await trigger_runner.create_triggers()
        assert (1, ANY) in trigger_runner.failed_triggers
        ids = await trigger_runner.cleanup_finished_triggers()
        await trigger_runner.sync_state_to_supervisor(ids)

        # Check that we sent the right info in the failure message
        assert trigger_runner.comms_decoder.asend.call_count == 1
        msg = trigger_runner.comms_decoder.asend.mock_calls[0].args[0]
        assert isinstance(msg, messages.TriggerStateChanges)

        assert msg.events is None
        assert msg.failures is not None
        assert len(msg.failures) == 1
        trigger_id, traceback = msg.failures[0]
        assert trigger_id == 1
        assert traceback[-1] == "ModuleNotFoundError: No module named 'fake'\n"

    @pytest.mark.asyncio
    async def test_trigger_kwargs_serialization_cleanup(self, session):
        """
        Test that trigger kwargs are properly cleaned of serialization artifacts
        (__var, __type keys).
        """
        from airflow.serialization.serialized_objects import BaseSerialization

        kw = {"simple": "test", "tuple": (), "dict": {}, "list": []}

        serialized_kwargs = BaseSerialization.serialize(kw)

        trigger_orm = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs=serialized_kwargs)
        session.add(trigger_orm)
        session.commit()

        stored_kwargs = trigger_orm.kwargs
        assert stored_kwargs == kw

        runner = TriggerRunner()
        runner.to_create.append(
            workloads.RunTrigger.model_construct(
                id=trigger_orm.id,
                ti=None,
                classpath=trigger_orm.classpath,
                encrypted_kwargs=trigger_orm.encrypted_kwargs,
            )
        )

        await runner.create_triggers()
        assert trigger_orm.id in runner.triggers
        trigger_instance = runner.triggers[trigger_orm.id]["task"]

        # The test passes if no exceptions were raised during trigger creation
        trigger_instance.cancel()
        await runner.cleanup_finished_triggers()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param("team_a", {"team_name": "team_a"}, id="with_team"),
            pytest.param(None, {}, id="without_team"),
        ],
    )
    @patch("airflow.jobs.triggerer_job_runner.stats.timing", autospec=True)
    @patch("airflow.jobs.triggerer_job_runner.Trigger._decrypt_kwargs", autospec=True)
    @patch(
        "airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath",
        autospec=True,
        return_value=DateTimeTrigger,
    )
    async def test_create_triggers_emits_queue_delay_metric(
        self,
        mock_get_trigger_by_classpath,
        mock_decrypt_kwargs,
        mock_timing,
        triggerer_clock,
        team_name,
        expected_tags,
    ):
        mock_decrypt_kwargs.return_value = {"moment": timezone.utcnow() + datetime.timedelta(hours=1)}

        workload = workloads.RunTrigger.model_construct(
            id=1,
            classpath="abc",
            encrypted_kwargs="fake",
            queued_at=100.0,
        )

        runner = TriggerRunner(clock=triggerer_clock)
        runner.team_name = team_name
        runner.to_create.append(workload)

        triggerer_clock.return_value = 101.5
        await runner.create_triggers()

        mock_timing.assert_any_call(
            "triggerer.trigger_queue_delay",
            1500,
            tags=expected_tags,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param("team_a", {"team_name": "team_a"}, id="with_team"),
            pytest.param(None, {}, id="without_team"),
        ],
    )
    @patch("airflow.jobs.triggerer_job_runner.stats.timing", autospec=True)
    @patch("airflow.jobs.triggerer_job_runner.Trigger._decrypt_kwargs", autospec=True)
    @patch(
        "airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath",
        autospec=True,
        return_value=DateTimeTrigger,
    )
    async def test_create_triggers_emits_creation_duration_metric(
        self,
        mock_get_trigger_by_classpath,
        mock_decrypt_kwargs,
        mock_timing,
        triggerer_clock,
        team_name,
        expected_tags,
    ):
        mock_decrypt_kwargs.return_value = {"moment": timezone.utcnow() + datetime.timedelta(hours=1)}

        workload = workloads.RunTrigger.model_construct(
            id=1,
            classpath="abc",
            encrypted_kwargs="fake",
        )

        runner = TriggerRunner(clock=triggerer_clock)
        triggerer_clock.side_effect = [1.0, 1.5]
        runner.team_name = team_name
        runner.to_create.append(workload)

        await runner.create_triggers()

        mock_timing.assert_called_once()

        metric_name, metric_value = mock_timing.call_args.args

        assert metric_name == "triggerer.batch_trigger_creation_duration"
        assert metric_value == 500
        assert mock_timing.call_args.kwargs == {"tags": expected_tags}

        task = runner.triggers[workload.id]["task"]
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        await runner.cleanup_finished_triggers()

    @pytest.mark.asyncio
    @patch("airflow.jobs.triggerer_job_runner._DRAIN_YIELD_INTERVAL", 0)
    async def test_cleanup_finished_triggers_visits_only_finished_triggers(self):
        runner = TriggerRunner()
        running_ids = set(range(1, 101))
        runner.to_create.extend(_make_sleeping_trigger_workload(trigger_id) for trigger_id in running_ids)
        runner.to_create.append(
            workloads.RunTrigger.model_construct(
                id=101,
                ti=None,
                classpath=f"{SuccessTrigger.__module__}.{SuccessTrigger.__name__}",
                encrypted_kwargs='{"__type":"dict", "__var":{}}',
            )
        )
        await runner.create_triggers()
        try:
            await asyncio.wait([runner.triggers[101]["task"]])

            finished_ids, yields = await _await_counting_yields(runner.cleanup_finished_triggers())

            assert finished_ids == [101]
            assert set(runner.triggers) == running_ids
            assert yields == 1
        finally:
            for details in runner.triggers.values():
                details["task"].cancel()
            await asyncio.gather(*(d["task"] for d in runner.triggers.values()), return_exceptions=True)

    @pytest.mark.asyncio
    @patch("airflow.jobs.triggerer_job_runner._maybe_yield", autospec=True)
    async def test_cleanup_finished_triggers_handles_only_ids_queued_when_it_starts(self, mock_maybe_yield):
        runner = TriggerRunner()
        ids_finishing_during_yield: list[int] = []

        def finish_triggers_during_yield(last_yield: float) -> float:
            runner._finished_trigger_ids.extend(ids_finishing_during_yield)
            ids_finishing_during_yield.clear()
            return last_yield

        mock_maybe_yield.side_effect = finish_triggers_during_yield
        runner.to_create.extend(_make_sleeping_trigger_workload(trigger_id) for trigger_id in (1, 2))
        await runner.create_triggers()
        tasks = [details["task"] for details in runner.triggers.values()]
        for task in tasks:
            task.cancel()
        await asyncio.wait(tasks)
        runner._finished_trigger_ids.remove(2)
        ids_finishing_during_yield.append(2)

        assert await runner.cleanup_finished_triggers() == [1]
        assert set(runner.triggers) == {2}
        assert await runner.cleanup_finished_triggers() == [2]
        assert not runner.triggers

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("interval", "expected_yields"),
        [
            pytest.param(3600, (0, 0, 0), id="interval-not-reached"),
            # Two yield points per created trigger, one per cancelled and one per finished trigger.
            pytest.param(0, (200, 100, 100), id="every-call-yields"),
        ],
    )
    async def test_create_cancel_and_cleanup_yield_by_time_not_per_trigger(
        self, monkeypatch, interval, expected_yields
    ):
        monkeypatch.setattr("airflow.jobs.triggerer_job_runner._DRAIN_YIELD_INTERVAL", interval)
        runner = TriggerRunner()
        trigger_ids = list(range(1, 101))
        runner.to_create.extend(_make_sleeping_trigger_workload(trigger_id) for trigger_id in trigger_ids)
        try:
            _, create_yields = await _await_counting_yields(runner.create_triggers())
            runner.to_cancel.extend(trigger_ids)
            _, cancel_yields = await _await_counting_yields(runner.cancel_triggers())
            await asyncio.wait([details["task"] for details in runner.triggers.values()])
            finished_ids, cleanup_yields = await _await_counting_yields(runner.cleanup_finished_triggers())

            assert sorted(finished_ids) == trigger_ids
        finally:
            for details in runner.triggers.values():
                details["task"].cancel()
            await asyncio.gather(*(d["task"] for d in runner.triggers.values()), return_exceptions=True)

        assert (create_yields, cancel_yields, cleanup_yields) == expected_yields

    @pytest.mark.asyncio
    @patch(
        "airflow.jobs.triggerer_job_runner.TriggerRunner.get_trigger_by_classpath",
        return_value=SerializedKwargsTrigger,
    )
    async def test_trigger_kwargs_cleanup_decodes_stringified_encoding_keys(
        self, mock_get_trigger_by_classpath, session
    ):
        import json

        from airflow.crypto import get_fernet
        from airflow.sdk.serde import serialize

        SerializedKwargsTrigger.constructed.clear()
        trigger_orm = Trigger(
            classpath="tests.unit.jobs.test_triggerer_job.SerializedKwargsTrigger",
            kwargs={},
        )
        legacy_stringified_kwargs = {
            "apply_function_args": {"Encoding.TYPE": "tuple", "Encoding.VAR": []},
            "apply_function_kwargs": {
                "Encoding.TYPE": "dict",
                "Encoding.VAR": {
                    "action_filter": ["create"],
                    "data_filter": {
                        "Encoding.TYPE": "dict",
                        "Encoding.VAR": {"BatchId": None},
                    },
                },
            },
        }
        trigger_orm.encrypted_kwargs = (
            get_fernet().encrypt(json.dumps(serialize(legacy_stringified_kwargs)).encode()).decode()
        )
        session.add(trigger_orm)
        session.commit()

        stored_kwargs = trigger_orm.kwargs
        assert stored_kwargs == {
            "apply_function_args": {"Encoding.TYPE": "tuple", "Encoding.VAR": []},
            "apply_function_kwargs": {
                "Encoding.TYPE": "dict",
                "Encoding.VAR": {
                    "action_filter": ["create"],
                    "data_filter": {
                        "Encoding.TYPE": "dict",
                        "Encoding.VAR": {"BatchId": None},
                    },
                },
            },
        }

        runner = TriggerRunner()
        runner.to_create.append(
            workloads.RunTrigger.model_construct(
                id=trigger_orm.id,
                ti=None,
                classpath=trigger_orm.classpath,
                encrypted_kwargs=trigger_orm.encrypted_kwargs,
            )
        )

        await runner.create_triggers()

        trigger_instance = SerializedKwargsTrigger.constructed[-1]
        assert trigger_instance.apply_function_args == ()
        assert trigger_instance.apply_function_kwargs == {
            "action_filter": ["create"],
            "data_filter": {"BatchId": None},
        }
        runner.triggers[trigger_orm.id]["task"].cancel()
        await runner.cleanup_finished_triggers()

    @pytest.mark.asyncio
    @patch("airflow.sdk.execution_time.task_runner.SUPERVISOR_COMMS", create=True)
    async def test_sync_state_to_supervisor(self, supervisor_builder):
        trigger_runner = TriggerRunner()
        trigger_runner.comms_decoder = AsyncMock(spec=TriggerCommsDecoder)
        trigger_runner.events.append(TriggerEventEntry(1, TriggerEvent(payload={"status": "SUCCESS"}), None))
        trigger_runner.events.append(TriggerEventEntry(2, TriggerEvent(payload={"status": "FAILED"}), None))
        trigger_runner.events.append(
            TriggerEventEntry(3, TriggerEvent(payload={"status": "SUCCESS", "data": object()}), None)
        )

        async def asend_side_effect(msg):
            if msg.events and len(msg.events) == 3:
                raise NotImplementedError("Simulate non-serializable event")
            return messages.TriggerStateSync(to_create=[], to_cancel=set())

        trigger_runner.comms_decoder.asend.side_effect = asend_side_effect

        await trigger_runner.sync_state_to_supervisor(finished_ids=[])

        assert trigger_runner.comms_decoder.asend.call_count == 2

        first_call = trigger_runner.comms_decoder.asend.call_args_list[0].args[0]
        second_call = trigger_runner.comms_decoder.asend.call_args_list[1].args[0]

        assert len(first_call.events) == 3
        assert len(second_call.events) == 2


@pytest.mark.asyncio
@pytest.mark.usefixtures("testing_dag_bundle")
async def test_trigger_create_race_condition_38599(session, supervisor_builder):
    """
    This verifies the resolution of race condition documented in github issue #38599.
    More details in the issue description.

    The race condition may occur in the following scenario:
        1. TaskInstance TI1 defers itself, which creates Trigger T1, which holds a
            reference to TI1.
        2. T1 gets picked up by TriggererJobRunner TJR1 and starts running T1.
        3. TJR1 misses a heartbeat, most likely due to high host load causing delays in
            each TriggererJobRunner._run_trigger_loop loop.
        4. A second TriggererJobRunner TJR2 notices that T1 has missed its heartbeat,
            so it starts the process of picking up any Triggers that TJR1 may have had,
            including T1.
        5. Before TJR2 starts executing T1, TJR1 finishes execution of T1 and cleans it
            up by clearing the trigger_id of TI1.
        6. TJR2 tries to execute T1, but it crashes (with the above error) while trying to
            look up TI1 (because T1 no longer has a TaskInstance linked to it).
    """
    trigger = TimeDeltaTrigger(delta=datetime.timedelta(microseconds=1))
    trigger_orm = Trigger.from_object(trigger)
    session.add(trigger_orm)
    session.flush()

    bundle_name = "testing"
    with DAG(dag_id="test-dag") as dag:
        task = PythonOperator(task_id="dummy-task", python_callable=print)
    dm = DagModel(dag_id="test-dag", bundle_name=bundle_name)
    session.add(dm)

    SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
    dag_run = DagRun(dag.dag_id, run_id="abc", run_type="none", run_after=timezone.utcnow())
    dag_version = DagVersion.get_latest_version(dag.dag_id)
    ti = create_task_instance(
        task,
        run_id=dag_run.run_id,
        state=TaskInstanceState.DEFERRED,
        dag_version_id=dag_version.id,
    )
    ti.trigger_id = trigger_orm.id
    session.add(dag_run)
    session.add(ti)

    job1 = Job()
    job2 = Job()
    session.add(job1)
    session.add(job2)

    session.commit()

    supervisor1 = supervisor_builder(job1)
    supervisor2 = supervisor_builder(job2)

    # Assign and run the trigger on the first TriggererJobRunner
    # Instead of running job_runner1._execute, we will run the individual methods
    # to control the timing of the execution.
    supervisor1.load_triggers()
    assert {t.id for t in supervisor1.creating_triggers} == {trigger_orm.id}
    trigger_orm = session.get(Trigger, trigger_orm.id)
    assert trigger_orm.task_instance is not None, "Pre-condition"

    # In a real execution environment, a missed heartbeat would cause the trigger to be picked up
    # by another TriggererJobRunner.
    # In this test, however, this is not necessary because we are controlling the execution
    # of the TriggererJobRunner.
    # job1.latest_heartbeat = timezone.utcnow() - datetime.timedelta(hours=1)
    # session.commit()

    # This calls Trigger.submit_event, which will unlink the trigger from the task instance

    # Simulate this call: supervisor1._service_subprocess()
    supervisor1.events.append(TriggerEventEntry(trigger_orm.id, TriggerEvent(True), None))
    supervisor1.handle_events()
    trigger_orm = session.get(Trigger, trigger_orm.id)
    # This is the "pre"-condition we need to assert to test the race condition
    assert trigger_orm.task_instance is None

    # Simulate the second TriggererJobRunner picking up the trigger
    # The race condition happens here.
    # AttributeError: 'NoneType' object has no attribute 'dag_id'
    supervisor2.update_triggers({trigger_orm.id})
    assert supervisor2.running_triggers == set()
    # We should have not sent anything to the async runner process
    supervisor2.stdin.write.assert_not_called()


@pytest.mark.execution_timeout(5)
def test_trigger_runner_exception_stops_triggerer():
    """
    Checks that if an exception occurs when creating triggers, that the triggerer
    process stops
    """
    import signal

    job_runner = TriggererJobRunner(Job())

    # Wait 4 seconds for the triggerer to stop
    try:

        def on_timeout(signum, frame):
            # _execute() sets up trigger_runner asynchronously; on a slow runner the
            # timer can fire before the subprocess exists. Re-arm and try again rather
            # than dereferencing a not-yet-started runner.
            runner = job_runner.trigger_runner
            if runner is None:
                signal.setitimer(signal.ITIMER_REAL, 0.1)
                return
            os.kill(runner.pid, signal.SIGKILL)

        signal.signal(signal.SIGALRM, on_timeout)
        signal.setitimer(signal.ITIMER_REAL, 0.1)
        # This either returns cleanly, or the pytest timeout hits.
        assert job_runner._execute() == -9
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


@pytest.mark.asyncio
async def test_trigger_firing():
    """
    Checks that when a trigger fires, it correctly makes it into the
    event queue.
    """
    runner = TriggerRunner()

    runner.to_create.append(
        # Use a trigger that will immediately succeed
        workloads.RunTrigger.model_construct(
            id=1,
            ti=None,
            classpath=f"{SuccessTrigger.__module__}.{SuccessTrigger.__name__}",
            encrypted_kwargs='{"__type":"dict", "__var":{}}',
        ),
    )
    await runner.create_triggers()
    try:
        # Wait for up to 3 seconds for it to fire and appear in the event queue
        for _ in range(30):
            await asyncio.sleep(0.1)
            finished = await runner.cleanup_finished_triggers()
            if runner.events:
                assert list(runner.events) == [(1, TriggerEvent(True), None)]
                assert finished == [1]
                break
            await asyncio.sleep(0.1)
        else:
            pytest.fail("TriggerRunner never sent the trigger event out")
    finally:
        for info in runner.triggers.values():
            info["task"].cancel()


@pytest.mark.asyncio
async def test_trigger_failing():
    """
    Checks that when a trigger fails, it correctly makes it into the
    failure queue.
    """
    runner = TriggerRunner()

    runner.to_create.append(
        # Use a trigger that will immediately fail
        workloads.RunTrigger.model_construct(
            id=1,
            ti=None,
            classpath=f"{FailureTrigger.__module__}.{FailureTrigger.__name__}",
            encrypted_kwargs='{"__type":"dict", "__var":{}}',
        ),
    )
    await runner.create_triggers()
    try:
        # Wait for up to 3 seconds for it to fire and appear in the event queue
        for _ in range(30):
            await asyncio.sleep(0.1)
            await runner.cleanup_finished_triggers()
            if runner.failed_triggers:
                assert len(runner.failed_triggers) == 1
                trigger_id, exc = runner.failed_triggers[0]
                assert trigger_id == 1
                assert isinstance(exc, ValueError)
                assert exc.args[0] == "Deliberate trigger failure"
                break
        else:
            pytest.fail("TriggerRunner never marked the trigger as failed")
    finally:
        for info in runner.triggers.values():
            info["task"].cancel()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("is_asset_watcher", "expected_failure"),
    [pytest.param(False, False, id="deferred_task"), pytest.param(True, True, id="asset_watcher")],
)
async def test_trigger_failure_after_event(is_asset_watcher, expected_failure):
    """A watcher failure after an event is recorded, but a deferred task failure is not."""

    async def fail_after_event():
        raise ValueError("Deliberate trigger failure")

    runner = TriggerRunner()
    task = asyncio.create_task(fail_after_event())
    runner.triggers[1] = {
        "task": task,
        "is_watcher": True,
        "is_asset_watcher": is_asset_watcher,
        "name": "test_trigger",
        "events": 1,
    }
    runner._finished_trigger_ids.append(1)

    await asyncio.sleep(0)
    await runner.cleanup_finished_triggers()

    assert bool(runner.failed_triggers) is expected_failure


def test_failed_trigger(session, dag_maker, supervisor_builder):
    """
    Checks that the triggerer will correctly fail task instances that depend on
    triggers that can't even be loaded.

    This is the Supervisor side of the error reported in TestTriggerRunner::test_invalid_trigger
    """
    # Create a totally invalid trigger
    trigger_orm = Trigger(classpath="fake.classpath", kwargs={})
    session.add(trigger_orm)
    session.flush()

    # Create the test DAG and task
    with dag_maker(dag_id="test_invalid_trigger", session=session):
        EmptyOperator(task_id="dummy1")

    dr = dag_maker.create_dagrun()
    task_instance = dr.task_instances[0]
    # Make a task instance based on that and tie it to the trigger
    task_instance.state = TaskInstanceState.DEFERRED
    task_instance.trigger_id = trigger_orm.id
    session.commit()

    supervisor: TriggerRunnerSupervisor = supervisor_builder()

    supervisor.load_triggers()

    # Make sure it got picked up
    assert {t.id for t in supervisor.creating_triggers} == {trigger_orm.id}, "Pre-condition"
    # Simulate receiving the state update message

    supervisor._handle_request(
        messages.TriggerStateChanges(
            events=None,
            finished=None,
            failures=[
                (
                    trigger_orm.id,
                    [
                        "Traceback (most recent call last):\n",
                        'File "<frozen importlib._bootstrap>", line 1324, in _find_and_load_unlocked\n',
                        "ModuleNotFoundError: No module named 'fake'\n",
                    ],
                )
            ],
        ),
        req_id=1,
        log=MagicMock(),
    )

    # Run the failed trigger handler
    supervisor.handle_failed_triggers()

    # Make sure it marked the task instance as failed (which is actually the
    # scheduled state with a payload to make it fail)
    task_instance.refresh_from_db()
    assert task_instance.state == TaskInstanceState.SCHEDULED
    assert task_instance.next_method == "__fail__"
    assert task_instance.next_kwargs["error"] == "Trigger failure"
    assert task_instance.next_kwargs["traceback"][-1] == "ModuleNotFoundError: No module named 'fake'\n"


def test_failure_from_triggerer_that_lost_the_trigger_leaves_task_deferred(
    session, dag_maker, supervisor_builder
):
    trigger_orm = Trigger(classpath="fake.classpath", kwargs={})
    session.add(trigger_orm)
    session.flush()
    with dag_maker(dag_id="test_reassigned_trigger", session=session):
        EmptyOperator(task_id="dummy1")
    task_instance = dag_maker.create_dagrun().task_instances[0]
    task_instance.state = TaskInstanceState.DEFERRED
    task_instance.trigger_id = trigger_orm.id
    session.commit()
    supervisor = supervisor_builder()
    supervisor.load_triggers()
    other_triggerer = Job()
    session.add(other_triggerer)
    session.flush()
    session.execute(
        update(Trigger).where(Trigger.id == trigger_orm.id).values(triggerer_id=other_triggerer.id)
    )
    session.commit()
    supervisor.failed_triggers.append((trigger_orm.id, ["ModuleNotFoundError: No module named 'fake'\n"]))

    supervisor.handle_failed_triggers()

    task_instance.refresh_from_db()
    assert task_instance.state == TaskInstanceState.DEFERRED
    assert task_instance.trigger_id == trigger_orm.id


class CustomTrigger(BaseTrigger):
    """Custom Trigger that will access one Variable and one Connection."""

    def __init__(self, dag_id, run_id, task_id, map_index):
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id
        self.map_index = map_index

    async def run(self, **args) -> AsyncIterator[TriggerEvent]:
        import attrs

        from airflow.sdk import Variable
        from airflow.sdk.execution_time.xcom import XCom

        # Use sdk masker in dag processor and triggerer because those use the task sdk machinery
        from airflow.sdk.log import mask_secret

        conn = await sync_to_async(BaseHook.get_connection)("test_connection")
        self.log.info("Loaded conn %s", conn.conn_id)

        get_variable_value = await sync_to_async(Variable.get)("test_get_variable")
        await sync_to_async(mask_secret)(get_variable_value)
        self.log.info("Loaded variable %s", get_variable_value)

        get_xcom_value = await sync_to_async(XCom.get_one)(
            key="test_get_xcom",
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_id=self.task_id,
            map_index=self.map_index,
        )
        self.log.info("Loaded XCom %s", get_xcom_value)

        set_variable_key = "test_set_variable"
        set_variable_value = "set_value"
        await sync_to_async(Variable.set)(key=set_variable_key, value=set_variable_value)
        self.log.info("Set variable with key %s and value %s", set_variable_key, set_variable_value)

        set_xcom_key = "test_set_xcom"
        set_xcom_value = "set_xcom"
        await sync_to_async(XCom.set)(
            key=set_xcom_key,
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_id=self.task_id,
            map_index=self.map_index,
            value=set_xcom_value,
        )
        self.log.info("Set xcom with key %s and value %s", set_xcom_key, set_xcom_value)

        delete_variable_key = "test_delete_variable"
        await sync_to_async(Variable.delete)(delete_variable_key)
        self.log.info("Deleted variable with key %s", delete_variable_key)

        delete_xcom_key = "test_delete_xcom"
        await sync_to_async(XCom.delete)(
            key=delete_xcom_key,
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_id=self.task_id,
            map_index=self.map_index,
        )
        self.log.info("Delete xcom with key %s", delete_xcom_key)

        yield TriggerEvent(
            {
                "connection": attrs.asdict(conn),
                "variable": {
                    "get_variable": get_variable_value,
                    "set_variable": set_variable_value,
                    "delete_variable": delete_variable_key,
                },
                "xcom": {
                    "get_xcom": get_xcom_value,
                    "set_xcom": set_xcom_value,
                    "delete_xcom": delete_xcom_key,
                },
            }
        )

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {
                "dag_id": self.dag_id,
                "run_id": self.run_id,
                "task_id": self.task_id,
                "map_index": self.map_index,
            },
        )


class DummyTriggerRunnerSupervisor(TriggerRunnerSupervisor):
    """
    Make sure that the Supervisor stops after handling the events and do not keep running forever so the
    test can continue.
    """

    def handle_events(self):
        self.stop = bool(self.events)
        super().handle_events()


def run_dummy_supervisor_until_events_handled(job: Job) -> None:
    supervisor = DummyTriggerRunnerSupervisor.start(job=job, capacity=1, logger=None)
    try:
        supervisor.run()
    finally:
        # run() returns once the events are handled, but the forked runner keeps running. A leaked runner
        # holds the multiprocessing resource tracker's pipe open, and on Python 3.12.16 pytest then hangs
        # at exit: ResourceTracker.__del__ waits for the tracker process, which never sees EOF.
        supervisor.kill(force=True)


@pytest.mark.asyncio
@pytest.mark.execution_timeout(20)
@mock.patch("airflow.jobs.triggerer_job_runner.InProcessExecutionAPI", autospec=True)
async def test_trigger_can_call_variables_connections_and_xcoms_methods(
    mock_in_process_api, session, dag_maker, in_process_execution_api
):
    """Checks that the trigger will successfully call Variables, Connections and XComs methods."""
    mock_in_process_api.return_value = in_process_execution_api
    # Create the test DAG and task
    with dag_maker(dag_id="trigger_accessing_variable_connection_and_xcom", session=session):
        EmptyOperator(task_id="dummy1")
    dr = dag_maker.create_dagrun()
    task_instance = dr.task_instances[0]
    # Make a task instance based on that and tie it to the trigger
    task_instance.state = TaskInstanceState.DEFERRED

    # Create a Trigger
    trigger = CustomTrigger(dag_id=dr.dag_id, run_id=dr.run_id, task_id=task_instance.task_id, map_index=-1)
    trigger_orm = Trigger(
        classpath=trigger.serialize()[0],
        kwargs={"dag_id": dr.dag_id, "run_id": dr.run_id, "task_id": task_instance.task_id, "map_index": -1},
    )
    session.add(trigger_orm)
    session.flush()
    task_instance.trigger_id = trigger_orm.id

    # Create the appropriate Connection, Variable and XCom
    connection = Connection(
        conn_id="test_connection",
        conn_type="http",
        schema="https",
        login="user",
        password="pass",
        extra={"key": "value"},
        port=443,
        host="example.com",
    )
    get_variable = Variable(key="test_get_variable", val="some_variable_value")
    delete_variable = Variable(key="test_delete_variable", val="delete_value")

    session.add(connection)
    session.add(get_variable)
    session.add(delete_variable)

    XComModel.set(
        key="test_get_xcom",
        value="some_xcom_value",
        task_id=task_instance.task_id,
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        map_index=-1,
        session=session,
    )

    XComModel.set(
        key="test_delete_xcom",
        value="some_xcom_value",
        task_id=task_instance.task_id,
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        map_index=-1,
        session=session,
    )

    job = Job()
    session.add(job)
    session.commit()

    _configure_in_process_auth(in_process_execution_api.app, triggerer_id=job.id)
    run_dummy_supervisor_until_events_handled(job)

    task_instance.refresh_from_db()
    assert task_instance.state == TaskInstanceState.SCHEDULED
    assert task_instance.next_method != "__fail__"
    expected_event = {
        "event": {
            "connection": {
                "conn_id": "test_connection",
                "conn_type": "http",
                "description": None,
                "host": "example.com",
                "schema": "https",
                "login": "user",
                "password": "pass",
                "port": 443,
                "extra": '{"key": "value"}',
            },
            "variable": {
                "get_variable": "some_variable_value",
                "set_variable": "set_value",
                "delete_variable": "test_delete_variable",
            },
            "xcom": {
                "get_xcom": '"some_xcom_value"',
                "set_xcom": "set_xcom",
                "delete_xcom": "test_delete_xcom",
            },
        }
    }
    assert task_instance.next_kwargs == expected_event
    session.expire_all()
    assert XComModelV2.get_for_attempt(task_instance.id, "test_set_xcom", session=session).value == "set_xcom"
    assert XComModelV2.get_for_attempt(task_instance.id, "test_delete_xcom", session=session) is None


class CustomTriggerDagRun(BaseTrigger):
    def __init__(self, trigger_dag_id, run_ids, states, logical_dates):
        self.trigger_dag_id = trigger_dag_id
        self.run_ids = run_ids
        self.states = states
        self.logical_dates = logical_dates

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {
                "trigger_dag_id": self.trigger_dag_id,
                "run_ids": self.run_ids,
                "states": self.states,
                "logical_dates": self.logical_dates,
            },
        )

    async def run(self, **args) -> AsyncIterator[TriggerEvent]:
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        dag_run_states_count = await sync_to_async(RuntimeTaskInstance.get_dr_count)(
            dag_id=self.trigger_dag_id,
            run_ids=self.run_ids,
            states=self.states,
            logical_dates=self.logical_dates,
        )
        dag_run_state = await sync_to_async(RuntimeTaskInstance.get_dagrun_state)(
            dag_id=self.trigger_dag_id,
            run_id=self.run_ids[0],
        )
        yield TriggerEvent({"count": dag_run_states_count, "dag_run_state": dag_run_state})


@pytest.mark.asyncio
@pytest.mark.execution_timeout(20)
async def test_trigger_can_fetch_trigger_dag_run_count_and_state_in_deferrable(session, dag_maker):
    """Checks that the trigger will successfully fetch the count of trigger DAG runs."""
    # Create the test DAG and task
    with dag_maker(dag_id="trigger_can_fetch_trigger_dag_run_count_and_state_in_deferrable", session=session):
        EmptyOperator(task_id="dummy1")
    dr = dag_maker.create_dagrun()
    task_instance = dr.task_instances[0]
    task_instance.state = TaskInstanceState.DEFERRED

    # Use the same dag run with states deferred to fetch the count
    trigger = CustomTriggerDagRun(
        trigger_dag_id=dr.dag_id, run_ids=[dr.run_id], states=[dr.state], logical_dates=[dr.logical_date]
    )
    trigger_orm = Trigger(
        classpath=trigger.serialize()[0],
        kwargs={
            "trigger_dag_id": dr.dag_id,
            "run_ids": [dr.run_id],
            "states": [dr.state],
            "logical_dates": [dr.logical_date],
        },
    )

    session.add(trigger_orm)
    session.commit()
    task_instance.trigger_id = trigger_orm.id

    job = Job()
    session.add(job)
    session.commit()

    run_dummy_supervisor_until_events_handled(job)

    task_instance.refresh_from_db()
    assert task_instance.state == TaskInstanceState.SCHEDULED
    assert task_instance.next_method != "__fail__"
    assert task_instance.next_kwargs == {"event": {"count": 1, "dag_run_state": "running"}}


class CustomTriggerWorkflowStateTrigger(BaseTrigger):
    """Custom Trigger to check the triggerer can access the get_ti_count and get_dr_count."""

    def __init__(self, external_dag_id, execution_dates, external_task_ids, allowed_states, run_ids):
        self.external_dag_id = external_dag_id
        self.execution_dates = execution_dates
        self.external_task_ids = external_task_ids
        self.allowed_states = allowed_states
        self.run_ids = run_ids

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {
                "external_dag_id": self.external_dag_id,
                "execution_dates": self.execution_dates,
                "external_task_ids": self.external_task_ids,
                "allowed_states": self.allowed_states,
                "run_ids": self.run_ids,
            },
        )

    async def run(self, **args) -> AsyncIterator[TriggerEvent]:
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        ti_count = await sync_to_async(RuntimeTaskInstance.get_ti_count)(
            dag_id=self.external_dag_id,
            task_ids=self.external_task_ids,
            task_group_id=None,
            run_ids=self.run_ids,
            logical_dates=self.execution_dates,
            states=self.allowed_states,
        )
        dr_count = await sync_to_async(RuntimeTaskInstance.get_dr_count)(
            dag_id=self.external_dag_id,
            run_ids=self.run_ids,
            logical_dates=self.execution_dates,
            states=["running"],
        )
        task_states = await sync_to_async(RuntimeTaskInstance.get_task_states)(
            dag_id=self.external_dag_id,
            task_ids=self.external_task_ids,
            run_ids=self.run_ids,
            task_group_id=None,
            logical_dates=self.execution_dates,
        )
        yield TriggerEvent({"ti_count": ti_count, "dr_count": dr_count, "task_states": task_states})


@pytest.mark.asyncio
@pytest.mark.execution_timeout(20)
async def test_trigger_can_fetch_dag_run_count_ti_count_in_deferrable(session, dag_maker):
    """Checks that the trigger will successfully fetch the count of DAG runs, Task count and task states."""
    # Create the test DAG and task
    with dag_maker(dag_id="parent_dag", session=session):
        EmptyOperator(task_id="parent_task")
    parent_dag_run = dag_maker.create_dagrun()
    parent_task = parent_dag_run.task_instances[0]
    parent_task.state = TaskInstanceState.SUCCESS

    with dag_maker(dag_id="trigger_can_fetch_dag_run_count_ti_count_in_deferrable", session=session):
        EmptyOperator(task_id="dummy1")
    dr = dag_maker.create_dagrun()
    task_instance = dr.task_instances[0]
    task_instance.state = TaskInstanceState.DEFERRED

    # Use the same dag run with states deferred to fetch the count
    trigger = CustomTriggerWorkflowStateTrigger(
        external_dag_id=parent_task.dag_id,
        execution_dates=[parent_task.logical_date],
        external_task_ids=[parent_task.task_id],
        allowed_states=[State.SUCCESS],
        run_ids=[parent_task.run_id],
    )
    trigger_orm = Trigger(
        classpath=trigger.serialize()[0],
        kwargs={
            "external_dag_id": parent_dag_run.dag_id,
            "execution_dates": [parent_dag_run.logical_date],
            "external_task_ids": [parent_task.task_id],
            "allowed_states": [State.SUCCESS],
            "run_ids": [parent_dag_run.run_id],
        },
    )
    session.add(trigger_orm)
    session.commit()
    task_instance.trigger_id = trigger_orm.id

    job = Job()
    session.add(job)
    session.commit()

    run_dummy_supervisor_until_events_handled(job)

    parent_task.refresh_from_db()
    task_instance.refresh_from_db()
    assert task_instance.state == TaskInstanceState.SCHEDULED
    assert task_instance.next_method != "__fail__"
    assert task_instance.next_kwargs == {
        "event": {"ti_count": 1, "dr_count": 1, "task_states": {"test": {"parent_task": "success"}}}
    }


def test_update_triggers_prevents_duplicate_creation_queue_entries(session, supervisor_builder):
    """
    Test that update_triggers prevents adding triggers to the creation queue
    if they are already queued for creation.
    """
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    dag_model, run, trigger_orm, task_instance = create_trigger_in_db(session, trigger)

    supervisor = supervisor_builder()

    # First call to update_triggers should add the trigger to creating_triggers
    supervisor.update_triggers({trigger_orm.id})
    assert len(supervisor.creating_triggers) == 1
    assert supervisor.creating_triggers[0].id == trigger_orm.id

    # Second call to update_triggers with the same trigger_id should not add it again
    supervisor.update_triggers({trigger_orm.id})
    assert len(supervisor.creating_triggers) == 1
    assert supervisor.creating_triggers[0].id == trigger_orm.id

    # Verify that the trigger is not in running_triggers yet (it's still queued)
    assert trigger_orm.id not in supervisor.running_triggers

    # Verify that the trigger is not in any other tracking sets
    assert trigger_orm.id not in supervisor.cancelling_triggers
    assert not any(trigger_id == trigger_orm.id for trigger_id, _ in supervisor.events)
    assert not any(trigger_id == trigger_orm.id for trigger_id, _ in supervisor.failed_triggers)


def test_supervisor_clock_defaults_to_monotonic(jobless_supervisor):
    assert jobless_supervisor.clock is time.monotonic


def test_runner_clock_is_per_instance(triggerer_clock):
    runner = TriggerRunner(clock=triggerer_clock)
    other = TriggerRunner()

    assert runner.clock is triggerer_clock
    assert other.clock is time.monotonic


def test_update_triggers_delegates_workload_creation(supervisor_builder, mocker, triggerer_clock):
    supervisor = supervisor_builder()
    supervisor.running_triggers = {1, 3}
    workload = workloads.RunTrigger(id=2, classpath="some.trigger", encrypted_kwargs="", ti=None)
    supervisor.clock = triggerer_clock
    triggerer_clock.return_value = 100.0
    build_trigger_workloads = mocker.patch.object(
        TriggerRunnerSupervisor, "build_trigger_workloads", autospec=True, return_value=[workload]
    )

    supervisor.update_triggers({2, 3})

    build_trigger_workloads.assert_called_once_with(supervisor, {2})
    assert list(supervisor.creating_triggers) == [workload]
    assert workload.queued_at == 100.0
    triggerer_clock.assert_called_once_with()
    assert supervisor.cancelling_triggers == {1}


def test_update_triggers_uses_fetch_hooks(session, supervisor_builder, mocker):
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    _, _, trigger_orm, _ = create_trigger_in_db(session, trigger)

    supervisor = supervisor_builder()
    fetch_trigger_details_calls = []
    fetch_non_task_trigger_ids_calls = []
    original_fetch_trigger_details = TriggerRunnerSupervisor.fetch_trigger_details
    original_fetch_non_task_trigger_ids = TriggerRunnerSupervisor.fetch_non_task_trigger_ids

    def fetch_trigger_details(self, trigger_ids, *, session):
        fetch_trigger_details_calls.append((trigger_ids, session))
        return original_fetch_trigger_details(self, trigger_ids, session=session)

    def fetch_non_task_trigger_ids(self, *, session):
        fetch_non_task_trigger_ids_calls.append(session)
        return original_fetch_non_task_trigger_ids(self, session=session)

    mocker.patch.object(
        TriggerRunnerSupervisor, "fetch_trigger_details", autospec=True, side_effect=fetch_trigger_details
    )
    mocker.patch.object(
        TriggerRunnerSupervisor,
        "fetch_non_task_trigger_ids",
        autospec=True,
        side_effect=fetch_non_task_trigger_ids,
    )

    supervisor.update_triggers({trigger_orm.id})

    assert len(fetch_trigger_details_calls) == 1
    assert len(fetch_non_task_trigger_ids_calls) == 1
    assert fetch_trigger_details_calls == [({trigger_orm.id}, fetch_non_task_trigger_ids_calls[0])]
    assert len(supervisor.creating_triggers) == 1
    assert supervisor.creating_triggers[0].id == trigger_orm.id

    supervisor.update_triggers({trigger_orm.id})

    assert len(supervisor.creating_triggers) == 1
    assert supervisor.creating_triggers[0].id == trigger_orm.id


def test_update_triggers_prevents_duplicate_creation_queue_entries_with_multiple_triggers(
    session, supervisor_builder, dag_maker
):
    """
    Test that update_triggers prevents adding multiple triggers to the creation queue
    if they are already queued for creation.
    """
    trigger1 = TimeDeltaTrigger(datetime.timedelta(days=7))
    trigger2 = TimeDeltaTrigger(datetime.timedelta(days=14))

    dag_model1, run1, trigger_orm1, task_instance1 = create_trigger_in_db(session, trigger1)

    with dag_maker("test_dag_2"):
        EmptyOperator(task_id="test_ti_2")

    run2 = dag_maker.create_dagrun()
    trigger_orm2 = Trigger.from_object(trigger2)
    ti2 = run2.task_instances[0]
    session.add(trigger_orm2)
    session.flush()
    ti2.trigger_id = trigger_orm2.id
    session.merge(ti2)
    session.flush()
    # Create a supervisor
    supervisor = supervisor_builder()

    # First call to update_triggers should add both triggers to creating_triggers
    supervisor.update_triggers({trigger_orm1.id, trigger_orm2.id})
    assert len(supervisor.creating_triggers) == 2
    trigger_ids = {trigger.id for trigger in supervisor.creating_triggers}
    assert trigger_orm1.id in trigger_ids
    assert trigger_orm2.id in trigger_ids

    # Second call to update_triggers with the same trigger_ids should not add them again
    supervisor.update_triggers({trigger_orm1.id, trigger_orm2.id})
    assert len(supervisor.creating_triggers) == 2
    trigger_ids = {trigger.id for trigger in supervisor.creating_triggers}
    assert trigger_orm1.id in trigger_ids
    assert trigger_orm2.id in trigger_ids

    # Third call with just one trigger should not add duplicates
    supervisor.update_triggers({trigger_orm1.id})
    assert len(supervisor.creating_triggers) == 2
    trigger_ids = {trigger.id for trigger in supervisor.creating_triggers}
    assert trigger_orm1.id in trigger_ids
    assert trigger_orm2.id in trigger_ids


def test_update_triggers_skips_when_ti_has_no_dag_version(session, supervisor_builder, dag_maker):
    """
    Ensure supervisor skips creating a trigger when the linked TaskInstance has no dag_version_id.
    """
    with dag_maker(dag_id="test_no_dag_version"):
        EmptyOperator(task_id="t1")
    dr = dag_maker.create_dagrun()
    ti = dr.task_instances[0]

    # Create a Trigger and link it to the TaskInstance
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    trigger_orm = Trigger.from_object(trigger)
    session.add(trigger_orm)
    session.flush()

    ti.trigger_id = trigger_orm.id
    # Explicitly remove dag_version_id
    ti.dag_version_id = None
    session.merge(ti)
    session.commit()

    supervisor = supervisor_builder()

    # Attempt to enqueue creation of this trigger
    supervisor.update_triggers({trigger_orm.id})

    # Assert that nothing was queued for creation and no subprocess writes happened
    assert len(supervisor.creating_triggers) == 0
    assert trigger_orm.id not in supervisor.running_triggers
    supervisor.stdin.write.assert_not_called()


def _alive_triggerer_job(session) -> Job:
    other_job = Job(job_type="TriggererJob")
    other_job.latest_heartbeat = timezone.utcnow()
    session.add(other_job)
    session.flush()
    return other_job


def test_load_triggers_releases_reassigned_trigger_without_user_action_cancel(session, supervisor_builder):
    """
    A trigger whose row moved to another triggerer must be dropped locally, not queued
    as a user-action cancel (which would fire ``on_kill()`` and cancel remote work the new
    owner is still polling).
    """
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    _, _, trigger_orm, _ = create_trigger_in_db(session, trigger)
    supervisor = supervisor_builder()
    supervisor.running_triggers = {trigger_orm.id}

    # Our heartbeat lapsed and another (alive) triggerer took the trigger over.
    other_job = _alive_triggerer_job(session)
    session.execute(update(Trigger).where(Trigger.id == trigger_orm.id).values(triggerer_id=other_job.id))
    session.flush()

    supervisor.load_triggers()

    assert supervisor.cancelling_triggers == set()
    assert supervisor.releasing_triggers == {trigger_orm.id}


def test_load_triggers_cancels_deleted_trigger_as_user_action(session, supervisor_builder):
    """A trigger whose row is gone (task left the deferred state) takes the user-action path."""
    trigger = TimeDeltaTrigger(datetime.timedelta(days=7))
    _, _, trigger_orm, task_instance = create_trigger_in_db(session, trigger)
    supervisor = supervisor_builder()
    supervisor.running_triggers = {trigger_orm.id}

    session.execute(
        update(TaskInstance)
        .where(TaskInstance.id == task_instance.id)
        .values(trigger_id=None, state="scheduled")
    )
    session.execute(delete(Trigger).where(Trigger.id == trigger_orm.id))
    session.flush()

    supervisor.load_triggers()

    assert supervisor.cancelling_triggers == {trigger_orm.id}
    assert supervisor.releasing_triggers == set()


def test_update_triggers_splits_cancel_set_by_row_existence(supervisor_builder, mocker):
    supervisor = supervisor_builder()
    supervisor.running_triggers = {1, 2, 3}
    fetch_assignments = mocker.patch.object(
        TriggerRunnerSupervisor, "fetch_trigger_assignments", autospec=True, return_value={2: 99}
    )

    supervisor.update_triggers({3})

    fetch_assignments.assert_called_once_with(supervisor, {1, 2})
    assert supervisor.releasing_triggers == {2}
    assert supervisor.cancelling_triggers == {1}

    # Already-classified triggers are not re-queried on the next loop.
    supervisor.update_triggers({3})
    fetch_assignments.assert_called_once()


def test_update_triggers_distinguishes_pause_from_reassignment_log(supervisor_builder, mocker, cap_structlog):
    supervisor = supervisor_builder()
    supervisor.running_triggers = {1, 2, 3, 4}
    mocker.patch.object(
        TriggerRunnerSupervisor,
        "fetch_trigger_assignments",
        autospec=True,
        return_value={2: 99, 3: None},
    )

    supervisor.update_triggers({4})

    assert supervisor.releasing_triggers == {2}
    assert supervisor.pausing_triggers == {3}
    assert supervisor.cancelling_triggers == {1}
    assert {
        "event": "Triggers were reassigned to another triggerer, releasing them without on_kill",
        "new_owners": {2: 99},
    } in cap_structlog
    assert {
        "event": "Triggers were paused or unassigned, dropping them without on_kill",
        "triggers": [3],
    } in cap_structlog


def test_state_sync_sends_released_triggers_separately_from_cancels(supervisor_builder, mocker):
    supervisor = supervisor_builder()
    send_msg = mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
    log = MagicMock(spec=FilteringBoundLogger)
    supervisor.running_triggers = {1, 2, 3}
    supervisor.cancelling_triggers = {1}
    supervisor.releasing_triggers = {2}
    supervisor.pausing_triggers = {3}

    supervisor._handle_request(messages.TriggerStateChanges(), log=log, req_id=1)

    resp = send_msg.call_args.args[1]
    assert isinstance(resp, messages.TriggerStateSync)
    assert resp.to_cancel == {1}
    assert resp.to_release == {2}
    assert resp.to_pause == {3}

    # The runner reporting them finished clears all tracking sets.
    supervisor._handle_request(messages.TriggerStateChanges(finished=[1, 2, 3]), log=log, req_id=2)
    assert supervisor.cancelling_triggers == set()
    assert supervisor.releasing_triggers == set()
    assert supervisor.pausing_triggers == set()
    assert supervisor.running_triggers == set()


class TestTriggererJobRunner:
    @patch("airflow.jobs.triggerer_job_runner.stats.initialize")
    @patch.object(TriggerRunnerSupervisor, "start")
    def test_stats_initialize_called_on_execute(self, mock_supervisor_start, stats_init_mock, session):
        """Test that stats.initialize() is called when TriggererJobRunner._execute() is executed."""
        # Setup mock supervisor to immediately stop
        mock_supervisor = MagicMock()
        mock_supervisor.stop = False
        mock_supervisor._exit_code = None
        mock_supervisor.is_alive.return_value = True
        mock_supervisor.run.side_effect = lambda: setattr(mock_supervisor, "stop", True)
        mock_supervisor_start.return_value = mock_supervisor

        job = Job()
        session.add(job)
        session.flush()

        job_runner = TriggererJobRunner(job)
        job_runner.trigger_runner = mock_supervisor
        mock_supervisor.stop = True  # Stop immediately

        # We don't need to run the full _execute, just verify stats.initialize is called
        # before TriggerRunnerSupervisor.start
        with patch.object(job_runner, "register_signals"):
            # We expect this to fail since we're mocking
            with contextlib.suppress(Exception):
                job_runner._execute()

        # Verify stats.initialize was called with the expected configuration parameters
        stats_init_mock.assert_called_once()
        call_kwargs = stats_init_mock.call_args.kwargs
        assert "factory" in call_kwargs

    @patch.object(TriggerRunnerSupervisor, "start")
    def test_execute_sets_server_process_context(self, mock_supervisor_start, session, monkeypatch):
        """_execute marks triggerer as server context for secrets backend detection."""
        captured_context = {}

        def capture_env(*args, **kwargs):
            captured_context["value"] = os.environ.get("_AIRFLOW_PROCESS_CONTEXT")
            mock_supervisor = MagicMock(spec=TriggerRunnerSupervisor)
            mock_supervisor._exit_code = 0
            return mock_supervisor

        mock_supervisor_start.side_effect = capture_env

        job = Job()
        session.add(job)
        session.flush()

        monkeypatch.delenv("_AIRFLOW_PROCESS_CONTEXT", raising=False)
        job_runner = TriggererJobRunner(job)

        with (
            patch.object(job_runner, "register_signals"),
            patch("airflow.jobs.triggerer_job_runner.stats.initialize"),
        ):
            job_runner._execute()

        assert captured_context["value"] == "server"
        # Verify env var is restored after _execute() returns.
        assert os.environ.get("_AIRFLOW_PROCESS_CONTEXT") is None

    def test_trigger_runner_sets_client_process_context(self, monkeypatch):
        """TriggerRunner.run() marks subprocess as client context to prevent inheriting server privileges."""
        captured_context = {}

        async def capture_env(*args, **kwargs):
            captured_context["value"] = os.environ.get("_AIRFLOW_PROCESS_CONTEXT")

        monkeypatch.delenv("_AIRFLOW_PROCESS_CONTEXT", raising=False)
        runner = TriggerRunner()
        with (
            patch.object(runner, "arun", side_effect=capture_env),
            patch("signal.signal"),
        ):
            runner.run()

        assert captured_context["value"] == "client"
        # Verify env var is restored after run() returns.
        assert os.environ.get("_AIRFLOW_PROCESS_CONTEXT") is None


class TestTriggererMessageTypes:
    def test_message_types_in_triggerer(self):
        """
        Test that ToSupervisor is a superset of ToTriggerSupervisor and ToTask is a superset of ToTriggerRunner.

        This test ensures that when new message types are added to ToSupervisor or ToTask,
        they are also properly handled in ToTriggerSupervisor and ToTriggerSupervisor.
        """

        def get_type_names(union_type):
            union_args = typing.get_args(union_type.__args__[0])
            return {arg.__name__ for arg in union_args}

        supervisor_types = get_type_names(ToSupervisor)
        task_types = get_type_names(ToTask)

        trigger_supervisor_types = get_type_names(ToTriggerSupervisor)
        trigger_runner_types = get_type_names(ToTriggerRunner)

        in_supervisor_but_not_in_trigger_supervisor = {
            "AwaitInputTask",
            "DeferTask",
            "GetAssetByName",
            "GetAssetByUri",
            "GetAssetsByAlias",
            "GetAssetEventByAsset",
            "GetAssetEventByAssetAlias",
            "GetDagRun",
            "GetPrevSuccessfulDagRun",
            "GetPreviousDagRun",
            "GetTaskBreadcrumbs",
            "GetTaskRescheduleStartDate",
            "GetXComCount",
            "GetXComSequenceItem",
            "GetXComSequenceSlice",
            "RescheduleTask",
            "RetryTask",
            "SetRenderedFields",
            "SkipDownstreamTasks",
            "SucceedTask",
            "ValidateInletsAndOutlets",
            "TaskState",
            "TriggerDagRun",
            "ResendLoggingFD",
            "CreateHITLDetailPayload",
            "SetRenderedMapIndex",
            "SetExecutionTimeout",
            "GetDag",
            # AIP-103 task store — triggerer has no task execution context.
            "GetTaskStateStore",
            "SetTaskStateStore",
            "DeleteTaskStateStore",
            "ClearTaskStateStore",
            "UpdateDagRunNote",
            # A language SDK runtime asks its supervisor's Python sidecar to resolve a mapped task.
            "ResolveArgBindings",
            # A language SDK runtime asks its supervisor to evaluate a retry policy, and the supervisor
            # runs it in the Python sidecar.
            "EvaluateRetryPolicy",
        }

        in_task_but_not_in_trigger_runner = {
            "ArgBindingsFailed",
            "ArgBindingsResult",
            "RetryDecisionResult",
            "AssetResult",
            "AssetsByAliasResult",
            "AssetEventsResult",
            "DagRunResult",
            "SentFDs",
            "StartupDetails",
            "TaskBreadcrumbsResult",
            "TaskRescheduleStartDate",
            "InactiveAssetsResult",
            "CreateHITLDetailPayload",
            "PrevSuccessfulDagRunResult",
            "XComCountResponse",
            "XComSequenceIndexResult",
            "PreviousDagRunResult",
            "PreviousTIResult",
            "HITLDetailRequestResult",
            "DagResult",
            # AIP-103 task store result — worker-only response to the above messages.
            "TaskStateStoreResult",
        }

        supervisor_diff = (
            supervisor_types - trigger_supervisor_types - in_supervisor_but_not_in_trigger_supervisor
        )
        task_diff = task_types - trigger_runner_types - in_task_but_not_in_trigger_runner

        assert not supervisor_diff, (
            f"New message types in ToSupervisor not handled in ToTriggerSupervisor: "
            f"{len(supervisor_diff)} types found:\n"
            + "\n".join(f"  - {t}" for t in sorted(supervisor_diff))
            + "\n\nEither handle these types in ToTriggerSupervisor or update in_supervisor_but_not_in_trigger_supervisor list."
        )

        assert not task_diff, (
            f"New message types in ToTask not handled in ToTriggerRunner: "
            f"{len(task_diff)} types found:\n"
            + "\n".join(f"  - {t}" for t in sorted(task_diff))
            + "\n\nEither handle these types in ToTriggerRunner or update in_task_but_not_in_trigger_runner list."
        )

    def test_trigger_runner_decodes_a_mapped_xcom_read(self):
        """GetXCom on a mapped task is answered with a slice result, which a trigger must decode."""
        wire = _new_encoder().encode(XComSequenceSliceResult(root=[1, 2]).model_dump())
        decoded = TypeAdapter(ToTriggerRunner).validate_python(msgspec.msgpack.decode(wire))
        assert decoded == XComSequenceSliceResult(root=[1, 2])


def _make_ti_dto(task_id="my_task", map_index=-1, context_carrier=None):
    return TaskInstanceDTO(
        id=uuid.uuid4(),
        dag_version_id=uuid.uuid4(),
        task_id=task_id,
        dag_id="test_dag",
        run_id="test_run",
        try_number=1,
        map_index=map_index,
        pool_slots=1,
        queue="default",
        priority_weight=1,
        context_carrier=context_carrier,
    )


class TestMakeTriggerSpan:
    """Tests for the _make_trigger_span helper in the triggerer job runner."""

    @pytest.fixture(autouse=True)
    def sdk_tracer_provider(self):
        self.exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        test_tracer = provider.get_tracer("test")
        with mock.patch("airflow.jobs.triggerer_job_runner.tracer", test_tracer):
            yield

    def test_make_trigger_span_name_with_task_instance(self):
        ti = _make_ti_dto(task_id="sensor_task", map_index=-1)
        with _make_trigger_span(ti=ti, trigger_id=1, name="MySensor"):
            pass
        assert self.exporter.get_finished_spans()[0].name == "trigger.sensor_task"

    def test_make_trigger_span_name_with_mapped_task(self):
        ti = _make_ti_dto(task_id="sensor_task", map_index=2)
        with _make_trigger_span(ti=ti, trigger_id=1, name="MySensor"):
            pass
        assert self.exporter.get_finished_spans()[0].name == "trigger.sensor_task_2"

    def test_make_trigger_span_name_without_task_instance(self):
        with _make_trigger_span(ti=None, trigger_id=42, name="Some trigger name"):
            pass
        assert self.exporter.get_finished_spans()[0].name == "trigger.Some trigger name"

    def test_make_trigger_span_uses_task_context_carrier(self):
        # Build a valid ti carrier from a separate provider so we have a known parent span.
        setup_provider = TracerProvider()
        setup_tracer = setup_provider.get_tracer("setup")
        parent_span = setup_tracer.start_span("ti_parent")
        parent_ctx = otel_trace.set_span_in_context(parent_span)
        ti_carrier: dict = {}
        TraceContextTextMapPropagator().inject(ti_carrier, context=parent_ctx)
        expected_parent_span_id = parent_span.get_span_context().span_id

        ti = _make_ti_dto(context_carrier=ti_carrier)
        with _make_trigger_span(ti=ti, trigger_id=1, name="MySensor"):
            pass

        spans = self.exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].parent is not None
        assert spans[0].parent.span_id == expected_parent_span_id

    def test_make_trigger_span_sets_attributes_with_ti(self):
        ti = _make_ti_dto(task_id="my_task", map_index=1)
        with _make_trigger_span(ti=ti, trigger_id=5, name="MyTrigger"):
            pass

        attrs = self.exporter.get_finished_spans()[0].attributes
        assert attrs["airflow.trigger.name"] == "MyTrigger"
        assert attrs["airflow.dag_id"] == "test_dag"
        assert attrs["airflow.task_id"] == "my_task"
        assert attrs["airflow.dag_run.run_id"] == "test_run"
        assert attrs["airflow.task_instance.try_number"] == 1
        assert attrs["airflow.task_instance.map_index"] == 1

    def test_make_trigger_span_sets_only_trigger_name_without_ti(self):
        with _make_trigger_span(ti=None, trigger_id=99, name="OnlyTrigger"):
            pass

        attrs = self.exporter.get_finished_spans()[0].attributes
        assert attrs["airflow.trigger.name"] == "OnlyTrigger"
        assert "airflow.dag_id" not in attrs
        assert "airflow.task_id" not in attrs


def _read_frame_sync(sock) -> _RequestFrame | None:
    """Read a length-prefixed msgpack frame from a blocking socket."""
    lb = b""
    while len(lb) < 4:
        chunk = sock.recv(4 - len(lb))
        if not chunk:
            return None
        lb += chunk
    n = int.from_bytes(lb, "big")
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return msgspec.msgpack.decode(data, type=_RequestFrame)


@pytest_asyncio.fixture
async def decoder_pair():
    """Yield (decoder, server_sock). Caller owns closing."""
    server_sock, client_sock = socketpair()
    reader, writer = await asyncio.open_connection(sock=client_sock)
    decoder = TriggerCommsDecoder(async_writer=writer, async_reader=reader, socket=client_sock)
    await decoder.start_reader()
    yield decoder, server_sock
    if decoder._reader_task:
        if not decoder._reader_task.done():
            decoder._reader_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await decoder._reader_task
    writer.close()
    server_sock.close()


@pytest.mark.asyncio
@pytest.mark.execution_timeout(15)
async def test_all_send_paths_concurrent(decoder_pair):
    """
    All four send() paths running concurrently with responses returned out of order:

      1. asend() directly from async code           — pure-async path
      2. send() via asyncio.to_thread()              — mirrors apache/airflow#63913:
                                                       sync_to_async(hook_class)() → get_connection()
                                                       → SUPERVISOR_COMMS.send() from a thread pool thread
      3. send() from the event-loop thread           — mirrors apache/airflow#63760:
         via greenback                                 async_to_sync raised RuntimeError in same thread
      4. async_to_sync(asend)() from a thread        — trigger code that wraps an async fn which
                                                       internally calls asend; bridges via wrap_future

    The concurrent mix with shuffled responses also covers apache/airflow#65286: the
    _thread_lock + async_to_sync approach stalled the triggerer under this exact load pattern.
    """
    decoder, server_sock = decoder_pair
    N = 5
    N_TOTAL = N * 4

    def supervisor():
        frames = []
        for _ in range(N_TOTAL):
            f = _read_frame_sync(server_sock)
            if f is None:
                break
            frames.append(f)
        random.shuffle(frames)
        for f in frames:
            server_sock.sendall(
                _ResponseFrame(
                    id=f.id,
                    body={"type": "TriggerStateSync", "to_create": [], "to_cancel": []},
                ).as_bytes()
            )

    sup = threading.Thread(target=supervisor, daemon=True)
    sup.start()

    async def async_send(idx):
        return await decoder.asend(messages.TriggerStateChanges(events=None, finished=[idx], failures=None))

    async def from_thread_send(idx):
        # In production this path is taken by asgiref's own thread pool (sync_to_async),
        # which is invisible to asyncio's default executor.  We avoid asyncio.to_thread()
        # here because on Python < 3.12 loop.shutdown_default_executor() has no timeout
        # and hangs if any executor threads are still alive at loop teardown.
        # TODO: simplify with asyncio.to_thread() when Python 3.12 is the minimum.
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[messages.TriggerStateSync] = loop.create_future()

        def sync_send():
            try:
                result = decoder.send(
                    messages.TriggerStateChanges(events=None, finished=[N + idx], failures=None)
                )
                loop.call_soon_threadsafe(fut.set_result, result)
            except Exception as exc:
                loop.call_soon_threadsafe(fut.set_exception, exc)

        threading.Thread(target=sync_send, daemon=True).start()
        return await fut

    async def greenback_send(idx):
        await greenback.ensure_portal()
        return decoder.send(messages.TriggerStateChanges(events=None, finished=[2 * N + idx], failures=None))

    async def async_to_sync_send(idx):
        # Same executor-avoidance reason as from_thread_send above.
        # TODO: simplify with asyncio.to_thread() when Python 3.12 is the minimum.
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[messages.TriggerStateSync] = loop.create_future()

        def thread_fn():
            try:
                result = async_to_sync(decoder.asend)(
                    messages.TriggerStateChanges(events=None, finished=[3 * N + idx], failures=None)
                )
                loop.call_soon_threadsafe(fut.set_result, result)
            except Exception as exc:
                loop.call_soon_threadsafe(fut.set_exception, exc)

        threading.Thread(target=thread_fn, daemon=True).start()
        return await fut

    results = await asyncio.gather(
        *[asyncio.create_task(async_send(i)) for i in range(N)],
        *[asyncio.create_task(from_thread_send(i)) for i in range(N)],
        *[asyncio.create_task(greenback_send(i)) for i in range(N)],
        *[asyncio.create_task(async_to_sync_send(i)) for i in range(N)],
        return_exceptions=True,
    )

    sup.join(timeout=5)

    errors = [r for r in results if isinstance(r, Exception)]
    assert not errors, f"errors: {errors}"
    assert len(results) == N_TOTAL
    assert all(isinstance(r, messages.TriggerStateSync) for r in results)


@pytest.mark.asyncio
async def test_connection_close_cancels_pending(decoder_pair):
    """When the connection closes while asend() is awaiting, the future is cancelled."""
    decoder, server_sock = decoder_pair

    task = asyncio.create_task(
        decoder.asend(messages.TriggerStateChanges(events=None, finished=[1], failures=None))
    )
    await asyncio.sleep(0)

    server_sock.close()

    with pytest.raises((asyncio.CancelledError, Exception)):
        await asyncio.wait_for(task, timeout=5)


@pytest.mark.asyncio
async def test_unknown_frame_id_doesnt_crash_reader(decoder_pair):
    """An orphan response frame (no matching pending future) is silently dropped; reader stays alive."""
    decoder, server_sock = decoder_pair

    server_sock.sendall(
        _ResponseFrame(
            id=99999,
            body={"type": "TriggerStateSync", "to_create": [], "to_cancel": []},
        ).as_bytes()
    )

    await asyncio.sleep(0.05)

    assert decoder._reader_task is not None
    assert not decoder._reader_task.done(), "reader loop crashed unexpectedly"


@pytest.mark.asyncio
@pytest.mark.execution_timeout(15)
async def test_asend_frame_carries_the_current_trigger_ti_id(decoder_pair):
    decoder, server_sock = decoder_pair
    frames: list[_RequestFrame] = []

    def serve():
        frame = _read_frame_sync(server_sock)
        frames.append(frame)
        server_sock.sendall(
            _ResponseFrame(
                id=frame.id, body={"type": "TriggerStateSync", "to_create": [], "to_cancel": []}
            ).as_bytes()
        )

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    ti = _make_ti_dto()
    token = _current_trigger_ti.set(ti)
    try:
        await decoder.asend(messages.TriggerStateChanges(events=None, finished=[1], failures=None))
    finally:
        _current_trigger_ti.reset(token)
    thread.join(timeout=5)

    assert [frame.ti_id for frame in frames] == [ti.id]


def test_trigger_state_messages_round_trip_with_seqs():
    """Event triples and persist confirmations survive the wire encode/decode."""
    changes_adapter = TypeAdapter(ToTriggerSupervisor)
    changes = messages.TriggerStateChanges(
        events=[(1, TriggerEvent(True), 3), (2, TriggerEvent("x"), None)],
        failures=None,
        finished=None,
    )
    decoded = changes_adapter.validate_json(changes_adapter.dump_json(changes))
    assert isinstance(decoded, messages.TriggerStateChanges)
    assert decoded.events == [(1, TriggerEvent(True), 3), (2, TriggerEvent("x"), None)]

    sync_adapter = TypeAdapter(ToTriggerRunner)
    sync = messages.TriggerStateSync(to_create=[], to_cancel={5}, events_persisted=[3, 9])
    decoded_sync = sync_adapter.validate_json(sync_adapter.dump_json(sync))
    assert isinstance(decoded_sync, messages.TriggerStateSync)
    assert decoded_sync.events_persisted == [3, 9]
    assert decoded_sync.to_cancel == {5}


@pytest.mark.parametrize("persist_seq", [None, 7])
@pytest.mark.parametrize("wire_format", ["json", "msgpack"])
@pytest.mark.parametrize(
    "event",
    [
        AssetTriggerEvent({"changed": True}, partition_key="2026-10-16"),
        AssetTriggerEvent(True),
        TriggerEvent({"type": "AssetTriggerEvent", "partition_key": "payload-only"}),
        TaskSuccessEvent(),
        TaskFailedEvent(),
        TaskSkippedEvent(),
    ],
)
def test_asset_trigger_event_state_message_round_trip(persist_seq, wire_format, event):
    adapter = TypeAdapter(ToTriggerSupervisor)
    changes = messages.TriggerStateChanges(type="TriggerStateChanges", events=[(1, event, persist_seq)])

    if wire_format == "json":
        decoded = adapter.validate_json(adapter.dump_json(changes))
    else:
        decoded = adapter.validate_python(msgspec.msgpack.decode(_new_encoder().encode(changes)))

    assert isinstance(decoded, messages.TriggerStateChanges)
    assert decoded.events is not None
    assert decoded.events[0].event == event
    assert type(decoded.events[0].event) is type(event)
    assert decoded.events[0].event.payload == event.payload
    assert decoded.events[0].persist_seq == persist_seq


@pytest.mark.parametrize("event_class", [TriggerEvent, AssetTriggerEvent])
def test_handle_events_records_persist_confirmations(jobless_supervisor, event_class):
    """handle_events confirms the seq of a persisted event; events without a seq are not confirmed."""
    event_with_seq = event_class(True)
    event_without_seq = event_class("x")
    jobless_supervisor.events.append(TriggerEventEntry(1, event_with_seq, 7))
    jobless_supervisor.events.append(TriggerEventEntry(2, event_without_seq, None))

    with mock.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True) as mock_event:
        jobless_supervisor.handle_events()

    assert mock_event.mock_calls == [
        mock.call(jobless_supervisor, trigger_id=1, event=event_with_seq),
        mock.call(jobless_supervisor, trigger_id=2, event=event_without_seq),
    ]
    assert list(jobless_supervisor.persisted_event_seqs) == [7]
    assert len(jobless_supervisor.events) == 0


def test_handle_events_does_not_confirm_seq_of_event_discarded_by_paused_watcher(
    jobless_supervisor, asset_watcher_trigger_id
):
    """An event queued before its only watcher was paused is reported discarded, not confirmed, and held."""
    jobless_supervisor.events.append(TriggerEventEntry(asset_watcher_trigger_id, TriggerEvent(True), 7))
    with create_session() as session:
        session.execute(
            update(AssetWatcherModel)
            .where(AssetWatcherModel.trigger_id == asset_watcher_trigger_id)
            .values(is_paused=True)
        )

    jobless_supervisor.handle_events()

    assert list(jobless_supervisor.persisted_event_seqs) == []
    assert list(jobless_supervisor.discarded_event_seqs) == [7]
    assert jobless_supervisor.held_discarded_seqs == {asset_watcher_trigger_id: [7]}
    assert _count_committed_asset_events() == 0


@pytest.mark.parametrize(
    ("still_paused", "running_here", "confirmed", "held"),
    [
        pytest.param(False, True, [7, 8], {}, id="resumed-without-leaving"),
        pytest.param(True, True, [], {"trigger": [7, 8]}, id="still-paused"),
        pytest.param(False, False, [], {"trigger": [7, 8]}, id="left-this-triggerer"),
    ],
)
def test_release_resumed_discards_confirms_seqs_of_a_watcher_resumed_without_leaving(
    jobless_supervisor, asset_watcher_trigger_id, still_paused, running_here, confirmed, held
):
    """A pause and resume within one loop keep the trigger here, so its discarded seqs must not wait."""
    jobless_supervisor.held_discarded_seqs[asset_watcher_trigger_id] = [7, 8]
    with create_session() as session:
        session.execute(
            update(AssetWatcherModel)
            .where(AssetWatcherModel.trigger_id == asset_watcher_trigger_id)
            .values(is_paused=still_paused)
        )

    jobless_supervisor.release_resumed_discards({asset_watcher_trigger_id} if running_here else set())

    assert list(jobless_supervisor.persisted_event_seqs) == confirmed
    assert jobless_supervisor.held_discarded_seqs == {
        asset_watcher_trigger_id: seqs for seqs in held.values()
    }


def test_finished_trigger_forgets_its_discarded_seqs(jobless_supervisor):
    jobless_supervisor.held_discarded_seqs[5] = [7]

    with mock.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True):
        jobless_supervisor._handle_request(
            messages.TriggerStateChanges(events=None, failures=None, finished=[5]),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=1,
        )

    assert jobless_supervisor.held_discarded_seqs == {}


def test_handle_events_does_not_confirm_seq_when_persist_fails(jobless_supervisor):
    """A seq whose event failed to persist is never confirmed, so the broker advance fails out."""
    jobless_supervisor.events.append(TriggerEventEntry(1, TriggerEvent(True), 7))

    with mock.patch.object(
        TriggerRunnerSupervisor,
        "on_trigger_event",
        autospec=True,
        side_effect=RuntimeError("db down"),
    ):
        with pytest.raises(RuntimeError, match="db down"):
            jobless_supervisor.handle_events()

    assert list(jobless_supervisor.persisted_event_seqs) == []


@pytest.mark.parametrize("runner_died", [False, True], ids=["stop", "runner-exit"])
def test_run_drains_queued_batches_on_exit(supervisor_builder, mocker, triggerer_clock, runner_died):
    """Keep heartbeating through both queues even after the runner has gone silent."""
    supervisor = supervisor_builder()
    supervisor.clock = triggerer_clock
    ids = range(TRIGGER_BATCH_SIZE + 1)
    supervisor.events.extend(TriggerEventEntry(i, TriggerEvent(True), None) for i in ids)
    supervisor.failed_triggers.extend((i, None) for i in ids)
    events = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True)
    failures = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True)
    heartbeats = []

    def record_heartbeat(*args, **kwargs):
        heartbeats.append((events.call_count, failures.call_count))

    mocker.patch(
        "airflow.jobs.triggerer_job_runner.perform_heartbeat", autospec=True, side_effect=record_heartbeat
    )
    supervisor._last_runner_comms = triggerer_clock() - supervisor.runner_health_check_threshold - 1
    if runner_died:
        supervisor._exit_code = 1
    else:
        supervisor.stop = True

    supervisor.run()

    assert heartbeats == [(0, 0), (TRIGGER_BATCH_SIZE, TRIGGER_BATCH_SIZE)]
    assert [call.kwargs["trigger_id"] for call in events.call_args_list] == list(ids)
    assert [call.kwargs["trigger_id"] for call in failures.call_args_list] == list(ids)


@pytest.mark.parametrize("runner_died", [False, True], ids=["stop", "runner-exit"])
def test_shutdown_leaves_unconfirmed_events_for_redelivery(
    jobless_supervisor, mocker, triggerer_clock, runner_died, cap_structlog
):
    """Only dispatch events that don't require another runner sync once shutdown starts."""
    supervisor = jobless_supervisor
    supervisor.clock = triggerer_clock
    dispatch = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True)
    mocker.patch.object(TriggerRunnerSupervisor, "heartbeat", autospec=True)
    supervisor.events.append(TriggerEventEntry(1, TriggerEvent(True), 7))
    supervisor.handle_events()
    supervisor.events.extend(
        TriggerEventEntry(i, TriggerEvent(True), seq) for i, seq in [(2, None), (3, 0), (4, None), (5, 8)]
    )
    if runner_died:
        supervisor._exit_code = 1
    else:
        supervisor.stop = True

    supervisor.run()

    assert not supervisor.events
    assert [call.kwargs["trigger_id"] for call in dispatch.call_args_list] == [1, 2, 4]
    assert list(supervisor.persisted_event_seqs) == [7]
    assert {"event": "Leaving shared-stream events for redelivery", "count": 2} in cap_structlog


@conf_vars({("triggerer", "shutdown_drain_timeout"): "0"})
def test_zero_timeout_skips_drain_on_runner_exit(supervisor_builder, mocker, triggerer_clock):
    supervisor = supervisor_builder()
    supervisor.clock = triggerer_clock
    supervisor._exit_code = 1
    supervisor.failed_triggers.append((1, None))
    failure = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True)

    supervisor.run()

    failure.assert_not_called()
    assert list(supervisor.failed_triggers) == [(1, None)]


@conf_vars({("triggerer", "shutdown_drain_timeout"): "2.5"})
def test_shutdown_deadline_is_shared_across_queues(
    supervisor_builder, mocker, triggerer_clock, cap_structlog
):
    supervisor = supervisor_builder()
    supervisor.clock = triggerer_clock
    supervisor.events.extend(
        TriggerEventEntry(i, TriggerEvent(True), seq) for i, seq in enumerate([0, None, 2])
    )
    supervisor.failed_triggers.append((3, None))

    def finish_at_deadline(*args, **kwargs):
        triggerer_clock.return_value = 2.5

    mocker.patch.object(
        TriggerRunnerSupervisor, "on_trigger_event", autospec=True, side_effect=finish_at_deadline
    )
    failure = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True)
    mocker.patch.object(TriggerRunnerSupervisor, "heartbeat", autospec=True)
    supervisor.request_stop()
    triggerer_clock.return_value = 2.5 - TRIGGER_BATCH_BUDGET_SECONDS / 2
    supervisor.run()

    failure.assert_not_called()
    assert [entry.trigger_id for entry in supervisor.events] == [2]
    assert {
        "event": "Trigger shutdown drain timed out",
        "remaining_events": 1,
        "remaining_failures": 1,
    } in cap_structlog
    assert {"event": "Leaving shared-stream events for redelivery", "count": 2} in cap_structlog


def test_handle_events_enforces_count_limit(jobless_supervisor, mocker, triggerer_clock):
    """Dispatch in FIFO order and retain persistence confirmations across batches."""
    jobless_supervisor.clock = triggerer_clock
    ids = range(TRIGGER_BATCH_SIZE + 1)
    jobless_supervisor.events.extend(TriggerEventEntry(i, TriggerEvent(True), i) for i in ids)
    dispatch = mocker.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True)

    jobless_supervisor.handle_events()

    assert len(jobless_supervisor.events) == 1
    assert dispatch.call_count == TRIGGER_BATCH_SIZE
    assert list(jobless_supervisor.persisted_event_seqs) == list(range(TRIGGER_BATCH_SIZE))

    jobless_supervisor.handle_events()

    assert not jobless_supervisor.events
    assert [call.kwargs["trigger_id"] for call in dispatch.call_args_list] == list(ids)
    assert list(jobless_supervisor.persisted_event_seqs) == list(ids)


def test_trigger_batches_enforce_time_budget(jobless_supervisor, mocker, triggerer_clock):
    """Each queue gets its own time budget even if the first dispatch exhausts it."""
    jobless_supervisor.clock = triggerer_clock
    jobless_supervisor.events.extend(TriggerEventEntry(i, TriggerEvent(True), i) for i in range(2))
    jobless_supervisor.failed_triggers.extend((i, None) for i in range(2))

    def slow_dispatch(*args, **kwargs):
        triggerer_clock.return_value += TRIGGER_BATCH_BUDGET_SECONDS

    for method in ("on_trigger_event", "on_trigger_failure"):
        mocker.patch.object(TriggerRunnerSupervisor, method, autospec=True, side_effect=slow_dispatch)

    jobless_supervisor.handle_events()
    jobless_supervisor.handle_failed_triggers()

    assert len(jobless_supervisor.events) == 1
    assert len(jobless_supervisor.failed_triggers) == 1


@pytest.fixture
def asset_watcher_trigger_id(session):
    trigger_model = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger_model)
    session.flush()
    asset = AssetModel("listener-after-commit")
    asset.add_trigger(trigger_model, "listener-after-commit-watcher")
    session.add(asset)
    session.commit()
    yield trigger_model.id
    clear_db_assets()


def _count_committed_asset_events() -> int:
    with create_session(scoped=False) as other_session:
        return other_session.execute(select(func.count()).select_from(AssetEvent)).scalar_one()


@mock.patch("airflow.assets.manager.AssetManager.notify_asset_changed", autospec=True)
@mock.patch("airflow.assets.manager.AssetManager.nofity_asset_event_emitted", autospec=True)
def test_on_trigger_event_runs_asset_listeners_after_commit(
    mock_event_emitted, mock_asset_changed, jobless_supervisor, asset_watcher_trigger_id
):
    committed_counts: list[int] = []
    mock_asset_changed.side_effect = lambda **_: committed_counts.append(_count_committed_asset_events())
    mock_event_emitted.side_effect = lambda **_: committed_counts.append(_count_committed_asset_events())

    jobless_supervisor.on_trigger_event(trigger_id=asset_watcher_trigger_id, event=TriggerEvent("payload"))

    assert committed_counts == [1, 1]


@mock.patch("airflow.assets.manager.AssetManager._queue_dagruns", autospec=True)
@mock.patch("airflow.assets.manager.AssetManager.notify_asset_changed", autospec=True)
@mock.patch("airflow.assets.manager.AssetManager.nofity_asset_event_emitted", autospec=True)
def test_on_trigger_event_skips_asset_listeners_when_transaction_fails(
    mock_event_emitted, mock_asset_changed, mock_queue_dagruns, jobless_supervisor, asset_watcher_trigger_id
):
    mock_queue_dagruns.side_effect = OperationalError("SELECT 1", {}, Exception("deadlock"))

    with pytest.raises(OperationalError):
        jobless_supervisor.on_trigger_event(
            trigger_id=asset_watcher_trigger_id, event=TriggerEvent("payload")
        )

    mock_asset_changed.assert_not_called()
    mock_event_emitted.assert_not_called()
    assert _count_committed_asset_events() == 0


@pytest.mark.parametrize(
    ("team_name", "expected_tags"),
    [
        pytest.param("team_alpha", {"team_name": "team_alpha"}, id="with_team"),
        pytest.param(None, {}, id="without_team"),
    ],
)
def test_handle_events_emits_team_name(jobless_supervisor, team_name, expected_tags):
    """triggers.succeeded carries the triggerer's team_name (omitted when the triggerer has none)."""
    jobless_supervisor.team_name = team_name
    jobless_supervisor.events.extend(
        [
            TriggerEventEntry(1, TriggerEvent(True), 7),
            TriggerEventEntry(2, TriggerEvent(True), 8),
        ]
    )

    with (
        mock.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True),
        mock.patch("airflow.jobs.triggerer_job_runner.stats.incr") as mock_incr,
    ):
        jobless_supervisor.handle_events()

    mock_incr.assert_has_calls(
        [
            mock.call("triggers.succeeded", tags=expected_tags),
            mock.call("triggers.succeeded", tags=expected_tags),
        ]
    )
    assert mock_incr.call_count == 2


@pytest.mark.parametrize(
    ("team_name", "expected_tags"),
    [
        pytest.param("team_alpha", {"team_name": "team_alpha"}, id="with_team"),
        pytest.param(None, {}, id="without_team"),
    ],
)
def test_handle_failed_triggers_emits_team_name(jobless_supervisor, team_name, expected_tags):
    """triggers.failed carries the triggerer's team_name (omitted when the triggerer has none)."""
    jobless_supervisor.team_name = team_name
    jobless_supervisor.failed_triggers.extend(
        [
            (1, Exception("failure one")),
            (2, Exception("failure two")),
        ]
    )

    with (
        mock.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True),
        mock.patch("airflow.jobs.triggerer_job_runner.stats.incr") as mock_incr,
    ):
        jobless_supervisor.handle_failed_triggers()

    mock_incr.assert_has_calls(
        [
            mock.call("triggers.failed", tags=expected_tags),
            mock.call("triggers.failed", tags=expected_tags),
        ]
    )
    assert mock_incr.call_count == 2


@pytest.mark.parametrize(
    ("team_name", "expected_tags"),
    [
        pytest.param("team_alpha", {"team_name": "team_alpha"}, id="with_team"),
        pytest.param(None, {}, id="without_team"),
    ],
)
def test_heartbeat_callback_emits_team_name(jobless_supervisor, team_name, expected_tags):
    jobless_supervisor.team_name = team_name

    with mock.patch("airflow.jobs.triggerer_job_runner.stats.incr") as mock_incr:
        jobless_supervisor.heartbeat_callback()

    mock_incr.assert_called_once_with("triggerer_heartbeat", 1, 1, tags=expected_tags)


@pytest.mark.parametrize(
    ("team_name", "expected_extra"),
    [
        pytest.param("team_alpha", {"team_name": "team_alpha"}, id="with_team"),
        pytest.param(None, {}, id="without_team"),
    ],
)
def test_emit_metrics_includes_team_name(supervisor_builder, mocker, team_name, expected_extra):
    supervisor = supervisor_builder()
    supervisor.team_name = team_name
    gauge = mocker.patch("airflow.jobs.triggerer_job_runner.stats.gauge")

    supervisor.emit_metrics()

    expected_tags = {"hostname": supervisor.job.hostname, **expected_extra}
    gauge.assert_any_call("triggers.running", mock.ANY, tags=expected_tags)
    gauge.assert_any_call("triggerer.capacity_left", mock.ANY, tags=expected_tags)


def test_state_sync_carries_and_drains_persist_confirmations(jobless_supervisor):
    """The state-sync response carries pending confirmations once, then None when there are none."""
    jobless_supervisor.persisted_event_seqs.extend([3, 9])
    jobless_supervisor.discarded_event_seqs.append(4)

    with mock.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True) as mock_send:
        jobless_supervisor._handle_request(
            messages.TriggerStateChanges(events=None, failures=None, finished=None),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=1,
        )

    assert len(mock_send.mock_calls) == 1
    response = mock_send.call_args.args[1]
    assert isinstance(response, messages.TriggerStateSync)
    assert response.events_persisted == [3, 9]
    assert response.events_discarded == [4]
    assert len(jobless_supervisor.persisted_event_seqs) == 0
    assert len(jobless_supervisor.discarded_event_seqs) == 0

    # The next sync has nothing pending and carries None.
    with mock.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True) as mock_send:
        jobless_supervisor._handle_request(
            messages.TriggerStateChanges(events=None, failures=None, finished=None),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=2,
        )

    response = mock_send.call_args.args[1]
    assert isinstance(response, messages.TriggerStateSync)
    assert response.events_persisted is None
    assert response.events_discarded is None


def test_run_trigger_appends_none_seq_for_non_shared_trigger():
    """An event from a trigger outside any shared stream carries no persist-confirmation seq."""
    trigger_runner = TriggerRunner()
    trigger_runner.triggers = {
        1: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "t", "events": 0}
    }
    trigger = SuccessTrigger()
    trigger.task_instance = MagicMock()
    trigger.task_instance.map_index = -1

    async def _drive():
        # greenback.ensure_portal() inside run_trigger needs a real asyncio
        # task, like the shared-stream tests above.
        await asyncio.create_task(trigger_runner.run_trigger(1, trigger))

    asyncio.run(_drive())

    events = list(trigger_runner.events)
    assert len(events) == 1
    trigger_id, _event, seq = events[0]
    assert trigger_id == 1
    assert seq is None


@pytest.mark.asyncio
@pytest.mark.parametrize("has_task_instance", [True, False])
async def test_run_trigger_sets_current_trigger_ti_only_for_task_instance_triggers(has_task_instance):
    ti = _make_ti_dto(map_index=3)
    ti.region_id, ti.region_index = uuid.uuid4(), 2
    seen: list[TaskInstanceDTO | None] = []

    class _RecordingTrigger(BaseTrigger):
        def serialize(self):
            return (f"{type(self).__module__}.{type(self).__qualname__}", {})

        async def run(self):
            seen.append(_current_trigger_ti.get())
            yield TriggerEvent(True)

    trigger_runner = TriggerRunner()
    trigger_runner.triggers = {
        5: {"task": MagicMock(spec=asyncio.Task), "is_watcher": False, "name": "t", "events": 0}
    }
    trigger = _RecordingTrigger()
    if has_task_instance:
        trigger.task_instance = ti

    await asyncio.create_task(trigger_runner.run_trigger(5, trigger))

    assert seen == [ti if has_task_instance else None]


@pytest.mark.asyncio
async def test_shared_stream_group_tasks_do_not_inherit_the_subscribing_trigger_ti():
    ti = _make_ti_dto(map_index=3)
    seen: dict[str, TaskInstanceDTO | None] = {}

    class _SharedTrigger(BaseEventTrigger):
        def serialize(self):
            return (f"{type(self).__module__}.{type(self).__qualname__}", {})

        def shared_stream_key(self):
            return "key"

        @classmethod
        async def open_shared_stream(cls, kwargs):
            seen["group"] = _current_trigger_ti.get()
            yield {}
            await asyncio.Event().wait()

        async def filter_shared_stream(self, shared_stream):
            seen["trigger"] = _current_trigger_ti.get()
            async for raw in shared_stream:
                yield TriggerEvent(raw)

        async def run(self):  # pragma: no cover - replaced by filter_shared_stream
            yield TriggerEvent({})

    trigger_runner = TriggerRunner()
    trigger_runner.triggers = {
        5: {"task": MagicMock(spec=asyncio.Task), "is_watcher": True, "name": "t", "events": 0}
    }
    trigger = _SharedTrigger()
    trigger.task_instance = ti

    run_task = asyncio.create_task(trigger_runner.run_trigger(5, trigger))
    for _ in range(100):
        await asyncio.sleep(0.01)
        if trigger_runner.events:
            break
    run_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await run_task

    assert seen == {"group": None, "trigger": ti}


@pytest.mark.asyncio
async def test_trigger_event_payload_not_logged_at_info(cap_structlog):
    """Ensure the full event payload is not logged at INFO level."""
    runner = TriggerRunner()
    runner.triggers = {
        1: {
            "task": MagicMock(spec=asyncio.Task),
            "is_watcher": False,
            "name": "test_dag/run_id/test_task/0/1",
            "events": 0,
        }
    }

    mock_trigger = MagicMock(spec=BaseTrigger)
    mock_trigger.task_instance = MagicMock()
    mock_trigger.task_instance.map_index = -1

    payload = {"api_response": {"token": "s3cr3t-api-k3y", "user_id": 42}}

    async def fake_run():
        yield TriggerEvent(payload)

    mock_trigger.run = fake_run

    mock_trigger.cleanup = AsyncMock()

    task = asyncio.create_task(runner.run_trigger(1, mock_trigger))
    await task

    assert any(log["event"] == "Trigger fired event" for log in cap_structlog), (
        "Expected a 'Trigger fired event' log entry"
    )
    info_logs = [log for log in cap_structlog if log.get("log_level") == "info"]

    for _key, value in payload.items():
        assert not any(str(value) in str(log) for log in info_logs), (
            "payload value must not appear in INFO-level logs"
        )


@pytest.mark.asyncio
async def test_trigger_event_payload_available_at_debug(cap_structlog):
    """Ensure the full event payload is available at DEBUG level for diagnostics."""

    cap_structlog.set_level("debug")
    runner = TriggerRunner()
    runner.triggers = {
        1: {
            "task": MagicMock(spec=asyncio.Task),
            "is_watcher": False,
            "name": "test_dag/run_id/test_task/0/1",
            "events": 0,
        }
    }

    payload = {"api_response": {"token": "s3cr3t-api-k3y", "user_id": 42}}

    async def fake_run():
        yield TriggerEvent(payload)

    mock_trigger = MagicMock(spec=BaseTrigger)
    mock_trigger.task_instance = MagicMock()
    mock_trigger.task_instance.map_index = -1
    mock_trigger.run = fake_run
    mock_trigger.cleanup = AsyncMock()

    task = asyncio.create_task(runner.run_trigger(1, mock_trigger))
    await task

    debug_logs = [log for log in cap_structlog if log.get("log_level") == "debug"]
    assert any(
        log.get("event") == "Trigger fired event payload" and log.get("result") == TriggerEvent(payload)
        for log in debug_logs
    ), "Full event payload must be logged at DEBUG level"


class TestTriggerFailureRecording:
    @pytest.mark.parametrize(
        ("exc", "expected"),
        [
            pytest.param(
                [
                    "Traceback (most recent call last):\n",
                    '  File "x.py", line 1\n',
                    "ValueError: expired token\n",
                ],
                "ValueError: expired token",
                id="type-and-message-only",
            ),
            pytest.param(None, "The trigger exited without yielding an event", id="no-exception"),
            pytest.param([f"ValueError: {'x' * 5000}\n"], f"ValueError: {'x' * 988}", id="truncated"),
            pytest.param(["ValueError: a\x00b\n"], "ValueError: a\\x00b", id="nul-escaped"),
            pytest.param(["ValueError: a\udcffb\n"], "ValueError: a\\udcffb", id="lone-surrogate-escaped"),
        ],
    )
    def test_format_trigger_error(self, exc, expected):
        assert format_trigger_error(exc) == expected

    @pytest.fixture
    def supervisor(self, jobless_supervisor, mocker, triggerer_clock):
        jobless_supervisor.clock = triggerer_clock
        mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
        return jobless_supervisor

    @staticmethod
    def _fail(supervisor, trigger_id, error="ValueError: expired\n", req_id=1):
        supervisor._handle_request(
            messages.TriggerStateChanges(failures=[(trigger_id, [error])], finished=[trigger_id]),
            log=MagicMock(),
            req_id=req_id,
        )

    @staticmethod
    def _start(supervisor, trigger_id, req_id=1):
        supervisor.creating_triggers.append(
            RunTrigger(id=trigger_id, classpath="x.Y", encrypted_kwargs="", ti=None)
        )
        supervisor._handle_request(messages.TriggerStateChanges(), log=MagicMock(), req_id=req_id)

    @pytest.mark.enable_redact
    def test_failure_is_recorded_redacted_with_the_secrets_the_runner_masked(self, supervisor, mocker):
        submit = mocker.patch.object(Trigger, "submit_failure", autospec=True)
        password = f"EnvPw-{uuid.uuid4().hex[:8]}"
        # What the runner sends after it resolves a connection.
        supervisor._handle_request(MaskSecret(value=password, name="password"), log=MagicMock(), req_id=1)
        traceback = [f"PermissionError: auth failed for user:{password}@host\n"]
        self._fail(supervisor, 1, error=traceback[0], req_id=2)

        supervisor.handle_failed_triggers()

        submit.assert_called_once_with(
            trigger_id=1,
            exc=traceback,
            triggerer_id=None,
            failure=RecordedFailure(
                consecutive_failures=1, error="PermissionError: auth failed for user:***@host"
            ),
        )

    def test_every_failure_is_recorded_with_its_count(self, supervisor, mocker):
        submit = mocker.patch.object(Trigger, "submit_failure", autospec=True)

        for req_id in (1, 2, 3):
            self._start(supervisor, 1, req_id=10 + req_id)
            self._fail(supervisor, 1, req_id=req_id)
            supervisor.handle_failed_triggers()

        assert [c.kwargs["failure"] for c in submit.call_args_list] == [
            RecordedFailure(consecutive_failures=n, error="ValueError: expired") for n in (1, 2, 3)
        ]

    def test_deferred_task_trigger_failure_is_recorded(self, supervisor, mocker):
        submit = mocker.patch.object(Trigger, "submit_failure", autospec=True)
        supervisor.trigger_kinds[2] = "task"
        self._fail(supervisor, 2, error="TimeoutError: boom\n")

        supervisor.handle_failed_triggers()

        assert submit.call_args.kwargs["failure"] == RecordedFailure(
            consecutive_failures=1, error="TimeoutError: boom"
        )

    @pytest.mark.parametrize(
        ("failures_after_event", "cleared"),
        [pytest.param(None, {1}, id="recovered"), pytest.param([(1, None)], None, id="failed-again")],
    )
    def test_an_event_clears_the_row_unless_the_trigger_failed_again(
        self, supervisor, mocker, cap_structlog, failures_after_event, cleared
    ):
        clear = mocker.patch.object(Trigger, "clear_recorded_failures", autospec=True)
        supervisor.failure_tracker.continue_from(1, 3)
        event = TriggerEventEntry(trigger_id=1, event=TriggerEvent(True), persist_seq=None)

        supervisor._handle_request(
            messages.TriggerStateChanges(events=[event], failures=failures_after_event),
            log=MagicMock(),
            req_id=1,
        )
        supervisor.handle_recovered_triggers()
        supervisor.handle_recovered_triggers()

        if cleared:
            clear.assert_called_once_with(cleared, triggerer_id=None)
            assert {"event": "Trigger recovered", "trigger_id": 1, "after_failures": 3} in [
                {k: e.get(k) for k in ("event", "trigger_id", "after_failures")} for e in cap_structlog
            ]
        else:
            # The event ended the old run of failures; the failure after it starts a new one.
            clear.assert_not_called()
            assert supervisor.failure_tracker.consecutive(1) == 1

    def test_a_trigger_that_stays_up_recovers(self, supervisor, mocker, triggerer_clock, cap_structlog):
        mocker.patch.object(Trigger, "submit_failure", autospec=True)
        clear = mocker.patch.object(Trigger, "clear_recorded_failures", autospec=True)
        self._fail(supervisor, 1)
        supervisor.handle_failed_triggers()
        self._start(supervisor, 1, req_id=2)

        triggerer_clock.return_value = TRIGGER_RECOVERY_UPTIME - 1
        supervisor.handle_recovered_triggers()
        clear.assert_not_called()
        assert supervisor.failure_tracker.consecutive(1) == 1

        triggerer_clock.return_value = TRIGGER_RECOVERY_UPTIME
        supervisor.handle_recovered_triggers()
        clear.assert_called_once_with({1}, triggerer_id=None)
        assert supervisor.failure_tracker.consecutive(1) == 0
        assert "Trigger recovered" in cap_structlog

    def test_a_trigger_that_has_not_been_restarted_yet_does_not_recover(self, supervisor, triggerer_clock):
        self._fail(supervisor, 1)
        triggerer_clock.return_value = 10 * TRIGGER_RECOVERY_UPTIME

        assert supervisor.failure_tracker.pop_recovered(triggerer_clock.return_value) == {}

    def test_a_crash_after_staying_up_starts_a_new_count(self, supervisor, mocker, triggerer_clock):
        submit = mocker.patch.object(Trigger, "submit_failure", autospec=True)
        supervisor.failure_tracker.continue_from(1, 5)
        self._start(supervisor, 1)

        # Fails before the loop got to notice it had recovered.
        triggerer_clock.return_value = TRIGGER_RECOVERY_UPTIME + 1
        self._fail(supervisor, 1, req_id=2)
        supervisor.handle_failed_triggers()

        assert submit.call_args.kwargs["failure"].consecutive_failures == 1

    @pytest.mark.parametrize("kind", ["asset_watcher", "callback"])
    def test_new_owner_continues_the_recorded_count(self, supervisor, mocker, kind):
        callback = mocker.Mock(data={}, id=uuid.uuid4()) if kind == "callback" else None
        trigger = mocker.Mock(
            spec=Trigger,
            id=1,
            callback=callback,
            task_instance=None,
            classpath="x.Y",
            encrypted_kwargs="",
            assets=[mocker.Mock(uri="s3://b/k")] if kind == "asset_watcher" else [],
            asset_watchers=[],
            consecutive_failures=4,
        )
        for asset in trigger.assets:
            asset.name = "a"
        mocker.patch.object(
            TriggerRunnerSupervisor,
            "build_trigger_workloads",
            autospec=True,
            side_effect=lambda sup, ids: [
                sup._create_workload(trigger, dag_bag=None, render_log_fname=None, session=None) for _ in ids
            ],
        )

        supervisor.update_triggers({1})

        assert supervisor.failure_tracker.consecutive(1) == 4
        # Without a backoff it is re-created right away, as before.
        assert [w.id for w in supervisor.creating_triggers] == [1]

    def test_a_trigger_no_longer_assigned_here_is_forgotten(self, supervisor):
        self._fail(supervisor, 1)
        supervisor.failed_triggers.clear()  # handled

        supervisor.update_triggers(set())

        assert supervisor.failure_tracker.failures == {}

    def test_failure_state_survives_a_move_to_another_triggerer(self, session, supervisor_builder, mocker):
        mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
        trigger = Trigger.from_object(SuccessTrigger())
        session.add(trigger)
        session.flush()
        asset = AssetModel(name="moved", uri="s3://b/moved")
        asset.add_trigger(trigger, "moved_watcher")
        session.add(asset)
        first = supervisor_builder()
        trigger.triggerer_id = first.job.id
        session.commit()

        first.update_triggers({trigger.id})
        first._handle_request(messages.TriggerStateChanges(), log=MagicMock(), req_id=1)
        self._fail(first, trigger.id, error="ValueError: boom\n", req_id=2)
        first.handle_failed_triggers()
        session.expire_all()
        row = session.get(Trigger, trigger.id)
        assert (row.consecutive_failures, row.last_error) == (1, "ValueError: boom")
        first_failed_at = row.first_failed_at

        second = supervisor_builder()
        row.triggerer_id = second.job.id
        session.commit()
        second.update_triggers({trigger.id})
        second._handle_request(messages.TriggerStateChanges(), log=MagicMock(), req_id=1)
        self._fail(second, trigger.id, error="ValueError: again\n", req_id=2)
        second.handle_failed_triggers()

        session.expire_all()
        row = session.get(Trigger, trigger.id)
        assert (row.consecutive_failures, row.first_failed_at, row.last_error) == (
            2,
            first_failed_at,
            "ValueError: again",
        )


class TestTriggerFailureTracker:
    def test_only_triggers_that_failed_are_tracked(self):
        tracker = TriggerFailureTracker(recovery_uptime=10)

        tracker.record_started([1, 2], now=0)
        tracker.continue_from(3, None)

        assert tracker.failures == {}

    def test_counts_until_an_event(self):
        tracker = TriggerFailureTracker(recovery_uptime=10)

        assert [tracker.record_failure(1, now=n) for n in range(3)] == [1, 2, 3]
        assert tracker.record_success(1) == 3
        assert tracker.record_success(1) == 0
        assert tracker.consecutive(1) == 0

    def test_counts_until_it_stays_up(self):
        tracker = TriggerFailureTracker(recovery_uptime=10)
        tracker.record_failure(1, now=0)
        tracker.record_failure(2, now=0)
        tracker.record_started([1, 2], now=1)
        tracker.record_failure(2, now=5)

        assert tracker.pop_recovered(now=10) == {}
        assert tracker.pop_recovered(now=11) == {1: 1}
        assert tracker.consecutive(2) == 2


class TestTriggerMetrics:
    @pytest.fixture
    def supervisor(self, jobless_supervisor):
        jobless_supervisor.trigger_kinds.update({1: "asset_watcher", 2: "callback", 3: "task"})
        return jobless_supervisor

    @mock.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True)
    @mock.patch("airflow.jobs.triggerer_job_runner.stats.incr")
    def test_failures_are_tagged_by_kind(self, incr, _, supervisor):
        supervisor.failed_triggers.extend([(1, None), (2, None), (3, None)])

        supervisor.handle_failed_triggers()

        assert incr.call_args_list == [
            mock.call("triggers.failed", tags={"trigger_kind": "asset_watcher"}),
            mock.call("triggers.failed", tags={"trigger_kind": "callback"}),
            mock.call("triggers.failed", tags={"trigger_kind": "task"}),
        ]

    @mock.patch.object(TriggerRunnerSupervisor, "on_trigger_failure", autospec=True)
    @mock.patch("airflow.jobs.triggerer_job_runner.stats.incr")
    def test_trigger_failures_carry_the_team(self, incr, _, supervisor):
        supervisor.team_name = "team_a"
        supervisor.failed_triggers.append((1, None))

        supervisor.handle_failed_triggers()

        incr.assert_called_once_with(
            "triggers.failed", tags={"trigger_kind": "asset_watcher", "team_name": "team_a"}
        )

    @mock.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True)
    @mock.patch("airflow.jobs.triggerer_job_runner.stats.incr")
    def test_kind_is_kept_until_a_removed_trigger_is_handled(self, incr, _, supervisor):
        # The trigger left the requested set (its Dag was paused, say) with its event still queued.
        supervisor.events.append(TriggerEventEntry(1, TriggerEvent(True), None))

        supervisor.update_triggers(set())
        supervisor.handle_events()

        incr.assert_called_once_with("triggers.succeeded", tags={"trigger_kind": "asset_watcher"})

    @mock.patch.object(TriggerRunnerSupervisor, "on_trigger_event", autospec=True)
    @mock.patch("airflow.jobs.triggerer_job_runner.stats.incr")
    def test_events_are_tagged_by_kind(self, incr, _, supervisor):
        supervisor.events.append(TriggerEventEntry(3, TriggerEvent(True), None))

        supervisor.handle_events()

        incr.assert_called_once_with("triggers.succeeded", tags={"trigger_kind": "task"})

    def test_failing_triggers_gauge_counts_triggers_with_failures_per_kind(self, supervisor_builder, mocker):
        supervisor = supervisor_builder()
        supervisor.trigger_kinds.update(
            {1: "asset_watcher", 2: "asset_watcher", 3: "callback", 4: "asset_watcher"}
        )
        supervisor.failure_tracker.continue_from(1, 2)
        supervisor.failure_tracker.continue_from(3, 1)
        # Re-created after its failures: still failing until it recovers.
        supervisor.failure_tracker.continue_from(4, 3)
        supervisor.failure_tracker.record_started([4], now=0)
        gauge = mocker.patch("airflow.jobs.triggerer_job_runner.stats.gauge")

        supervisor.emit_metrics()

        hostname = supervisor.job.hostname
        assert [c for c in gauge.call_args_list if c.args[0] == "triggers.failing"] == [
            mock.call("triggers.failing", 0, tags={"hostname": hostname, "trigger_kind": "task"}),
            mock.call("triggers.failing", 1, tags={"hostname": hostname, "trigger_kind": "callback"}),
            mock.call("triggers.failing", 2, tags={"hostname": hostname, "trigger_kind": "asset_watcher"}),
        ]

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            pytest.param(
                {"assets": [mock.Mock(uri="s3://b/k")], "callback": None}, "asset_watcher", id="watcher"
            ),
            pytest.param({"assets": [], "callback": mock.Mock(data={})}, "callback", id="callback"),
        ],
    )
    def test_kind_is_recorded_when_the_workload_is_built_and_dropped_with_the_trigger(
        self, jobless_supervisor, mocker, kwargs, expected
    ):
        for asset in kwargs["assets"]:
            asset.name = "a"
        trigger = mocker.Mock(
            spec=Trigger,
            id=4,
            task_instance=None,
            classpath="x.Y",
            encrypted_kwargs="",
            consecutive_failures=None,
            asset_watchers=[],
            **kwargs,
        )
        jobless_supervisor._create_workload(
            trigger=trigger, dag_bag=mocker.Mock(), render_log_fname=mocker.Mock(), session=mocker.Mock()
        )
        assert jobless_supervisor.trigger_kinds[4] == expected

        jobless_supervisor.update_triggers(set())

        assert 4 not in jobless_supervisor.trigger_kinds


class TestUsedByOfTriggersCreatedWithoutIt:
    """During a rolling upgrade, components still on the previous version create rows without a used_by_ref."""

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_a_deferred_tasks_trigger_records_it_is_used_by_the_task(self, session, jobless_supervisor):
        trigger = Trigger.from_object(SuccessTrigger())
        session.add(trigger)
        session.flush()
        with DAG(dag_id="used_by_dag") as dag:
            task = PythonOperator(task_id="used_by_task", python_callable=print)
        session.add(DagModel(dag_id="used_by_dag", bundle_name="testing"))
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing")
        dag_run = DagRun(dag.dag_id, run_id="used_by_run", run_type="manual", run_after=timezone.utcnow())
        ti = create_task_instance(
            task,
            run_id=dag_run.run_id,
            state=TaskInstanceState.DEFERRED,
            dag_version_id=DagVersion.get_latest_version(dag.dag_id).id,
        )
        ti.trigger_id = trigger.id
        session.add_all([dag_run, ti])
        session.commit()

        jobless_supervisor.build_trigger_workloads({trigger.id})

        session.expire_all()
        row = session.get(Trigger, trigger.id)
        assert (row.dag_id, row.used_by_ref) == ("used_by_dag", {"ti_id": str(ti.id)})

    @pytest.mark.parametrize(
        ("data", "expected_dag_id"),
        [
            pytest.param({"dag_id": "data_dag"}, "data_dag", id="dag-id-in-data"),
            pytest.param(
                {"kwargs": {"context": {"dag_run": {"dag_id": "context_dag"}}}},
                "context_dag",
                id="in-context",
            ),
        ],
    )
    def test_a_callbacks_trigger_records_it_is_used_by_the_callback(self, mocker, data, expected_dag_id):
        callback = mocker.Mock(data=data, id=uuid.uuid4())
        callback.get_dag_id.return_value = data.get("dag_id")
        trigger = mocker.Mock(
            spec=Trigger, used_by_ref=None, dag_id=None, task_instance=None, callback=callback
        )

        TriggerRunnerSupervisor._record_missing_used_by(trigger)

        assert (trigger.dag_id, trigger.used_by_ref) == (expected_dag_id, {"callback_id": str(callback.id)})

    def test_a_recorded_used_by_is_kept(self, mocker):
        trigger = mocker.Mock(
            spec=Trigger, used_by_ref={"ti_id": "x"}, dag_id="d", task_instance=mocker.Mock()
        )

        TriggerRunnerSupervisor._record_missing_used_by(trigger)

        assert (trigger.dag_id, trigger.used_by_ref) == ("d", {"ti_id": "x"})


class TestCheckForUnhandledTriggers:
    """Tests for recovery of triggers the runner has no coroutine for."""

    @pytest.mark.parametrize(
        ("running_triggers", "running_ids", "expected_after"),
        [
            pytest.param({1, 2, 3}, {1, 2, 3}, {1, 2, 3}, id="in-sync"),
            pytest.param(set(), set(), set(), id="no-triggers"),
            pytest.param({1, 2, 3}, {1, 2}, {1, 2}, id="one-unhandled"),
            pytest.param({1, 2, 3}, set(), set(), id="all-unhandled"),
        ],
    )
    def test_unhandled_triggers_are_dropped(
        self, jobless_supervisor, mocker, running_triggers, running_ids, expected_after
    ):
        incr = mocker.patch("airflow.jobs.triggerer_job_runner.stats.incr", autospec=True)
        jobless_supervisor.running_triggers = set(running_triggers)
        jobless_supervisor.cancelling_triggers = set(running_triggers)

        jobless_supervisor.check_for_unhandled_triggers(running_ids)

        unhandled = running_triggers - running_ids
        assert jobless_supervisor.running_triggers == expected_after
        assert jobless_supervisor.cancelling_triggers == expected_after
        assert (
            mocker.call("triggers.state_mismatch", len(unhandled), tags={}) in incr.call_args_list
        ) is bool(unhandled)

    def test_dropped_trigger_is_recreated_next_loop(self, jobless_supervisor, mocker):
        """Dropping an unhandled id is what lets update_triggers rebuild its workload."""
        build = mocker.patch.object(
            TriggerRunnerSupervisor, "build_trigger_workloads", autospec=True, return_value=[]
        )
        jobless_supervisor.running_triggers = {1, 2, 3}
        # A trigger released to another triggerer stays in running_triggers, so it can turn up
        # unhandled too, and releasing_triggers also gates re-creation via known_trigger_ids.
        jobless_supervisor.releasing_triggers = {3}

        jobless_supervisor.check_for_unhandled_triggers({1})
        jobless_supervisor.update_triggers({1, 2, 3})

        assert build.call_args.args[1] == {2, 3}

    def test_recovered_trigger_log_is_finalized(self, jobless_supervisor, mocker):
        """Re-creation reuses the log path, so recovery has to upload and close it first."""
        mocker.patch("airflow.jobs.triggerer_job_runner.stats.incr", autospec=True)
        factory = MagicMock(spec=TriggerLoggingFactory)
        jobless_supervisor.logger_cache[42] = factory
        jobless_supervisor.running_triggers = {42}

        jobless_supervisor.check_for_unhandled_triggers(set())
        _wait_for_log_uploads(jobless_supervisor)

        factory.upload_to_remote.assert_called_once()
        factory.close.assert_called_once()
        assert 42 not in jobless_supervisor.logger_cache

    def test_recovery_survives_a_log_file_that_cannot_be_closed(self, jobless_supervisor, mocker):
        """An unwritable log file must not strand the remaining ids, nor reach the runner."""
        incr = mocker.patch("airflow.jobs.triggerer_job_runner.stats.incr", autospec=True)
        factories = {}
        for trigger_id in (1, 2):
            factory = MagicMock(spec=TriggerLoggingFactory)
            factory.close.side_effect = OSError("no space left on device")
            factories[trigger_id] = factory
        jobless_supervisor.logger_cache.update(factories)
        jobless_supervisor.running_triggers = {1, 2}

        jobless_supervisor.check_for_unhandled_triggers(set())
        _wait_for_log_uploads(jobless_supervisor)

        assert not jobless_supervisor.logger_cache
        assert all(factory.close.called for factory in factories.values())
        assert mocker.call("triggers.state_mismatch", 2, tags={}) in incr.call_args_list

    def test_message_without_running_ids_is_ignored(self, jobless_supervisor):
        """``None`` means the message carried no information, which must not read as "nothing running"."""
        jobless_supervisor.running_triggers = {1, 2, 3}
        jobless_supervisor.cancelling_triggers = {1, 2, 3}

        jobless_supervisor.check_for_unhandled_triggers(None)

        assert jobless_supervisor.running_triggers == {1, 2, 3}
        assert jobless_supervisor.cancelling_triggers == {1, 2, 3}

    def test_handle_request_checks_before_adding_to_create(self, jobless_supervisor, mocker):
        """The check fires after finished processing but before to_create is added to running_triggers."""
        mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
        jobless_supervisor.running_triggers = {1, 2}
        jobless_supervisor.creating_triggers.append(
            mocker.MagicMock(id=3),
        )

        jobless_supervisor._handle_request(
            messages.TriggerStateChanges(
                events=None,
                failures=None,
                finished=[1],
                running_ids={2},
            ),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=1,
        )

        assert jobless_supervisor.running_triggers == {2, 3}

    def test_creation_failure_reported_in_finished(self, jobless_supervisor, mocker):
        """A creation failure appears in both failures and finished, so running_triggers stays in sync."""
        mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
        jobless_supervisor.running_triggers = {1, 2, 3}

        jobless_supervisor._handle_request(
            messages.TriggerStateChanges(
                events=None,
                failures=[(3, ["Traceback..."])],
                finished=[3],
                running_ids={1, 2},
            ),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=1,
        )

        assert 3 not in jobless_supervisor.running_triggers


class TestCreationFailureInFinished:
    """Tests that creation failures (not in self.triggers) are included in finished_ids."""

    def test_creation_failure_included_in_finished(self):
        runner = TriggerRunner()
        runner.failed_triggers.append((42, ValueError("bad classpath")))

        msg = runner.process_trigger_events(finished_ids=[10])

        assert msg.finished == [10, 42]
        assert msg.running_ids == set()

    def test_serialization_failure_not_in_finished(self):
        runner = TriggerRunner()
        runner.triggers = {42: {"task": MagicMock(), "is_watcher": False, "name": "t", "events": 0}}
        runner.failed_triggers.append((42, ValueError("not serializable")))

        msg = runner.process_trigger_events(finished_ids=[])

        assert msg.finished is None
        assert msg.running_ids == {42}

    def test_failure_already_in_finished_ids_not_duplicated(self):
        runner = TriggerRunner()
        runner.failed_triggers.append((42, ValueError("exited without an event")))

        msg = runner.process_trigger_events(finished_ids=[42])

        assert msg.finished == [42]

    def test_caller_finished_ids_not_mutated(self):
        runner = TriggerRunner()
        runner.failed_triggers.append((42, ValueError("bad classpath")))
        finished_ids = [10]

        runner.process_trigger_events(finished_ids=finished_ids)

        assert finished_ids == [10]


class TestEncryptPlaintextTriggerKwargs:
    """Tests that plaintext trigger kwargs are encrypted in place when picked up by the triggerer."""

    @staticmethod
    def _attach_trigger_to_asset(session, trigger: Trigger, suffix: str) -> int:

        session.add(trigger)
        session.flush()

        asset = AssetModel(name=f"test_asset_{suffix}", uri=f"test://{suffix}")
        session.add(asset)
        session.flush()
        session.add(AssetWatcherModel(name=f"watcher_{suffix}", asset_id=asset.id, trigger_id=trigger.id))
        session.commit()
        return trigger.id

    def test_build_trigger_workloads_encrypts_plaintext_kwargs(self, session, jobless_supervisor):
        plaintext = '{"__type": "dict", "__var": {"foo": "bar"}}'
        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        trigger.encrypted_kwargs = plaintext
        trigger_id = self._attach_trigger_to_asset(session, trigger, "encrypt_kwargs")

        workloads_to_create = jobless_supervisor.build_trigger_workloads({trigger_id})

        assert len(workloads_to_create) == 1
        assert not workloads_to_create[0].encrypted_kwargs.startswith("{")

        session.expire_all()
        refreshed = session.get(Trigger, trigger_id)
        assert refreshed is not None
        assert not refreshed.encrypted_kwargs.startswith("{")
        assert refreshed.kwargs == {"foo": "bar"}

    def test_build_trigger_workloads_encrypts_serde_format_payload(self, session, jobless_supervisor):
        """Deferred-task triggers stored via Execution API use serde format."""

        serde_payload = json.dumps(serialize({"timeout": 30, "poke_interval": 5}))
        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        trigger.encrypted_kwargs = serde_payload
        trigger_id = self._attach_trigger_to_asset(session, trigger, "serde_kwargs")

        workloads_to_create = jobless_supervisor.build_trigger_workloads({trigger_id})

        assert len(workloads_to_create) == 1
        assert not workloads_to_create[0].encrypted_kwargs.startswith("{")

        session.expire_all()
        refreshed = session.get(Trigger, trigger_id)
        assert refreshed is not None
        assert not refreshed.encrypted_kwargs.startswith("{")
        assert refreshed.kwargs == {"timeout": 30, "poke_interval": 5}

    def test_build_trigger_workloads_encrypts_undeserializable_row(self, session, jobless_supervisor):
        """Plaintext rows that fail deserialization must still be encrypted without raising."""
        undeserializable_plaintext = '{"__classname__": "nonexistent.module.DisallowedClass", "__version__": 1, "__data__": {"secret": "val"}}'
        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        trigger.encrypted_kwargs = undeserializable_plaintext
        trigger_id = self._attach_trigger_to_asset(session, trigger, "undeserializable_kwargs")

        workloads_to_create = jobless_supervisor.build_trigger_workloads({trigger_id})

        assert len(workloads_to_create) == 1
        assert not workloads_to_create[0].encrypted_kwargs.startswith("{")

        session.expire_all()
        refreshed = session.get(Trigger, trigger_id)
        assert refreshed is not None
        assert not refreshed.encrypted_kwargs.startswith("{")

    def test_build_trigger_workloads_leaves_already_encrypted_row_unchanged(
        self, session, jobless_supervisor
    ):
        """Already encrypted rows must not be re-encrypted or modified."""

        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={"foo": "bar"})
        original_encrypted = trigger.encrypted_kwargs
        assert not original_encrypted.startswith("{")

        trigger_id = self._attach_trigger_to_asset(session, trigger, "already_encrypted_kwargs")

        with patch.object(
            Trigger, "_encrypt_serialized_kwargs", wraps=Trigger._encrypt_serialized_kwargs
        ) as mock_encrypt:
            workloads_to_create = jobless_supervisor.build_trigger_workloads({trigger_id})

        mock_encrypt.assert_not_called()
        assert len(workloads_to_create) == 1
        assert workloads_to_create[0].encrypted_kwargs == original_encrypted

        session.expire_all()
        refreshed = session.get(Trigger, trigger_id)
        assert refreshed is not None
        assert refreshed.encrypted_kwargs == original_encrypted


@pytest.mark.asyncio
@pytest.mark.usefixtures("testing_dag_bundle")
async def test_start_from_trigger_task_records_its_rendered_fields(session, supervisor_builder, mocker):
    """
    A task that runs entirely in the triggerer still has its rendered fields recorded.

    Driven through the supervisor and the serialized Dag, so the operator is the
    ``SerializedBaseOperator`` production builds rather than an SDK one, and only the operator
    fields carried in ``start_trigger_args.trigger_kwargs`` are recorded.
    """

    target_time = "{{ data_interval_end }}"
    sensor = DateTimeSensorAsync(
        task_id="test_ti",
        target_time=target_time,
        start_from_trigger=True,
        end_from_trigger=True,
    )
    _, _, trigger_orm, ti = create_trigger_in_db(
        session,
        DateTimeTrigger(target_time=target_time, end_from_trigger=True),
        operator=sensor,
    )

    supervisor = supervisor_builder()
    runner = TriggerRunner()
    runner.comms_decoder = InProcessTriggerComms(supervisor)
    set_rtif = mocker.patch.object(
        TaskInstanceOperations, "set_rtif", autospec=True, return_value=OKResponse(ok=True)
    )

    supervisor.load_triggers()
    await runner.sync_state_to_supervisor(finished_ids=[])
    await runner.create_triggers()
    await asyncio.wait([runner.triggers[trigger_orm.id]["task"]], timeout=10)

    # Asserted on the API call, not the send, so the TI the supervisor resolves is covered too.
    set_rtif.assert_called_once_with(mocker.ANY, ti.id, {"target_time": "2023-01-01 00:00:00+00:00"})


@pytest.mark.asyncio
@pytest.mark.usefixtures("testing_dag_bundle")
async def test_a_trigger_of_an_attempt_a_worker_started_records_nothing(session, supervisor_builder, mocker):
    """A trigger a worker deferred to must not replace the fields that worker recorded.

    Every trigger of a ``start_from_trigger`` task is built with the serialized Dag, so one the
    worker defers to from ``next_method`` is rendered here as well. Its values are its own — the
    next page's link for an operator that re-defers per page — and the row the worker wrote holds
    the task's own fields, so this one stays out of it.
    """

    target_time = "{{ data_interval_end }}"
    sensor = DateTimeSensorAsync(
        task_id="test_ti",
        target_time=target_time,
        start_from_trigger=True,
    )
    _, _, trigger_orm, ti = create_trigger_in_db(
        session,
        DateTimeTrigger(target_time=target_time),
        operator=sensor,
    )
    # What a worker writes when it starts the attempt, before deferring again.
    ti.hostname = "worker-1"
    session.commit()

    supervisor = supervisor_builder()
    runner = TriggerRunner()
    runner.comms_decoder = InProcessTriggerComms(supervisor)
    set_rtif = mocker.patch.object(
        TaskInstanceOperations, "set_rtif", autospec=True, return_value=OKResponse(ok=True)
    )

    supervisor.load_triggers()
    await runner.sync_state_to_supervisor(finished_ids=[])
    await runner.create_triggers()
    await asyncio.wait([runner.triggers[trigger_orm.id]["task"]], timeout=10)

    set_rtif.assert_not_called()
    assert not runner.failed_triggers
    assert [entry.trigger_id for entry in runner.events] == [trigger_orm.id]


@pytest.mark.asyncio
@pytest.mark.usefixtures("testing_dag_bundle")
async def test_a_rejected_rendered_fields_write_does_not_end_the_trigger(
    session, supervisor_builder, mocker, cap_structlog
):
    """A write the supervisor rejects is logged, and the trigger still fires its event.

    The task instance can be cleared between the trigger starting and the write landing, which
    answers that write with a 410. The fields are only ever displayed, so losing them must not
    cost the task its run.
    """

    target_time = "{{ data_interval_end }}"
    sensor = DateTimeSensorAsync(
        task_id="test_ti",
        target_time=target_time,
        start_from_trigger=True,
        end_from_trigger=True,
    )
    _, _, trigger_orm, _ = create_trigger_in_db(
        session,
        DateTimeTrigger(target_time=target_time, end_from_trigger=True),
        operator=sensor,
    )

    supervisor = supervisor_builder()
    runner = TriggerRunner()
    runner.comms_decoder = InProcessTriggerComms(supervisor)
    mocker.patch.object(
        TaskInstanceOperations,
        "set_rtif",
        autospec=True,
        side_effect=RuntimeError("task instance is gone"),
    )

    supervisor.load_triggers()
    await runner.sync_state_to_supervisor(finished_ids=[])
    await runner.create_triggers()
    await asyncio.wait([runner.triggers[trigger_orm.id]["task"]], timeout=10)

    assert not runner.failed_triggers
    assert [entry.trigger_id for entry in runner.events] == [trigger_orm.id]
    assert "Failed to record rendered template fields" in cap_structlog


def test_supervisor_drops_rendered_fields_sent_outside_a_trigger_request(jobless_supervisor, mocker):
    """Fields that arrive with no task instance in scope are dropped, and the drop is logged."""
    jobless_supervisor.client = mocker.MagicMock(spec=Client)
    send_msg = mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
    log = MagicMock(spec=FilteringBoundLogger)

    jobless_supervisor._handle_request(
        SetRenderedFields(rendered_fields={"target_time": "2026-01-01"}), log=log, req_id=7
    )

    jobless_supervisor.client.task_instances.set_rtif.assert_not_called()
    log.warning.assert_called_once_with("Dropping rendered fields sent outside a trigger request")
    send_msg.assert_called_once_with(jobless_supervisor, OKResponse(ok=True), request_id=7, error=None)


@pytest.mark.asyncio
async def test_record_rendered_fields_skips_a_trigger_with_no_template_fields(mocker):
    """A trigger the task passed no template fields to has nothing to record."""
    runner = TriggerRunner()
    runner.comms_decoder = mocker.AsyncMock(spec=TriggerCommsDecoder)

    await runner.record_rendered_fields(TimeDeltaTrigger(datetime.timedelta(days=1)))

    runner.comms_decoder.asend.assert_not_awaited()


def test_supervisor_records_rendered_fields_for_the_handled_trigger(jobless_supervisor, mocker):
    """The supervisor records the fields against the task instance whose trigger sent them."""
    jobless_supervisor.client = mocker.MagicMock(spec=Client)
    send_msg = mocker.patch.object(TriggerRunnerSupervisor, "send_msg", autospec=True)
    ti_id = uuid.uuid4()

    token = _handling_trigger_ti_id.set(ti_id)
    try:
        jobless_supervisor._handle_request(
            SetRenderedFields(rendered_fields={"target_time": "2026-01-01"}),
            log=MagicMock(spec=FilteringBoundLogger),
            req_id=7,
        )
    finally:
        _handling_trigger_ti_id.reset(token)

    jobless_supervisor.client.task_instances.set_rtif.assert_called_once_with(
        ti_id, {"target_time": "2026-01-01"}
    )
    send_msg.assert_called_once_with(jobless_supervisor, OKResponse(ok=True), request_id=7, error=None)
